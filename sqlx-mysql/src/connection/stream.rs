use std::collections::VecDeque;
use std::ops::{ControlFlow, Deref, DerefMut};

use bytes::{Buf, Bytes, BytesMut};

use crate::error::Error;
use crate::io::MySqlBufExt;
use crate::io::{ProtocolDecode, ProtocolEncode};
use crate::net::{BufferedSocket, Socket};
use crate::protocol::response::{EofPacket, ErrPacket, OkPacket, Status};
use crate::protocol::{Capabilities, Packet};
use crate::{MySqlConnectOptions, MySqlDatabaseError};

/// The maximum total payload that we accept for a single (possibly reassembled)
/// packet: 1 GiB, MySQL's own hard maximum for `max_allowed_packet`.
///
/// Without this cap, a hostile server could stream an unbounded number of
/// 16 MiB packet parts and exhaust the client's memory.
const MAX_PACKET_PAYLOAD_LEN: usize = 1024 * 1024 * 1024;

pub struct MySqlStream<S = Box<dyn Socket>> {
    // Wrapping the socket in `Box` allows us to unsize in-place.
    pub(crate) socket: BufferedSocket<S>,
    pub(crate) server_version: (u16, u16, u16),
    pub(super) capabilities: Capabilities,
    pub(crate) sequence_id: u8,
    pub(crate) waiting: VecDeque<Waiting>,
    pub(crate) is_tls: bool,
    // granite patch: a command was sent (or is about to be) whose response
    // `waiting` does not describe: a prepare, a ping, or a query whose
    // `Waiting::Result` is pushed before the query itself is sent. Cleared
    // when that response is read to the end, or once the query is sent.
    // Still set later means the command was cancelled mid-way, and the
    // connection cannot be trusted (see `wait_until_ready`).
    pub(crate) in_command: bool,
    // granite patch: queued commands (`MySqlConnection::queue_query`) whose
    // OK has not been read yet. They were written while nothing else was
    // awaited, so their answers come before any later command's: the next
    // read takes them first.
    pub(crate) pending_ok: usize,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Waiting {
    // waiting for a result set
    Result,

    // waiting for a row within a result set
    Row,
}

impl<S: Socket> MySqlStream<S> {
    pub(crate) fn with_socket(options: &MySqlConnectOptions, socket: S) -> Self {
        let mut capabilities = Capabilities::PROTOCOL_41
            | Capabilities::IGNORE_SPACE
            | Capabilities::DEPRECATE_EOF
            | Capabilities::TRANSACTIONS
            | Capabilities::SECURE_CONNECTION
            | Capabilities::PLUGIN_AUTH_LENENC_DATA
            | Capabilities::MULTI_STATEMENTS
            | Capabilities::MULTI_RESULTS
            | Capabilities::PLUGIN_AUTH
            | Capabilities::PS_MULTI_RESULTS
            | Capabilities::SSL;

        if options.database.is_some() {
            capabilities |= Capabilities::CONNECT_WITH_DB;
        }

        if options.found_rows {
            capabilities |= Capabilities::FOUND_ROWS;
        }

        Self {
            waiting: VecDeque::new(),
            capabilities,
            server_version: (0, 0, 0),
            sequence_id: 0,
            socket: BufferedSocket::new(socket),
            is_tls: false,
            in_command: false,
            pending_ok: 0,
        }
    }

    pub(crate) async fn wait_until_ready(&mut self) -> Result<(), Error> {
        // granite patch: a command cancelled before its response was read
        // left bytes this connection cannot tell from the next command's
        // response (upstream would read them as that response, or wait for
        // a response that never comes). Refuse: the pool closes the
        // connection and opens another.
        if self.in_command {
            return Err(err_protocol!(
                "connection is out of sync: a command was cancelled before its response was read"
            ));
        }

        // granite patch: queued commands alone wait in the buffer for the
        // next command, to go out with it in one write.
        if !self.socket.write_buffer().is_empty()
            && !(self.waiting.is_empty() && self.pending_ok > 0)
        {
            self.socket.flush().await?;
        }

        while !self.waiting.is_empty() {
            while self.waiting.front() == Some(&Waiting::Row) {
                let packet = self.recv_packet().await?;

                if !packet.is_empty() && packet[0] == 0xfe && packet.len() < 9 {
                    let eof = packet.eof(self.capabilities)?;

                    if eof.status.contains(Status::SERVER_MORE_RESULTS_EXISTS) {
                        *self.waiting.front_mut().unwrap() = Waiting::Result;
                    } else {
                        self.waiting.pop_front();
                    };
                }
            }

            while self.waiting.front() == Some(&Waiting::Result) {
                let packet = self.recv_packet().await?;

                if !packet.is_empty() && (packet[0] == 0x00 || packet[0] == 0xff) {
                    let ok = packet.ok()?;

                    if !ok.status.contains(Status::SERVER_MORE_RESULTS_EXISTS) {
                        self.waiting.pop_front();
                    }
                } else {
                    *self.waiting.front_mut().unwrap() = Waiting::Row;
                    self.skip_result_metadata(packet).await?;
                }
            }
        }

        Ok(())
    }

    pub(crate) async fn send_packet<'en, T>(&mut self, payload: T) -> Result<(), Error>
    where
        T: ProtocolEncode<'en, Capabilities>,
    {
        self.sequence_id = 0;
        self.write_packet(payload)?;
        self.flush().await?;
        Ok(())
    }

    pub(crate) fn write_packet<'en, T>(&mut self, payload: T) -> Result<(), Error>
    where
        T: ProtocolEncode<'en, Capabilities>,
    {
        self.socket
            .write_with(Packet(payload), (self.capabilities, &mut self.sequence_id))
    }

    async fn recv_packet_part(&mut self) -> Result<Bytes, Error> {
        // https://dev.mysql.com/doc/dev/mysql-server/8.0.12/page_protocol_basic_packets.html
        // https://mariadb.com/kb/en/library/0-packet/#standard-packet

        // granite patch: header and payload are taken from the read buffer
        // together, once both are there: one `Bytes` a packet instead of
        // two, and a read cancelled half-way leaves the buffer as it was.
        let (sequence_id, payload) = self
            .socket
            .try_read(|buf| {
                let Some(&[a, b, c, sequence_id]) = buf.first_chunk::<4>() else {
                    return Ok(ControlFlow::Continue(4));
                };
                let len = 4 + u32::from_le_bytes([a, b, c, 0]) as usize;
                if buf.len() < len {
                    return Ok(ControlFlow::Continue(len));
                }
                let mut packet = buf.split_to(len).freeze();
                packet.advance(4);
                Ok(ControlFlow::Break((sequence_id, packet)))
            })
            .await?;

        self.sequence_id = sequence_id.wrapping_add(1);

        // TODO: packet compression

        Ok(payload)
    }

    /// granite patch: takes the next bytes if they are exactly `expected`
    /// (whole packets, headers included); otherwise takes nothing. Asks the
    /// socket for more only while what came so far is the start of
    /// `expected`, so whole packets are still to come.
    pub(crate) async fn skip_if_next(&mut self, expected: &[u8]) -> Result<bool, Error> {
        self.socket
            .try_read(|buf| {
                let len = buf.len().min(expected.len());
                if buf[..len] != expected[..len] {
                    return Ok(ControlFlow::Break(false));
                }
                if len < expected.len() {
                    return Ok(ControlFlow::Continue(buf.len() + 1));
                }
                buf.advance(len);
                Ok(ControlFlow::Break(true))
            })
            .await
    }

    // receive the next packet from the database server
    // may block (async) on more data from the server
    pub(crate) async fn recv_packet(&mut self) -> Result<Packet<Bytes>, Error> {
        // granite patch: the answers of queued commands come first.
        while self.pending_ok > 0 {
            let answer = self.recv_packet_part().await?;
            self.pending_ok -= 1;
            if answer.first() != Some(&0x00) {
                // The command after it is still to be read: the connection
                // cannot be used again (see `in_command`).
                self.in_command = true;
                if answer.first() == Some(&0xff) {
                    return Err(
                        MySqlDatabaseError(ErrPacket::decode_with(answer, self.capabilities)?).into(),
                    );
                }
                return Err(err_protocol!("a queued command did not answer OK"));
            }
        }
        let payload = self.recv_packet_part().await?;
        let payload = if payload.len() < 0xFF_FF_FF {
            payload
        } else {
            let mut final_payload = BytesMut::with_capacity(0xFF_FF_FF * 2);
            final_payload.extend_from_slice(&payload);

            drop(payload); // we don't need the allocation anymore

            let mut last_read = 0xFF_FF_FF;
            while last_read == 0xFF_FF_FF {
                let part = self.recv_packet_part().await?;
                last_read = part.len();

                if final_payload.len() + part.len() > MAX_PACKET_PAYLOAD_LEN {
                    return Err(err_protocol!(
                        "reassembled packet payload of {} bytes exceeds maximum packet payload of {MAX_PACKET_PAYLOAD_LEN} bytes",
                        final_payload.len() + part.len()
                    ));
                }

                final_payload.extend_from_slice(&part);
            }
            final_payload.into()
        };

        if payload
            .first()
            .ok_or(err_protocol!("Packet empty"))?
            .eq(&0xff)
        {
            self.waiting.pop_front();
            // granite patch: an error packet is the whole response to the
            // command being read, whichever it was.
            self.in_command = false;

            // instead of letting this packet be looked at everywhere, we check here
            // and emit a proper Error
            return Err(
                MySqlDatabaseError(ErrPacket::decode_with(payload, self.capabilities)?).into(),
            );
        }

        Ok(Packet(payload))
    }

    pub(crate) async fn recv<'de, T>(&mut self) -> Result<T, Error>
    where
        T: ProtocolDecode<'de, Capabilities>,
    {
        self.recv_packet().await?.decode_with(self.capabilities)
    }

    pub(crate) async fn recv_ok(&mut self) -> Result<OkPacket, Error> {
        self.recv_packet().await?.ok()
    }

    pub(crate) async fn maybe_recv_eof(&mut self) -> Result<Option<EofPacket>, Error> {
        if self.capabilities.contains(Capabilities::DEPRECATE_EOF) {
            Ok(None)
        } else {
            self.recv().await.map(Some)
        }
    }

    async fn skip_result_metadata(&mut self, mut packet: Packet<Bytes>) -> Result<(), Error> {
        let num_columns: u64 = packet.get_uint_lenenc()?; // column count

        for _ in 0..num_columns {
            let _ = self.recv_packet().await?;
        }

        self.maybe_recv_eof().await?;

        Ok(())
    }

    pub fn boxed_socket(self) -> MySqlStream {
        MySqlStream {
            socket: self.socket.boxed(),
            server_version: self.server_version,
            capabilities: self.capabilities,
            sequence_id: self.sequence_id,
            waiting: self.waiting,
            is_tls: self.is_tls,
            in_command: self.in_command,
            pending_ok: self.pending_ok,
        }
    }
}

impl<S> Deref for MySqlStream<S> {
    type Target = BufferedSocket<S>;

    fn deref(&self) -> &Self::Target {
        &self.socket
    }
}

impl<S> DerefMut for MySqlStream<S> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.socket
    }
}
