use std::fmt::{self, Debug, Formatter};
use std::future::Future;

pub(crate) use sqlx_core::connection::*;
use sqlx_core::sql_str::SqlSafeStr;
pub(crate) use stream::{MySqlStream, Waiting};

use crate::collation::Collation;
use crate::common::StatementCache;
use crate::error::Error;
use crate::protocol::response::Status;
use crate::protocol::statement::StmtClose;
use crate::protocol::text::{Ping, Quit};
use crate::statement::MySqlStatementMetadata;
use crate::transaction::Transaction;
use crate::{MySql, MySqlConnectOptions};

mod auth;
mod establish;
mod executor;
mod stream;
mod tls;

const MAX_PACKET_SIZE: u32 = 1024;

/// The charset parameter sent in the `Protocol::HandshakeResponse41` packet.
///
/// This becomes the default if `set_names = false`,
/// and also ensures that any error messages returned before `SET NAMES` are encoded correctly.
#[allow(clippy::cast_possible_truncation)]
const INITIAL_CHARSET: u8 = Collation::UTF8MB4_GENERAL_CI.0 as u8;

/// A connection to a MySQL database.
pub struct MySqlConnection {
    pub(crate) inner: Box<MySqlConnectionInner>,
}

pub(crate) struct MySqlConnectionInner {
    // underlying TCP stream,
    // wrapped in a potentially TLS stream,
    // wrapped in a buffered stream
    pub(crate) stream: MySqlStream,

    // transaction status
    pub(crate) transaction_depth: usize,
    status_flags: Status,

    // cache by query string to the statement id and metadata
    cache_statement: StatementCache<(u32, MySqlStatementMetadata)>,

    // granite patch: the result columns each cached statement last answered
    // with, by statement id (see `executor::ResultMetadata`)
    result_metadata: crate::HashMap<u32, executor::ResultMetadata>,

    log_settings: LogSettings,

    // granite patch: a value the application keeps with this connection
    // (see `MySqlConnection::app_tag`)
    app_tag: i64,

    // granite patch: a tag and the text query that sets it, sent with the
    // next statement that may write (see `MySqlConnection::queue_before_write`)
    before_write: Option<(i64, String)>,
}

/// granite patch: anything but a plain `SELECT` may write (a `BEGIN` opens a
/// transaction that will; a `WITH` can head an `UPDATE` or a `DELETE`, which
/// it then names), and one that names a user variable may read what was
/// queued.
fn may_write(sql: &str) -> bool {
    let start = sql.trim_start();
    let first = |word: &str| {
        start
            .get(..word.len())
            .is_some_and(|head| head.eq_ignore_ascii_case(word))
    };
    let names_a_write = || {
        start
            .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
            .any(|word| word.eq_ignore_ascii_case("update") || word.eq_ignore_ascii_case("delete"))
    };
    let reads = first("select") || (first("with") && !names_a_write());
    !reads || sql.contains('@')
}

#[cfg(test)]
mod may_write_tests {
    use super::may_write;

    #[test]
    fn only_a_plain_select_does_not() {
        assert!(!may_write("SELECT 1"));
        assert!(!may_write("\n   select id FROM t"));
        assert!(may_write("SELECT @app_user_id"));
        assert!(may_write("WITH a AS (SELECT 1) UPDATE t SET x = 1"));
        assert!(may_write("with a as (select 1) delete from t"));
        assert!(!may_write(
            "WITH a AS (SELECT updated_at FROM t WHERE deleted_at IS NULL) SELECT 1"
        ));
        assert!(may_write("BEGIN"));
        assert!(may_write("UPDATE t SET x = 1"));
        assert!(may_write(""));
    }
}

impl MySqlConnection {
    /// granite patch: a value the application keeps with this connection for
    /// as long as it lives, 0 when it is new. The pool hands connections out
    /// in any order, so this is where a pool's callbacks can remember what
    /// they last set on the server's session (a user variable, say) and skip
    /// setting it again.
    pub fn app_tag(&self) -> i64 {
        self.inner.app_tag
    }

    /// granite patch: sets [`Self::app_tag`].
    pub fn set_app_tag(&mut self, tag: i64) {
        self.inner.app_tag = tag;
    }

    /// granite patch: queues `sql`, a text query whose answer is a plain OK
    /// (`SET @x = 1`), to go out with the next command in one write, so it
    /// costs no round trip of its own. Its OK is read before that command's
    /// answer; if it fails instead, the next command fails with its error and
    /// the connection is not used again. `sql` must be one statement that
    /// returns no rows.
    pub async fn queue_query(&mut self, sql: &str) -> Result<(), Error> {
        self.inner.stream.wait_until_ready().await?;
        self.inner.stream.sequence_id = 0;
        self.inner
            .stream
            .write_packet(crate::protocol::text::Query(sql))?;
        self.inner.stream.pending_ok += 1;
        Ok(())
    }

    /// granite patch: `sql` (as [`Self::queue_query`] takes it) goes out
    /// with the next statement that may write (`may_write`), in one write
    /// with it; until then nothing is sent, so a connection that only reads
    /// never pays for it. A later call replaces what still waits; `None`
    /// drops it. `tag` becomes [`Self::app_tag`] once `sql` is queued.
    pub fn queue_before_write(&mut self, tag: i64, sql: Option<String>) {
        self.inner.before_write = sql.map(|sql| (tag, sql));
    }

    /// granite patch: queues what [`Self::queue_before_write`] left, if
    /// `sql` may write.
    pub(crate) async fn queue_waiting(&mut self, sql: &str) -> Result<(), Error> {
        if self.inner.before_write.is_none() || !may_write(sql) {
            return Ok(());
        }
        if let Some((tag, queued)) = self.inner.before_write.take() {
            self.queue_query(&queued).await?;
            self.inner.app_tag = tag;
        }
        Ok(())
    }

    pub(crate) fn in_transaction(&self) -> bool {
        self.inner
            .status_flags
            .intersects(Status::SERVER_STATUS_IN_TRANS)
    }
}

impl Debug for MySqlConnection {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("MySqlConnection").finish()
    }
}

impl Connection for MySqlConnection {
    type Database = MySql;

    type Options = MySqlConnectOptions;

    async fn close(mut self) -> Result<(), Error> {
        self.inner.stream.send_packet(Quit).await?;
        self.inner.stream.shutdown().await?;

        Ok(())
    }

    async fn close_hard(mut self) -> Result<(), Error> {
        self.inner.stream.shutdown().await?;
        Ok(())
    }

    async fn ping(&mut self) -> Result<(), Error> {
        self.inner.stream.wait_until_ready().await?;
        // granite patch: see `MySqlStream::in_command`
        self.inner.stream.in_command = true;
        self.inner.stream.send_packet(Ping).await?;
        self.inner.stream.recv_ok().await?;
        self.inner.stream.in_command = false;

        Ok(())
    }

    #[doc(hidden)]
    fn flush(&mut self) -> impl Future<Output = Result<(), Error>> + Send + '_ {
        self.inner.stream.wait_until_ready()
    }

    fn cached_statements_size(&self) -> usize {
        self.inner.cache_statement.len()
    }

    async fn clear_cached_statements(&mut self) -> Result<(), Error> {
        self.inner.result_metadata.clear();
        while let Some((statement_id, _)) = self.inner.cache_statement.remove_lru() {
            self.inner
                .stream
                .send_packet(StmtClose {
                    statement: statement_id,
                })
                .await?;
        }

        Ok(())
    }

    #[doc(hidden)]
    fn should_flush(&self) -> bool {
        !self.inner.stream.write_buffer().is_empty()
    }

    // granite patch: `flush` (`wait_until_ready`) sends a queued `ROLLBACK`,
    // reads what the last command left unread, and fails on a connection
    // whose command was cancelled mid-way.
    #[doc(hidden)]
    fn release_test_is_flush(&self) -> bool {
        true
    }

    fn begin(
        &mut self,
    ) -> impl Future<Output = Result<Transaction<'_, Self::Database>, Error>> + Send + '_ {
        Transaction::begin(self, None)
    }

    fn begin_with(
        &mut self,
        statement: impl SqlSafeStr,
    ) -> impl Future<Output = Result<Transaction<'_, Self::Database>, Error>> + Send + '_
    where
        Self: Sized,
    {
        Transaction::begin(self, Some(statement.into_sql_str()))
    }

    fn shrink_buffers(&mut self) {
        self.inner.stream.shrink_buffers();
    }
}
