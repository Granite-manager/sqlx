use super::MySqlStream;
use crate::connection::stream::Waiting;
use crate::error::Error;
use crate::executor::{Execute, Executor};
use crate::ext::ustr::UStr;
use crate::io::MySqlBufExt;
use crate::logger::QueryLogger;
use crate::protocol::response::Status;
use crate::protocol::statement::{
    BinaryRow, Execute as StatementExecute, Prepare, PrepareOk, StmtClose,
};
use crate::protocol::text::{ColumnDefinition, Query, TextRow};
use crate::statement::{MySqlStatement, MySqlStatementMetadata};
use crate::together::{fail, Job};
use crate::HashMap;
use crate::{
    MySql, MySqlArguments, MySqlColumn, MySqlConnection, MySqlQueryResult, MySqlRow, MySqlTypeInfo,
    MySqlValueFormat,
};
use either::Either;
use futures_core::future::BoxFuture;
use futures_core::stream::BoxStream;
use futures_core::Stream;
use futures_util::TryStreamExt;
use sqlx_core::column::{ColumnOrigin, TableColumn};
use sqlx_core::sql_str::SqlStr;
use std::{collections::VecDeque, pin::pin, sync::Arc};

impl MySqlConnection {
    async fn prepare_statement(
        &mut self,
        sql: &str,
    ) -> Result<(u32, MySqlStatementMetadata), Error> {
        // https://dev.mysql.com/doc/internals/en/com-stmt-prepare.html
        // https://dev.mysql.com/doc/internals/en/com-stmt-prepare-response.html#packet-COM_STMT_PREPARE_OK

        self.inner
            .stream
            .send_packet(Prepare { query: sql })
            .await?;

        self.read_prepared().await
    }

    /// The answer to a `Prepare`.
    async fn read_prepared(&mut self) -> Result<(u32, MySqlStatementMetadata), Error> {
        let ok: PrepareOk = self.inner.stream.recv().await?;

        // the parameter definitions are very unreliable so we skip over them
        // as we have little use

        if ok.params > 0 {
            for _ in 0..ok.params {
                let _def: ColumnDefinition = self.inner.stream.recv().await?;
            }

            self.inner.stream.maybe_recv_eof().await?;
        }

        // the column definitions are berefit the type information from the
        // to-be-bound parameters; we will receive the output column definitions
        // once more on execute so we wait for that

        let mut columns = Vec::new();

        let column_names = if ok.columns > 0 {
            recv_result_metadata(&mut self.inner.stream, ok.columns as usize, &mut columns).await?
        } else {
            Default::default()
        };

        let id = ok.statement_id;
        let metadata = MySqlStatementMetadata {
            parameters: ok.params as usize,
            columns: Arc::new(columns),
            column_names: Arc::new(column_names),
        };

        Ok((id, metadata))
    }

    async fn get_or_prepare_statement(
        &mut self,
        sql: &str,
    ) -> Result<(u32, MySqlStatementMetadata), Error> {
        if let Some(statement) = self.inner.cache_statement.get_mut(sql) {
            // <MySqlStatementMetadata> is internally reference-counted
            return Ok((*statement).clone());
        }

        let (id, metadata) = self.prepare_statement(sql).await?;
        self.keep_statement(sql, id, &metadata).await?;

        Ok((id, metadata))
    }

    async fn keep_statement(
        &mut self,
        sql: &str,
        id: u32,
        metadata: &MySqlStatementMetadata,
    ) -> Result<(), Error> {
        // in case of the cache being full, close the least recently used statement
        if let Some((id, _)) = self
            .inner
            .cache_statement
            .insert(sql, (id, metadata.clone()))
        {
            self.inner.result_metadata.remove(&id);
            self.inner
                .stream
                .send_packet(StmtClose { statement: id })
                .await?;
        }

        Ok(())
    }

    #[allow(clippy::needless_lifetimes)]
    pub(crate) async fn run<'e, 'c: 'e, 'q: 'e>(
        &'c mut self,
        sql: SqlStr,
        arguments: Option<MySqlArguments>,
        persistent: bool,
    ) -> Result<impl Stream<Item = Result<Either<MySqlQueryResult, MySqlRow>, Error>> + 'e, Error>
    {
        let mut logger = QueryLogger::new(sql, self.inner.log_settings.clone());

        // granite patch: see `MySqlConnection::queue_before_write`
        self.queue_waiting(logger.sql().as_str()).await?;
        self.inner.stream.wait_until_ready().await?;
        self.inner.stream.waiting.push_back(Waiting::Result);
        // granite patch: until the query is sent, `waiting` expects a
        // response nobody asked for (see `MySqlStream::in_command`).
        self.inner.stream.in_command = true;

        Ok(try_stream! {
        let sql = logger.sql().as_str();

            // make a slot for the shared column data
            // as long as a reference to a row is not held past one iteration, this enables us
            // to re-use this memory freely between result sets
            let mut columns = Arc::new(Vec::new());

            // granite patch: the cached statement run, if one is
            let mut cached_statement = None;

            let format = if let Some(arguments) = arguments {
                if persistent && self.inner.cache_statement.is_enabled() {
                    let (id, metadata) = self
                        .get_or_prepare_statement(sql)
                        .await?;
                    cached_statement = Some(id);

                    if arguments.types.len() != metadata.parameters {
                        return Err(
                            err_protocol!(
                                "prepared statement expected {} parameters but {} parameters were provided",
                                metadata.parameters,
                                arguments.types.len()
                            )
                        );
                    }

                    // https://dev.mysql.com/doc/internals/en/com-stmt-execute.html
                    self.inner.stream
                        .send_packet(StatementExecute {
                            statement: id,
                            arguments: &arguments,
                        })
                        .await?;
                    self.inner.stream.in_command = false;

                    MySqlValueFormat::Binary
                } else {
                    let (id, metadata) = self
                        .prepare_statement(sql)
                        .await?;

                    if arguments.types.len() != metadata.parameters {
                        return Err(
                            err_protocol!(
                                "prepared statement expected {} parameters but {} parameters were provided",
                                metadata.parameters,
                                arguments.types.len()
                            )
                        );
                    }

                    // https://dev.mysql.com/doc/internals/en/com-stmt-execute.html
                    self.inner.stream
                        .send_packet(StatementExecute {
                            statement: id,
                            arguments: &arguments,
                        })
                        .await?;
                    self.inner.stream.in_command = false;

                    self.inner.stream.send_packet(StmtClose { statement: id }).await?;

                    MySqlValueFormat::Binary
                }
            } else {
                // https://dev.mysql.com/doc/internals/en/com-query.html
                self.inner.stream.send_packet(Query(sql)).await?;
                self.inner.stream.in_command = false;

                MySqlValueFormat::Text
            };

            loop {
                // query response is a meta-packet which may be one of:
                //  Ok, Err, ResultSet, or (unhandled) LocalInfileRequest
                let mut packet = self.inner.stream.recv_packet().await?;

                if packet[0] == 0x00 || packet[0] == 0xff {
                    // first packet in a query response is OK or ERR
                    // this indicates either a successful query with no rows at all or a failed query
                    let ok = packet.ok()?;

                    self.inner.status_flags = ok.status;

                    let rows_affected = ok.affected_rows;
                    logger.increase_rows_affected(rows_affected);
                    let done = MySqlQueryResult {
                        rows_affected,
                        last_insert_id: ok.last_insert_id,
                    };

                    r#yield!(Either::Left(done));

                    if ok.status.contains(Status::SERVER_MORE_RESULTS_EXISTS) {
                        // more result sets exist, continue to the next one
                        continue;
                    }

                    self.inner.stream.waiting.pop_front();
                    return Ok(());
                }

                // otherwise, this first packet is the start of the result-set metadata,
                *self.inner.stream.waiting.front_mut().unwrap() = Waiting::Row;

                let num_columns = packet.get_uint_lenenc()?; // column count
                let num_columns = usize::try_from(num_columns)
                    .map_err(|_| err_protocol!("column count overflows usize: {num_columns}"))?;

                // Always reload column names, even for prepared statements (the schema
                // may change between PREPARE and EXECUTE).
                // granite patch: a cached statement whose columns arrive as they did
                // last time shares what was decoded then (`recv_result_metadata_reusing`).
                let column_names = match cached_statement {
                    Some(id) => {
                        let inner = &mut *self.inner;
                        let (known_columns, column_names) = recv_result_metadata_reusing(
                            &mut inner.stream,
                            &mut inner.result_metadata,
                            id,
                            num_columns,
                        )
                        .await?;
                        columns = known_columns;
                        column_names
                    }
                    None => Arc::new(recv_result_metadata(&mut self.inner.stream, num_columns, Arc::make_mut(&mut columns)).await?),
                };

                // finally, there will be none or many result-rows
                loop {
                    let packet = self.inner.stream.recv_packet().await?;

                    if packet[0] == 0xfe {
                        let (rows_affected, last_insert_id, status) = if packet.len() < 9 {
                            // EOF packet
                            let eof = packet.eof(self.inner.stream.capabilities)?;
                            (0, 0, eof.status)
                        } else {
                            // OK packet
                            let ok = packet.ok()?;
                            (ok.affected_rows, ok.last_insert_id, ok.status)
                        };

                        self.inner.status_flags = status;
                        r#yield!(Either::Left(MySqlQueryResult {
                            rows_affected,
                            last_insert_id,
                        }));

                        if status.contains(Status::SERVER_MORE_RESULTS_EXISTS) {
                            *self.inner.stream.waiting.front_mut().unwrap() = Waiting::Result;
                            break;
                        }
                        self.inner.stream.waiting.pop_front();
                        return Ok(());
                    }

                    let row = match format {
                        MySqlValueFormat::Binary => packet.decode_with::<BinaryRow, _>(&columns)?.0,
                        MySqlValueFormat::Text => packet.decode_with::<TextRow, _>(&columns)?.0,
                    };

                    let v = Either::Right(MySqlRow {
                        row,
                        format,
                        columns: Arc::clone(&columns),
                        column_names: Arc::clone(&column_names),
                    });

                    logger.increment_rows_returned();

                    r#yield!(v);
                }
            }
        })
    }
}

/// granite patch: the columns a cached statement answered with, kept with
/// the bytes of their definitions as the server sent them.
///
/// The server sends every column's definition again with each execution and
/// upstream decodes them again (a name and an origin allocated per column,
/// a map of names per result). The definitions of a statement run again are
/// almost always the same bytes: then the decoded columns are shared. Any
/// difference (the schema changed) decodes them anew, as upstream always does.
#[derive(Clone)]
pub(crate) struct ResultMetadata {
    // every definition's packet, header included, one after another
    definitions: Arc<[u8]>,
    columns: Arc<Vec<MySqlColumn>>,
    column_names: Arc<HashMap<UStr, usize>>,
}

/// granite patch: [`recv_result_metadata`] for the cached statement `id`,
/// sharing its columns when they arrive as they did last time
/// ([`ResultMetadata`]).
async fn recv_result_metadata_reusing(
    stream: &mut MySqlStream,
    known: &mut HashMap<u32, ResultMetadata>,
    id: u32,
    num_columns: usize,
) -> Result<(Arc<Vec<MySqlColumn>>, Arc<HashMap<UStr, usize>>), Error> {
    // the limit `recv_result_metadata` enforces
    if num_columns > 4096 {
        return Err(err_protocol!(
            "result-set metadata claims {num_columns} columns but the maximum supported is 4096"
        ));
    }

    if let Some(last) = known.get(&id) {
        if last.columns.len() == num_columns && stream.skip_if_next(&last.definitions).await? {
            stream.maybe_recv_eof().await?;

            return Ok((Arc::clone(&last.columns), Arc::clone(&last.column_names)));
        }
    }

    let mut definitions = Vec::new();
    let mut columns = Vec::with_capacity(num_columns);
    let mut column_names = HashMap::with_capacity(num_columns);

    for ordinal in 0..num_columns {
        let packet = stream.recv_packet().await?.0;

        // the header it came with (a definition is far below 16 MiB)
        #[allow(clippy::cast_possible_truncation)]
        let len = (packet.len() as u32).to_le_bytes();
        definitions.extend_from_slice(&[len[0], len[1], len[2]]);
        definitions.push(stream.sequence_id.wrapping_sub(1));
        definitions.extend_from_slice(&packet);

        let def = <ColumnDefinition as sqlx_core::io::ProtocolDecode<'_, _>>::decode_with(
            packet,
            stream.capabilities,
        )?;
        let column = recv_next_result_column(&def, ordinal)?;

        column_names.insert(column.name.clone(), ordinal);
        columns.push(column);
    }

    stream.maybe_recv_eof().await?;

    let metadata = ResultMetadata {
        definitions: definitions.into(),
        columns: Arc::new(columns),
        column_names: Arc::new(column_names),
    };
    let found = (
        Arc::clone(&metadata.columns),
        Arc::clone(&metadata.column_names),
    );
    known.insert(id, metadata);

    Ok(found)
}

impl MySqlConnection {
    /// granite patch: [`Self::run`] for a caller that wants every row at
    /// once: the same commands and packets in the same order, the rows
    /// pushed onto a `Vec` here instead of handed up one at a time through
    /// two streams (`run`'s and `fetch_many`'s) and the caller's collect.
    /// Every row is read, at most `keep` are kept; what the statement did
    /// (rows affected, the last id) comes with them.
    async fn run_all(
        &mut self,
        sql: SqlStr,
        arguments: Option<MySqlArguments>,
        persistent: bool,
        keep: usize,
    ) -> Result<(Vec<MySqlRow>, MySqlQueryResult), Error> {
        let mut logger = QueryLogger::new(sql, self.inner.log_settings.clone());

        // granite patch: see `MySqlConnection::queue_before_write`
        self.queue_waiting(logger.sql().as_str()).await?;
        self.inner.stream.wait_until_ready().await?;
        self.inner.stream.waiting.push_back(Waiting::Result);
        // granite patch: until the query is sent, `waiting` expects a
        // response nobody asked for (see `MySqlStream::in_command`).
        self.inner.stream.in_command = true;

        let mut cached_statement = None;

        let format = {
            let sql = logger.sql().as_str();

            if let Some(arguments) = arguments {
                let cached = persistent && self.inner.cache_statement.is_enabled();
                let (id, metadata) = if cached {
                    self.get_or_prepare_statement(sql).await?
                } else {
                    self.prepare_statement(sql).await?
                };

                if arguments.types.len() != metadata.parameters {
                    return Err(err_protocol!(
                        "prepared statement expected {} parameters but {} parameters were provided",
                        metadata.parameters,
                        arguments.types.len()
                    ));
                }

                self.inner
                    .stream
                    .send_packet(StatementExecute {
                        statement: id,
                        arguments: &arguments,
                    })
                    .await?;
                self.inner.stream.in_command = false;

                if cached {
                    cached_statement = Some(id);
                } else {
                    self.inner
                        .stream
                        .send_packet(StmtClose { statement: id })
                        .await?;
                }

                MySqlValueFormat::Binary
            } else {
                self.inner.stream.send_packet(Query(sql)).await?;
                self.inner.stream.in_command = false;

                MySqlValueFormat::Text
            }
        };

        self.read_all(&mut logger, format, cached_statement, keep)
            .await
    }

    /// Reads the whole answer to the statement `Waiting::Result` stands for
    /// (see [`Self::run_all`]).
    async fn read_all(
        &mut self,
        logger: &mut QueryLogger,
        format: MySqlValueFormat,
        cached_statement: Option<u32>,
        keep: usize,
    ) -> Result<(Vec<MySqlRow>, MySqlQueryResult), Error> {
        let mut columns = Arc::new(Vec::new());
        let mut rows = Vec::new();
        let mut done = MySqlQueryResult::default();

        loop {
            let mut packet = self.inner.stream.recv_packet().await?;

            if packet[0] == 0x00 || packet[0] == 0xff {
                let ok = packet.ok()?;

                self.inner.status_flags = ok.status;
                logger.increase_rows_affected(ok.affected_rows);
                done.extend([MySqlQueryResult {
                    rows_affected: ok.affected_rows,
                    last_insert_id: ok.last_insert_id,
                }]);

                if ok.status.contains(Status::SERVER_MORE_RESULTS_EXISTS) {
                    continue;
                }

                self.inner.stream.waiting.pop_front();
                return Ok((rows, done));
            }

            *self.inner.stream.waiting.front_mut().unwrap() = Waiting::Row;

            let num_columns = packet.get_uint_lenenc()?;
            let num_columns = usize::try_from(num_columns)
                .map_err(|_| err_protocol!("column count overflows usize: {num_columns}"))?;

            let column_names = match cached_statement {
                Some(id) => {
                    let inner = &mut *self.inner;
                    let (known_columns, column_names) = recv_result_metadata_reusing(
                        &mut inner.stream,
                        &mut inner.result_metadata,
                        id,
                        num_columns,
                    )
                    .await?;
                    columns = known_columns;
                    column_names
                }
                None => Arc::new(
                    recv_result_metadata(
                        &mut self.inner.stream,
                        num_columns,
                        Arc::make_mut(&mut columns),
                    )
                    .await?,
                ),
            };

            loop {
                let packet = self.inner.stream.recv_packet().await?;

                if packet[0] == 0xfe {
                    let status = if packet.len() < 9 {
                        packet.eof(self.inner.stream.capabilities)?.status
                    } else {
                        packet.ok()?.status
                    };

                    self.inner.status_flags = status;

                    if status.contains(Status::SERVER_MORE_RESULTS_EXISTS) {
                        *self.inner.stream.waiting.front_mut().unwrap() = Waiting::Result;
                        break;
                    }

                    self.inner.stream.waiting.pop_front();
                    return Ok((rows, done));
                }

                logger.increment_rows_returned();

                if rows.len() == keep {
                    continue;
                }

                let row = match format {
                    MySqlValueFormat::Binary => packet.decode_with::<BinaryRow, _>(&columns)?.0,
                    MySqlValueFormat::Text => packet.decode_with::<TextRow, _>(&columns)?.0,
                };

                rows.push(MySqlRow {
                    row,
                    format,
                    columns: Arc::clone(&columns),
                    column_names: Arc::clone(&column_names),
                });
            }
        }
    }
}

/// granite patch: how many bytes of commands go out before their answers are
/// read: less than the socket buffers of the two ends hold, so neither end
/// waits for the other to read.
const TOGETHER_BYTES: usize = 32 * 1024;

/// granite patch: statements sent together (see `crate::together`).
impl MySqlConnection {
    /// Runs `jobs` in order, the reads next to each other in one write.
    pub(crate) async fn run_together(&mut self, jobs: Vec<Job>) {
        let mut jobs = VecDeque::from(jobs);
        while let Some(mut first) = jobs.pop_front() {
            let mut reads = VecDeque::new();
            if self.goes_together(&first) {
                while reads.len() + 1 < self.inner.cache_statement.capacity()
                    && jobs.front().is_some_and(|next| self.goes_together(next))
                {
                    reads.extend(jobs.pop_front());
                }
            }
            if reads.is_empty() {
                let arguments = first.arguments.take();
                let outcome = self
                    .run_all(first.sql.clone(), arguments, first.persistent, first.keep)
                    .await;
                first.finish(outcome);
                continue;
            }
            reads.push_front(first);
            if let Err(error) = self.run_reads(&mut reads).await {
                // Nothing more can be read from this connection.
                reads.extend(jobs);
                return fail(reads, error);
            }
        }
    }

    /// A write goes by itself (what waits for one is sent with it, see
    /// [`Self::queue_before_write`]), and so does a statement that is not kept.
    fn goes_together(&self, job: &Job) -> bool {
        job.persistent
            && job.arguments.is_some()
            && self.inner.cache_statement.is_enabled()
            && !super::may_write(job.sql.as_str())
    }

    /// Runs `jobs`, each of which [`Self::goes_together`]. A job leaves the
    /// queue once it has its outcome, an error of its own included; an error
    /// that ends the connection is returned.
    async fn run_reads(&mut self, jobs: &mut VecDeque<Job>) -> Result<(), Error> {
        self.inner.stream.wait_until_ready().await?;
        // Until every answer is read, nobody else can use the connection.
        self.inner.stream.in_command = true;

        let mut statements = self.statements_of(jobs).await?;
        while !jobs.is_empty() {
            let mut sent = 0;
            while sent < jobs.len() && !self.enough_to_send() {
                if let (Ok(statement), Some(arguments)) = (&statements[sent], &jobs[sent].arguments)
                {
                    self.inner.stream.sequence_id = 0;
                    self.inner.stream.write_packet(StatementExecute {
                        statement: *statement,
                        arguments,
                    })?;
                }
                sent += 1;
            }
            self.inner.stream.flush().await?;

            for statement in statements.drain(..sent) {
                let outcome = match statement {
                    Ok(statement) => {
                        let mut logger =
                            QueryLogger::new(jobs[0].sql.clone(), self.inner.log_settings.clone());
                        self.inner.stream.waiting.push_back(Waiting::Result);
                        let read = self
                            .read_all(
                                &mut logger,
                                MySqlValueFormat::Binary,
                                Some(statement),
                                jobs[0].keep,
                            )
                            .await;
                        match read {
                            Ok(read) => Ok(read),
                            Err(error) => Err(self.said_by_server(error)?),
                        }
                    }
                    Err(error) => Err(error),
                };
                if let Some(job) = jobs.pop_front() {
                    job.finish(outcome);
                }
            }
        }

        self.inner.stream.in_command = false;
        Ok(())
    }

    /// The statement of each of `jobs`; those not kept yet are prepared, in
    /// one write as well.
    async fn statements_of(
        &mut self,
        jobs: &VecDeque<Job>,
    ) -> Result<VecDeque<Result<u32, Error>>, Error> {
        // This also makes the ones known the last to leave a full cache.
        let missing: Vec<bool> = jobs
            .iter()
            .map(|job| {
                let known = self.inner.cache_statement.get_mut(job.sql.as_str());
                known.is_none()
            })
            .collect();
        let mut refused: Vec<Option<Error>> = jobs.iter().map(|_| None).collect();

        let mut sent = 0;
        while sent < jobs.len() {
            let from = sent;
            while sent < jobs.len() && !self.enough_to_send() {
                if missing[sent] {
                    self.inner.stream.sequence_id = 0;
                    self.inner.stream.write_packet(Prepare {
                        query: jobs[sent].sql.as_str(),
                    })?;
                }
                sent += 1;
            }
            if !missing[from..sent].contains(&true) {
                continue;
            }
            self.inner.stream.flush().await?;
            for at in (from..sent).filter(|&at| missing[at]) {
                match self.read_prepared().await {
                    Ok((id, metadata)) => {
                        self.keep_statement(jobs[at].sql.as_str(), id, &metadata)
                            .await?;
                    }
                    Err(error) => refused[at] = Some(self.said_by_server(error)?),
                }
            }
        }

        Ok(jobs
            .iter()
            .zip(refused)
            .map(|(job, refused)| {
                if let Some(error) = refused {
                    return Err(error);
                }
                let given = job.arguments.as_ref().map_or(0, |it| it.types.len());
                match self.inner.cache_statement.get_mut(job.sql.as_str()) {
                    Some((statement, metadata)) if metadata.parameters == given => Ok(*statement),
                    Some((_, metadata)) => Err(err_protocol!(
                        "prepared statement expected {} parameters but {given} parameters were provided",
                        metadata.parameters,
                    )),
                    None => Err(err_protocol!("a prepared statement was not kept")),
                }
            })
            .collect())
    }

    fn enough_to_send(&self) -> bool {
        self.inner.stream.write_buffer().get().len() >= TOGETHER_BYTES
    }

    /// `error`, if it is the server's whole answer to one command, so the
    /// next answer can be read; any other error is returned as the `Err`.
    fn said_by_server(&mut self, error: Error) -> Result<Error, Error> {
        // `recv_packet` says so by ending the command.
        if self.inner.stream.in_command {
            return Err(error);
        }
        self.inner.stream.in_command = true;
        Ok(error)
    }
}

impl<'c> Executor<'c> for &'c mut MySqlConnection {
    type Database = MySql;

    // granite patch: every row at once, without the row streams (`run_all`).
    fn fetch_all<'e, 'q, E>(self, mut query: E) -> BoxFuture<'e, Result<Vec<MySqlRow>, Error>>
    where
        'c: 'e,
        E: Execute<'q, Self::Database>,
        'q: 'e,
        E: 'q,
    {
        let arguments = query.take_arguments().map_err(Error::Encode);
        let persistent = query.persistent();

        Box::pin(async move {
            let sql = query.sql();
            let arguments = arguments?;

            let (rows, _) = self
                .run_all(sql, arguments, persistent, usize::MAX)
                .await?;

            Ok(rows)
        })
    }

    // granite patch: without the row streams (`run_all`).
    fn execute<'e, 'q, E>(self, mut query: E) -> BoxFuture<'e, Result<MySqlQueryResult, Error>>
    where
        'c: 'e,
        E: Execute<'q, Self::Database>,
        'q: 'e,
        E: 'q,
    {
        let arguments = query.take_arguments().map_err(Error::Encode);
        let persistent = query.persistent();

        Box::pin(async move {
            let sql = query.sql();
            let arguments = arguments?;
            let (_, done) = self.run_all(sql, arguments, persistent, 0).await?;

            Ok(done)
        })
    }

    fn fetch_many<'e, 'q, E>(
        self,
        mut query: E,
    ) -> BoxStream<'e, Result<Either<MySqlQueryResult, MySqlRow>, Error>>
    where
        'c: 'e,
        E: Execute<'q, Self::Database>,
        'q: 'e,
        E: 'q,
    {
        let arguments = query.take_arguments().map_err(Error::Encode);
        let persistent = query.persistent();

        Box::pin(try_stream! {
        let sql = query.sql();
            let arguments = arguments?;
            let mut s = pin!(self.run(sql, arguments, persistent).await?);

            while let Some(v) = s.try_next().await? {
                r#yield!(v);
            }

            Ok(())
        })
    }

    // granite patch: without the row streams (`run_all`); rows after the
    // first are read here, not when the connection is next used.
    fn fetch_optional<'e, 'q, E>(
        self,
        mut query: E,
    ) -> BoxFuture<'e, Result<Option<MySqlRow>, Error>>
    where
        'c: 'e,
        E: Execute<'q, Self::Database>,
        'q: 'e,
        E: 'q,
    {
        let arguments = query.take_arguments().map_err(Error::Encode);
        let persistent = query.persistent();

        Box::pin(async move {
            let sql = query.sql();
            let arguments = arguments?;
            let (mut rows, _) = self.run_all(sql, arguments, persistent, 1).await?;

            Ok(rows.pop())
        })
    }

    fn prepare_with<'e>(
        self,
        sql: SqlStr,
        _parameters: &'e [MySqlTypeInfo],
    ) -> BoxFuture<'e, Result<MySqlStatement, Error>>
    where
        'c: 'e,
    {
        Box::pin(async move {
            self.inner.stream.wait_until_ready().await?;
            // granite patch: see `MySqlStream::in_command`
            self.inner.stream.in_command = true;

            let metadata = if self.inner.cache_statement.is_enabled() {
                self.get_or_prepare_statement(sql.as_str()).await?.1
            } else {
                let (id, metadata) = self.prepare_statement(sql.as_str()).await?;

                self.inner
                    .stream
                    .send_packet(StmtClose { statement: id })
                    .await?;

                metadata
            };
            self.inner.stream.in_command = false;

            Ok(MySqlStatement {
                sql,
                // metadata has internal Arcs for expensive data structures
                metadata: metadata.clone(),
            })
        })
    }

    #[doc(hidden)]
    #[cfg(feature = "offline")]
    fn describe<'e>(
        self,
        sql: SqlStr,
    ) -> BoxFuture<'e, Result<crate::describe::Describe<MySql>, Error>>
    where
        'c: 'e,
    {
        Box::pin(async move {
            self.inner.stream.wait_until_ready().await?;
            // granite patch: see `MySqlStream::in_command`
            self.inner.stream.in_command = true;

            let (id, metadata) = self.prepare_statement(sql.as_str()).await?;

            self.inner
                .stream
                .send_packet(StmtClose { statement: id })
                .await?;
            self.inner.stream.in_command = false;

            let columns = (*metadata.columns).clone();

            let nullable = columns
                .iter()
                .map(|col| {
                    col.flags
                        .map(|flags| !flags.contains(crate::protocol::text::ColumnFlags::NOT_NULL))
                })
                .collect();

            Ok(crate::describe::Describe {
                parameters: Some(Either::Right(metadata.parameters)),
                columns,
                nullable,
            })
        })
    }
}

fn recv_next_result_column(def: &ColumnDefinition, ordinal: usize) -> Result<MySqlColumn, Error> {
    // if the alias is empty, use the alias
    // only then use the name
    let column_name = def.name()?;

    let name = match (def.name()?, def.alias()?) {
        (_, alias) if !alias.is_empty() => UStr::new(alias),
        (name, _) => UStr::new(name),
    };

    let table = def.table()?;

    let origin = if table.is_empty() {
        ColumnOrigin::Expression
    } else {
        let schema = def.schema()?;

        ColumnOrigin::Table(TableColumn {
            table: if !schema.is_empty() {
                format!("{schema}.{table}").into()
            } else {
                table.into()
            },
            name: column_name.into(),
        })
    };

    let type_info = MySqlTypeInfo::from_column(def);

    Ok(MySqlColumn {
        name,
        type_info,
        ordinal,
        flags: Some(def.flags),
        origin,
    })
}

async fn recv_result_metadata(
    stream: &mut MySqlStream,
    num_columns: usize,
    columns: &mut Vec<MySqlColumn>,
) -> Result<HashMap<UStr, usize>, Error> {
    // the result-set metadata is primarily a listing of each output
    // column in the result-set

    // MySQL (and MariaDB) enforce a hard limit of 4096 columns per result set;
    // reject larger claimed counts before they are used to size allocations,
    // as a hostile server could otherwise force an arbitrarily large allocation
    if num_columns > 4096 {
        return Err(err_protocol!(
            "result-set metadata claims {num_columns} columns but the maximum supported is 4096"
        ));
    }

    let mut column_names = HashMap::with_capacity(num_columns);

    columns.clear();
    columns.reserve(num_columns);

    for ordinal in 0..num_columns {
        let def: ColumnDefinition = stream.recv().await?;

        let column = recv_next_result_column(&def, ordinal)?;

        column_names.insert(column.name.clone(), ordinal);
        columns.push(column);
    }

    stream.maybe_recv_eof().await?;

    Ok(column_names)
}
