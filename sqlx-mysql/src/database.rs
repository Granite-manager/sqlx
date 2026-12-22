use crate::error::Error;
use crate::executor::Execute;
use crate::pool::Pool;
use crate::together::Queue;
use crate::value::{MySqlValue, MySqlValueRef};
use crate::{
    MySqlArguments, MySqlColumn, MySqlConnection, MySqlQueryResult, MySqlRow, MySqlStatement,
    MySqlTransactionManager, MySqlTypeInfo,
};
use futures_core::future::BoxFuture;
pub(crate) use sqlx_core::database::{Database, HasStatementCache};

/// MySQL database driver.
#[derive(Debug)]
pub struct MySql;

impl Database for MySql {
    type Connection = MySqlConnection;

    type TransactionManager = MySqlTransactionManager;

    type Row = MySqlRow;

    type QueryResult = MySqlQueryResult;

    type Column = MySqlColumn;

    type TypeInfo = MySqlTypeInfo;

    type Value = MySqlValue;
    type ValueRef<'r> = MySqlValueRef<'r>;

    type Arguments = MySqlArguments;
    type ArgumentBuffer = Vec<u8>;

    type Statement = MySqlStatement;

    const NAME: &'static str = "MySQL";

    const URL_SCHEMES: &'static [&'static str] = &["mysql", "mariadb"];

    // granite patch: see `together`
    fn run_on_pool<'e, 'q: 'e, E>(
        pool: &Pool<Self>,
        mut query: E,
        keep: usize,
    ) -> Result<BoxFuture<'e, Result<(Vec<MySqlRow>, MySqlQueryResult), Error>>, E>
    where
        E: 'q + Execute<'q, Self>,
    {
        let Some(queue) = Queue::current(pool) else {
            return Err(query);
        };
        let arguments = match query.take_arguments() {
            Ok(arguments) => arguments,
            Err(error) => return Ok(Box::pin(std::future::ready(Err(Error::Encode(error))))),
        };
        let persistent = query.persistent();
        Ok(Box::pin(queue.push(query.sql(), arguments, persistent, keep)))
    }
}

impl HasStatementCache for MySql {}
