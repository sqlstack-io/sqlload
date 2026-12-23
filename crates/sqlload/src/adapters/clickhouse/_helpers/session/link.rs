//! Run statements, queries and inserts over whichever link reaches the server.

use crate::adapters::clickhouse::_helpers::session::http::{send, written_rows};
use crate::adapters::clickhouse::_helpers::session::rows::text_rows;
use crate::adapters::clickhouse::_helpers::session::runner::exception_code;
use crate::adapters::clickhouse::models::{ClickHouseDestination, ClickHouseLink};
use crate::adapters::session::main::_copy_data::copy_data;
use crate::adapters::session::main::_execute_statement::execute_statement;
use crate::adapters::session::main::_query_rows::query_rows;
use crate::adapters::session::main::_write_rows::write_rows;
use crate::loader::errors::LoaderError;
use sqlload_auth::http::errors::ApiError;

/// Run one statement.
pub(crate) async fn run_statement(
    destination: &ClickHouseDestination,
    statement: &str,
) -> Result<(), ApiError> {
    match &destination.link {
        ClickHouseLink::Http(http) => send(http, None, statement.as_bytes().to_vec())
            .await
            .map(|_| ()),
        ClickHouseLink::Caller(session) => execute_statement(session, statement.to_owned(), ())
            .await
            .map_err(caller_error),
    }
}

/// The rows `query` returns, each value as text (`None` for NULL).
pub(crate) async fn text_query(
    destination: &ClickHouseDestination,
    query: &str,
) -> Result<Vec<Vec<Option<String>>>, ApiError> {
    match &destination.link {
        ClickHouseLink::Http(http) => {
            let text = send(
                http,
                None,
                format!("{query} FORMAT JSONCompactStrings").into_bytes(),
            )
            .await?;
            text_rows(&text)
        }
        ClickHouseLink::Caller(session) => query_rows(session, query.to_owned())
            .await
            .map_err(caller_error),
    }
}

/// Send `data` as the input of `statement` (`INSERT INTO ... FORMAT ArrowStream`).
pub(crate) async fn insert_data(
    destination: &ClickHouseDestination,
    statement: &str,
    data: Vec<u8>,
) -> Result<(), ApiError> {
    match &destination.link {
        ClickHouseLink::Http(http) => send(http, Some(statement), data).await.map(|_| ()),
        ClickHouseLink::Caller(session) => copy_data(session, statement.to_owned(), data)
            .await
            .map_err(caller_error),
    }
}

/// Run `statement` (an `INSERT ... SELECT`) with its query `parameters`, and return the rows it wrote.
pub(crate) async fn written(
    destination: &ClickHouseDestination,
    statement: &str,
    parameters: &[(String, String)],
) -> Result<u64, ApiError> {
    match &destination.link {
        ClickHouseLink::Http(http) => written_rows(http, statement, parameters).await,
        ClickHouseLink::Caller(session) => {
            write_rows(session, statement.to_owned(), parameters.to_vec())
                .await
                .map_err(caller_error)
        }
    }
}

/// A caller's error as ClickHouse's own: its exception code, from the text every client reports (`Code: 48. DB::Exception: ...`), picks a step's fallback.
fn caller_error(error: LoaderError) -> ApiError {
    let message = error.to_string();
    ApiError::Status {
        status: 0,
        code: exception_code(&message).unwrap_or_default(),
        message,
    }
}
