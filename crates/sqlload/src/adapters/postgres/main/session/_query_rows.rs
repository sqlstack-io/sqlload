//! Read a query's rows.

use tokio_postgres::SimpleQueryMessage;

use crate::adapters::postgres::_helpers::session::{query_error, session};
use crate::adapters::postgres::models::{PostgresDestination, PostgresLink};
use crate::adapters::session::main::_query_rows::query_rows as query_caller;
use crate::loader::errors::LoaderError;

/// The first column of every row `query` returns, as Postgres prints it, NULL included.
pub(in crate::adapters) async fn query_rows(
    destination: &PostgresDestination,
    query: &str,
) -> Result<Vec<Option<String>>, LoaderError> {
    let own = match &destination.link {
        PostgresLink::Own(own) => own,
        PostgresLink::Caller(caller) => {
            return Ok(query_caller(caller, query.to_owned())
                .await?
                .into_iter()
                .map(|row| row.into_iter().next().flatten())
                .collect());
        }
    };
    let held = session(own).await?;
    let Some((client, _)) = held.as_ref() else {
        return Ok(Vec::new());
    };
    let messages = client.simple_query(query).await.map_err(query_error)?;
    Ok(messages
        .iter()
        .filter_map(|message| match message {
            SimpleQueryMessage::Row(row) => Some(row.get(0).map(str::to_owned)),
            _ => None,
        })
        .collect())
}
