//! Run a `session` source's queries on the caller's session.

use crate::adapters::session::main::_query_rows::query_rows;
use crate::adapters::session::models::SessionDestination;
use crate::loader::errors::LoaderError;

/// Each of `queries`' rows, run in order on `session`, every value as text; a failure names the index of the query that failed.
pub async fn source_text_rows(
    session: &SessionDestination,
    queries: Vec<String>,
) -> Result<Vec<Vec<Vec<Option<String>>>>, (usize, Box<LoaderError>)> {
    let mut answers = Vec::with_capacity(queries.len());
    for (index, query) in queries.into_iter().enumerate() {
        answers.push(
            query_rows(session, query)
                .await
                .map_err(|error| (index, Box::new(error)))?,
        );
    }
    Ok(answers)
}
