//! A query's run on Postgres: a read-only transaction, the deadline as `statement_timeout`, rows streamed into batches, and a cancel request on deadline, cancel or a dropped stream.

use std::sync::Arc;
use std::time::Instant;

use arrow_array::RecordBatch;
use futures_util::StreamExt;
use tokio::sync::mpsc;
use tokio_postgres::types::{FromSql, Type};

use crate::postgres_source::main::cancel_session::cancel_session;
use crate::postgres_source::main::connection_address::connection_address;
use crate::query::_helpers::postgres::decode::Column;
use crate::query::_helpers::postgres::session::{PostgresQuery, Prepared, prepare, sql_error};
use crate::query::constants::{BATCH_ROWS, BATCHES_AHEAD, QUERY_CANCELED};
use crate::query::errors::QueryError;
use crate::query::models::{Param, QueryStream, Stops};

/// Why the query was told to stop, so the server's "canceling statement" error reads as that.
#[derive(Debug, Clone, Copy)]
enum Stop {
    Deadline,
    Cancel,
}

/// Runs `sql` on `session`, its stream ending early at `stops`.
pub(crate) async fn run(
    session: Arc<PostgresQuery>,
    sql: &str,
    params: &[Param],
    stops: Stops,
) -> Result<QueryStream, QueryError> {
    let deadline = stops.deadline;
    let busy = tokio::select! {
        biased;
        () = stops.cancel.cancelled() => return Err(QueryError::Cancelled),
        () = until(deadline) => return Err(QueryError::DeadlineExceeded),
        busy = session.busy.clone().lock_owned() => busy,
    };
    let remaining = |deadline: Instant| deadline.saturating_duration_since(Instant::now());
    if deadline.is_some_and(|deadline| remaining(deadline).is_zero()) {
        return Err(QueryError::DeadlineExceeded);
    }
    if stops.cancel.is_cancelled() {
        return Err(QueryError::Cancelled);
    }
    let client = &session.client;
    let begun = async {
        client.batch_execute("BEGIN READ ONLY").await?;
        if let Some(deadline) = deadline {
            let millis = remaining(deadline).as_millis().max(1);
            client
                .batch_execute(&format!("SET LOCAL statement_timeout = {millis}"))
                .await?;
        }
        Ok::<_, tokio_postgres::Error>(())
    };
    if let Err(error) = begun.await {
        let _ = client.batch_execute("ROLLBACK").await;
        return Err(sql_error(&error));
    }
    let prepared = match prepare(&session, sql, params).await {
        Ok(prepared) => prepared,
        Err(error) => {
            let _ = client.batch_execute("ROLLBACK").await;
            return Err(error);
        }
    };
    let schema = prepared.schema.clone();
    let (sender, batches) = mpsc::channel(BATCHES_AHEAD);
    let cancel = stops.cancel.clone();
    tokio::spawn(async move {
        let _busy = busy;
        let outcome = stream_rows(&session, &prepared, &stops, &sender).await;
        let finish = match &outcome {
            Ok(()) => "COMMIT",
            Err(_) => "ROLLBACK",
        };
        if session.client.batch_execute(finish).await.is_err() {
            let _ = session.client.batch_execute("ROLLBACK").await;
        }
        if let Err(error) = outcome {
            let _ = sender.send(Err(error)).await;
        }
    });
    Ok(QueryStream {
        schema,
        batches,
        _cancel_on_drop: cancel.drop_guard(),
    })
}

/// Sends `prepared`'s rows to `sender` in batches until they end, the query stops, or the stream is dropped.
async fn stream_rows(
    session: &PostgresQuery,
    prepared: &Prepared,
    stops: &Stops,
    sender: &mpsc::Sender<Result<RecordBatch, QueryError>>,
) -> Result<(), QueryError> {
    let (deadline, token) = (stops.deadline, &stops.cancel);
    let rows = session
        .client
        .query_raw(&prepared.statement, prepared.params.iter())
        .await;
    let rows = rows.map_err(|error| sql_error(&error))?;
    futures_util::pin_mut!(rows);
    let mut columns: Vec<Column> = prepared
        .schema
        .fields()
        .iter()
        .zip(&prepared.decoders)
        .map(|(field, decoder)| Column::new(field, decoder))
        .collect();
    let mut buffered = 0;
    let mut stopped: Option<Stop> = None;
    let sleep = until(deadline);
    futures_util::pin_mut!(sleep);
    loop {
        let next = tokio::select! {
            biased;
            () = token.cancelled(), if stopped.is_none() => {
                stopped = Some(Stop::Cancel);
                cancel_statement(session).await;
                continue;
            }
            () = &mut sleep, if stopped.is_none() => {
                stopped = Some(Stop::Deadline);
                cancel_statement(session).await;
                continue;
            }
            next = rows.next() => next,
        };
        let row = match next {
            None => break,
            Some(Ok(row)) => row,
            Some(Err(error)) => return Err(stopped_error(&error, stopped)),
        };
        for (index, column) in columns.iter_mut().enumerate() {
            let raw: Option<Raw<'_>> = row
                .try_get(index)
                .map_err(|error| QueryError::Decode(error.to_string()))?;
            column.append(raw.map(|raw| raw.0)).map_err(|reason| {
                QueryError::Decode(format!(
                    "column {:?}: {reason}",
                    prepared.schema.field(index).name()
                ))
            })?;
        }
        buffered += 1;
        if buffered == BATCH_ROWS {
            buffered = 0;
            let batch = batch(prepared, &mut columns)?;
            if sender.send(Ok(batch)).await.is_err() {
                cancel_statement(session).await;
                return Err(QueryError::Cancelled);
            }
        }
    }
    if let Some(stop) = stopped {
        return Err(match stop {
            Stop::Deadline => QueryError::DeadlineExceeded,
            Stop::Cancel => QueryError::Cancelled,
        });
    }
    if buffered > 0 || prepared.schema.fields().is_empty() {
        let batch = batch(prepared, &mut columns)?;
        let _ = sender.send(Ok(batch)).await;
    }
    Ok(())
}

/// Ends at `deadline`, or never without one.
async fn until(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
        None => std::future::pending().await,
    }
}

fn batch(prepared: &Prepared, columns: &mut [Column]) -> Result<RecordBatch, QueryError> {
    RecordBatch::try_new(
        prepared.schema.clone(),
        columns.iter_mut().map(Column::finish).collect(),
    )
    .map_err(|error| QueryError::Decode(error.to_string()))
}

/// The error a stopped or failed statement ends with: the stop's own reason for a cancelled statement.
fn stopped_error(error: &tokio_postgres::Error, stopped: Option<Stop>) -> QueryError {
    let Some(db) = error
        .as_db_error()
        .filter(|db| db.code().code() == QUERY_CANCELED)
    else {
        return sql_error(error);
    };
    match stopped {
        Some(Stop::Cancel) => QueryError::Cancelled,
        Some(Stop::Deadline) => QueryError::DeadlineExceeded,
        None if db.message().contains("statement timeout") => QueryError::DeadlineExceeded,
        None => sql_error(error),
    }
}

/// Asks the server to cancel the statement the session runs now.
async fn cancel_statement(session: &PostgresQuery) {
    let Ok(address) = connection_address("connection", Some(&session.connection)) else {
        return;
    };
    if let Err(error) = cancel_session(address, &session.cancel).await {
        tracing::warn!(%error, "could not send Postgres a cancel request for a query");
    }
}

/// A value's binary bytes, whatever its type.
struct Raw<'a>(&'a [u8]);

impl<'a> FromSql<'a> for Raw<'a> {
    fn from_sql(
        _ty: &Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(raw))
    }

    fn accepts(_ty: &Type) -> bool {
        true
    }
}
