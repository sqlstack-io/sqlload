//! A query's run on Databricks: a read-only check, `DESCRIBE QUERY` for its columns' types, the statement started with its result as Arrow files behind links, polled until done, and its files downloaded in order; a stop cancels the statement on the warehouse.

use std::io::Cursor;
use std::sync::Arc;
use std::time::Instant;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_ipc::reader::StreamReader;
use arrow_schema::SchemaRef;
use futures_util::{StreamExt, stream};
use serde_json::{Value, json};
use tokio::sync::mpsc;

use crate::column_types::main::exact_cast::exact_cast;
use crate::databricks_api::main::arrow_result::arrow_result;
use crate::databricks_api::main::cancel_statement::cancel_statement;
use crate::databricks_api::main::download_link::download_link;
use crate::databricks_api::main::poll_statement::poll_statement;
use crate::databricks_api::main::result_chunk::result_chunk;
use crate::databricks_api::main::start_statement::start_statement;
use crate::databricks_api::models::{ArrowResult, ResultLink};
use crate::query::_helpers::databricks::columns::{planned_schema, read_as_text};
use crate::query::_helpers::databricks::params::bound;
use crate::query::_helpers::databricks::session::{DatabricksQuery, api_error, statement_error};
use crate::query::_helpers::statement::params::{Lexing, first_keyword};
use crate::query::constants::{
    BATCHES_AHEAD, CANCEL_WAIT, DATABRICKS_CANCEL_ON_WAIT, DATABRICKS_CANCELED,
    DATABRICKS_DOWNLOAD_ATTEMPTS, DATABRICKS_DOWNLOADS_AHEAD, DATABRICKS_MAX_WAIT_SECS,
    DATABRICKS_MIN_WAIT_SECS, DATABRICKS_POLL_INTERVAL, DATABRICKS_READING_KEYWORDS,
    DESCRIBE_QUERY,
};
use crate::query::errors::QueryError;
use crate::query::models::{Param, QueryStream, Stops};
use sqlload_auth::http::errors::ApiError;

/// Why the query stopped before Databricks answered.
#[derive(Debug, Clone, Copy)]
enum Stop {
    Deadline,
    Cancel,
}

impl Stop {
    fn error(self) -> QueryError {
        match self {
            Self::Deadline => QueryError::DeadlineExceeded,
            Self::Cancel => QueryError::Cancelled,
        }
    }
}

/// Runs `sql` on `session`, its stream ending early at `stops`.
pub(crate) async fn run(
    session: Arc<DatabricksQuery>,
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
    if deadline.is_some_and(|deadline| remaining_ms(deadline) == 0) {
        return Err(QueryError::DeadlineExceeded);
    }
    if stops.cancel.is_cancelled() {
        return Err(QueryError::Cancelled);
    }
    let reads = first_keyword(sql, Lexing::Databricks)
        .is_some_and(|keyword| DATABRICKS_READING_KEYWORDS.contains(&keyword.as_str()));
    if !reads {
        return Err(QueryError::ReadOnly(
            "a Databricks query starts with SELECT, WITH, VALUES, TABLE or FROM".to_owned(),
        ));
    }
    let (sql, parameters) = bound(sql, params)?;
    let described = finished(
        &session,
        &stops,
        json!({
            "statement": format!("{DESCRIBE_QUERY}{sql}"),
            "parameters": parameters,
            "disposition": "INLINE",
            "format": "JSON_ARRAY",
        }),
    )
    .await?;
    let columns = described_columns(&described);
    let schema = planned_schema(&columns, &session.zone);
    let statement = match schema.fields().iter().any(|field| read_as_text(field)) {
        true => with_text_casts(&sql, &schema),
        false => sql,
    };
    let response = finished(
        &session,
        &stops,
        json!({
            "statement": statement,
            "parameters": parameters,
            "disposition": "EXTERNAL_LINKS",
            "format": "ARROW_STREAM",
        }),
    )
    .await?;
    let result = arrow_result(&response).map_err(api_error)?;
    let (sender, batches) = mpsc::channel(BATCHES_AHEAD);
    let cancel = stops.cancel.clone();
    let stream_schema = schema.clone();
    tokio::spawn(async move {
        let _busy = busy;
        let read = read_chunks((&session, &result), &stream_schema, &stops, &sender).await;
        if let Err(error) = read {
            let _ = sender.send(Err(error)).await;
        }
    });
    Ok(QueryStream {
        schema,
        batches,
        _cancel_on_drop: cancel.drop_guard(),
    })
}

/// The statement `request` (without the warehouse, wait and timeout fields, which this adds) run to its end: its finished response, or its failure, or the stop that came first, after which the statement is cancelled.
async fn finished(
    session: &Arc<DatabricksQuery>,
    stops: &Stops,
    mut request: Value,
) -> Result<Value, QueryError> {
    let (wait, on_timeout) = waiting(stops.deadline);
    let server_cancels = on_timeout == DATABRICKS_CANCEL_ON_WAIT;
    request["warehouse_id"] = Value::from(session.client.warehouse_id.clone());
    request["wait_timeout"] = Value::from(wait);
    request["on_wait_timeout"] = Value::from(on_timeout);
    let owned = session.clone();
    let mut start = tokio::spawn(async move { start_statement(&owned.client, &request).await });
    let started = tokio::select! {
        biased;
        () = stops.cancel.cancelled() => Err(Stop::Cancel),
        () = until(stops.deadline) => Err(Stop::Deadline),
        started = &mut start => Ok(started),
    };
    let mut response = match started {
        Ok(Ok(response)) => response.map_err(|error| failed(error, stops.deadline))?,
        Ok(Err(joined)) => {
            return Err(QueryError::Sql {
                message: format!("starting the Databricks statement failed: {joined}"),
                code: None,
            });
        }
        Err(stop) => {
            let owned = session.clone();
            tokio::spawn(async move {
                if let Ok(Ok(response)) = start.await
                    && let Some(id) = running_id(&response)
                {
                    cancel_statement(&owned.client, &id).await;
                }
            });
            return Err(stop.error());
        }
    };
    while let Some(id) = running_id(&response) {
        let polled = tokio::select! {
            biased;
            () = stops.cancel.cancelled() => Err(Stop::Cancel),
            () = until(stops.deadline) => Err(Stop::Deadline),
            polled = async {
                tokio::time::sleep(DATABRICKS_POLL_INTERVAL).await;
                poll_statement(&session.client, &id).await
            } => Ok(polled),
        };
        response = match polled {
            Ok(Ok(polled)) => polled,
            Ok(Err(error)) => {
                let error = failed(error, stops.deadline);
                cancelled(session, &id).await;
                return Err(error);
            }
            Err(stop) => {
                cancelled(session, &id).await;
                return Err(stop.error());
            }
        };
    }
    let past_deadline = stops
        .deadline
        .is_some_and(|deadline| remaining_ms(deadline) == 0);
    let cancelled_at_wait = server_cancels && response["status"]["state"] == DATABRICKS_CANCELED;
    match statement_error(&response) {
        Some(_) if past_deadline || cancelled_at_wait => Err(QueryError::DeadlineExceeded),
        Some(error) => Err(error),
        None => Ok(response),
    }
}

/// Asks Databricks to cancel statement `id`, waiting for it no longer than [`CANCEL_WAIT`].
async fn cancelled(session: &DatabricksQuery, id: &str) {
    if tokio::time::timeout(CANCEL_WAIT, cancel_statement(&session.client, id))
        .await
        .is_err()
    {
        tracing::warn!(
            statement_id = id,
            "Databricks did not take a query's cancel in time"
        );
    }
}

/// The statement id of a response still pending or running.
fn running_id(response: &Value) -> Option<String> {
    matches!(
        response["status"]["state"].as_str(),
        Some("PENDING" | "RUNNING")
    )
    .then(|| {
        response["statement_id"]
            .as_str()
            .unwrap_or_default()
            .to_owned()
    })
}

/// The `wait_timeout` and `on_wait_timeout` for a statement started with `deadline` ahead: wait on the server for up to 50 seconds, and let the server cancel it at the wait's end when the deadline falls within it; a deadline under 5 seconds away, the shortest wait Databricks takes, waits not at all and continues, as Databricks refuses `CANCEL` without a wait, and the query's own deadline cancels it.
fn waiting(deadline: Option<Instant>) -> (String, &'static str) {
    let Some(deadline) = deadline else {
        return (format!("{DATABRICKS_MAX_WAIT_SECS}s"), "CONTINUE");
    };
    let seconds = remaining_ms(deadline).div_ceil(1000);
    let wait = match seconds >= DATABRICKS_MIN_WAIT_SECS {
        true => seconds.min(DATABRICKS_MAX_WAIT_SECS),
        false => 0,
    };
    let on_timeout = match wait > 0 && seconds <= DATABRICKS_MAX_WAIT_SECS {
        true => DATABRICKS_CANCEL_ON_WAIT,
        false => "CONTINUE",
    };
    (format!("{wait}s"), on_timeout)
}

/// Each column `DESCRIBE QUERY` answered with: its name and SQL type.
fn described_columns(response: &Value) -> Vec<(String, String)> {
    response["result"]["data_array"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|row| {
            (
                row[0].as_str().unwrap_or_default().to_owned(),
                row[1].as_str().unwrap_or_default().to_owned(),
            )
        })
        .collect()
}

/// `sql` wrapped so each column read as text is cast to `STRING`, every column kept in place under its own name.
fn with_text_casts(sql: &str, schema: &SchemaRef) -> String {
    let positions: Vec<String> = (0..schema.fields().len())
        .map(|index| format!("c{index}"))
        .collect();
    let selected: Vec<String> = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            let name = format!("`{}`", field.name().replace('`', "``"));
            match read_as_text(field) {
                true => format!("CAST(q.c{index} AS STRING) AS {name}"),
                false => format!("q.c{index} AS {name}"),
            }
        })
        .collect();
    format!(
        "SELECT {} FROM ({sql}\n) AS q({})",
        selected.join(", "),
        positions.join(", ")
    )
}

/// Sends every chunk of `result`'s batches, in order and in `schema`'s types, to `sender` until they end, the query stops, or the stream is dropped; the statement has finished, so a stop only ends the downloads. A result with no chunks sends one empty batch.
async fn read_chunks(
    (session, result): (&DatabricksQuery, &ArrowResult),
    schema: &SchemaRef,
    stops: &Stops,
    sender: &mpsc::Sender<Result<RecordBatch, QueryError>>,
) -> Result<(), QueryError> {
    if result.chunk_count == 0 {
        let _ = sender
            .send(Ok(RecordBatch::new_empty(schema.clone())))
            .await;
        return Ok(());
    }
    let mut chunks = stream::iter(0..result.chunk_count)
        .map(|index| chunk(session, result, index))
        .buffered(DATABRICKS_DOWNLOADS_AHEAD);
    loop {
        let next = tokio::select! {
            biased;
            () = stops.cancel.cancelled() => return Err(QueryError::Cancelled),
            () = until(stops.deadline) => return Err(QueryError::DeadlineExceeded),
            next = chunks.next() => next,
        };
        let Some(body) = next else {
            return Ok(());
        };
        let body = body.map_err(|error| failed(error, stops.deadline))?;
        let invalid = |error: arrow_schema::ArrowError| QueryError::Decode(error.to_string());
        for batch in StreamReader::try_new(Cursor::new(body), None).map_err(invalid)? {
            let converted = converted(&batch.map_err(invalid)?, schema)?;
            if sender.send(Ok(converted)).await.is_err() {
                return Err(QueryError::Cancelled);
            }
        }
    }
}

/// Chunk `index`'s file, through the link the result came with or a fresh one, downloaded again through a fresh link when a download fails.
async fn chunk(
    session: &DatabricksQuery,
    result: &ArrowResult,
    index: usize,
) -> Result<bytes::Bytes, ApiError> {
    let mut link: Option<ResultLink> = result
        .links
        .iter()
        .find(|link| link.chunk_index == index)
        .cloned();
    let mut attempt = 1;
    loop {
        let current = match link.take() {
            Some(link) => link,
            None => result_chunk(&session.client, (&result.statement_id, index)).await?,
        };
        match download_link(&session.client, &current).await {
            Ok(body) => return Ok(body),
            Err(error) if attempt < DATABRICKS_DOWNLOAD_ATTEMPTS => {
                tracing::debug!(%error, attempt, chunk = index, "downloading a Databricks query result file again");
                attempt += 1;
            }
            Err(error) => return Err(error),
        }
    }
}

/// `batch`, as Databricks wrote it, in `schema`'s planned types, its columns matched by place.
fn converted(batch: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch, QueryError> {
    if batch.num_columns() != schema.fields().len() {
        return Err(QueryError::Decode(format!(
            "Databricks sent {} columns where DESCRIBE QUERY named {}",
            batch.num_columns(),
            schema.fields().len()
        )));
    }
    let columns = batch
        .columns()
        .iter()
        .zip(schema.fields())
        .map(|(column, field)| {
            exact_cast(column, field.data_type())
                .map_err(|error| QueryError::Decode(format!("column {}: {error}", field.name())))
        })
        .collect::<Result<Vec<ArrayRef>, QueryError>>()?;
    RecordBatch::try_new(schema.clone(), columns)
        .map_err(|error| QueryError::Decode(error.to_string()))
}

/// A failed call's error: past the deadline, the deadline's.
fn failed(error: ApiError, deadline: Option<Instant>) -> QueryError {
    match deadline {
        Some(deadline) if remaining_ms(deadline) == 0 => QueryError::DeadlineExceeded,
        _ => api_error(error),
    }
}

/// Milliseconds left until `deadline`, 0 once it has passed.
fn remaining_ms(deadline: Instant) -> u64 {
    u64::try_from(
        deadline
            .saturating_duration_since(Instant::now())
            .as_millis(),
    )
    .unwrap_or(u64::MAX)
}

/// Ends at `deadline`, or never without one.
async fn until(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
        None => std::future::pending().await,
    }
}
