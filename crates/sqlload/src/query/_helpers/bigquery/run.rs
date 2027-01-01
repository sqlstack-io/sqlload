//! A query's run on BigQuery: a dry run that must report a `SELECT`, a job under its own id with the deadline as its `jobTimeoutMs`, its result table read through the Storage Read API, and a job cancel on deadline, cancel or a dropped stream.

use std::sync::Arc;
use std::time::Instant;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use tokio::sync::mpsc;

use crate::bigquery_api::main::jobs::cancel_query_job::cancel_query_job;
use crate::bigquery_api::main::jobs::dry_run_job::dry_run_job;
use crate::bigquery_api::main::jobs::job_destination::job_destination;
use crate::bigquery_api::main::jobs::poll_query_job::poll_query_job;
use crate::bigquery_api::main::jobs::start_query_job::start_query_job;
use crate::bigquery_api::main::read_streams::create_read_session::create_read_session;
use crate::bigquery_api::main::read_streams::read_stream::read_stream;
use crate::bigquery_api::models::ReadSessionRequest;
use crate::query::_helpers::bigquery::columns::{convert, planned_schema};
use crate::query::_helpers::bigquery::params::query_config;
use crate::query::_helpers::bigquery::session::{BigQueryQuery, api_error};
use crate::query::constants::{BATCHES_AHEAD, BIGQUERY_POLL_WAIT_MS, BIGQUERY_SELECT, CANCEL_WAIT};
use crate::query::errors::QueryError;
use crate::query::models::{Param, QueryStream, Stops};
use sqlload_auth::http::errors::ApiError;

/// Why the query stopped before BigQuery answered.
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
    session: Arc<BigQueryQuery>,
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
    if deadline.is_some_and(|deadline| remaining(deadline) == 0) {
        return Err(QueryError::DeadlineExceeded);
    }
    if stops.cancel.is_cancelled() {
        return Err(QueryError::Cancelled);
    }
    let client = &session.client;
    let query = query_config(sql, params);
    let planned = answered(&stops, dry_run_job(client, &query)).await?;
    let statement_type = planned["statistics"]["query"]["statementType"]
        .as_str()
        .unwrap_or_default();
    if statement_type != BIGQUERY_SELECT {
        return Err(QueryError::ReadOnly(format!(
            "BigQuery reads this statement as {statement_type}, not a SELECT"
        )));
    }
    let job = format!("sqlload_query_{}", uuid::Uuid::new_v4().simple());
    let timeout = deadline.map(|deadline| remaining(deadline).max(1));
    let started = stopping(&stops, start_query_job(client, &job, (&query, timeout))).await;
    let location = match started {
        Ok(Ok(location)) => location,
        Ok(Err(error)) => {
            let error = failed(error, deadline);
            cancelled(client, (&job, client.location())).await;
            return Err(error);
        }
        Err(stop) => {
            cancelled(client, (&job, client.location())).await;
            return Err(stop.error());
        }
    };
    let at = (job.as_str(), location.as_deref());
    loop {
        match stopping(&stops, poll_query_job(client, at, BIGQUERY_POLL_WAIT_MS)).await {
            Ok(Ok(true)) => break,
            Ok(Ok(false)) => {}
            Ok(Err(error)) => {
                let error = failed(error, deadline);
                cancelled(client, at).await;
                return Err(error);
            }
            Err(stop) => {
                cancelled(client, at).await;
                return Err(stop.error());
            }
        }
    }
    let table = answered(&stops, job_destination(client, at)).await?;
    let request = ReadSessionRequest {
        fields: &[],
        restriction: None,
        snapshot_ms: None,
        max_streams: 1,
    };
    let read = answered(&stops, create_read_session(client, &table, &request)).await?;
    let schema_bytes = read
        .arrow_schema
        .map(|schema| schema.serialized_schema)
        .unwrap_or_default();
    let fields = planned["statistics"]["query"]["schema"]["fields"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let schema = planned_schema(&fields)?;
    let streams: Vec<String> = read.streams.into_iter().map(|stream| stream.name).collect();
    let (sender, batches) = mpsc::channel(BATCHES_AHEAD);
    let cancel = stops.cancel.clone();
    let stream_schema = schema.clone();
    tokio::spawn(async move {
        let _busy = busy;
        let read = read_streams(
            &session,
            (&streams, &schema_bytes, &stream_schema),
            &stops,
            &sender,
        )
        .await;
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

/// Sends every batch of `streams`, in order, to `sender` until they end, the query stops, or the stream is dropped; the job has finished, so a stop only closes the read.
async fn read_streams(
    session: &BigQueryQuery,
    (streams, serialized, planned): (&[String], &[u8], &SchemaRef),
    stops: &Stops,
    sender: &mpsc::Sender<Result<RecordBatch, QueryError>>,
) -> Result<(), QueryError> {
    let undecoded: Arc<std::sync::Mutex<Option<QueryError>>> = Arc::default();
    for stream in streams {
        let (owned, planned, failure) = (sender.clone(), planned.clone(), undecoded.clone());
        let send = move |batch: RecordBatch| {
            let (sender, converted) = (owned.clone(), convert(&batch, &planned));
            let failure = failure.clone();
            async move {
                let batch = converted.map_err(|error| {
                    let reason = error.to_string();
                    *failure
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(error);
                    reason
                })?;
                sender
                    .send(Ok(batch))
                    .await
                    .map_err(|_| "the query's stream was dropped".to_owned())
            }
        };
        let read = read_stream(&session.client, (stream, serialized), send);
        let answer = stopping(stops, read).await;
        if let Some(error) = undecoded
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        {
            return Err(error);
        }
        match answer {
            Ok(Ok(_)) => {}
            Ok(Err(_)) if sender.is_closed() => return Err(QueryError::Cancelled),
            Ok(Err(error)) => return Err(failed(error, stops.deadline)),
            Err(stop) => return Err(stop.error()),
        }
    }
    Ok(())
}

/// Asks BigQuery to cancel the job at `at`, waiting for it no longer than [`CANCEL_WAIT`].
async fn cancelled(client: &crate::bigquery_api::models::BigQueryClient, at: (&str, Option<&str>)) {
    if tokio::time::timeout(CANCEL_WAIT, cancel_query_job(client, at))
        .await
        .is_err()
    {
        tracing::warn!(
            job = at.0,
            "BigQuery did not take a query job's cancel in time"
        );
    }
}

/// `call`'s answer, or the stop that came first.
async fn stopping<T>(
    stops: &Stops,
    call: impl Future<Output = Result<T, ApiError>>,
) -> Result<Result<T, ApiError>, Stop> {
    tokio::select! {
        biased;
        () = stops.cancel.cancelled() => Err(Stop::Cancel),
        () = until(stops.deadline) => Err(Stop::Deadline),
        answer = call => Ok(answer),
    }
}

/// `call`'s answer, its error or the stop that came first as the query's error, for a call that starts nothing to cancel.
async fn answered<T>(
    stops: &Stops,
    call: impl Future<Output = Result<T, ApiError>>,
) -> Result<T, QueryError> {
    match stopping(stops, call).await {
        Ok(answer) => answer.map_err(|error| failed(error, stops.deadline)),
        Err(stop) => Err(stop.error()),
    }
}

/// A failed call's error: past the deadline, the deadline's (as when BigQuery ends the job at its `jobTimeoutMs`).
fn failed(error: ApiError, deadline: Option<Instant>) -> QueryError {
    match deadline {
        Some(deadline) if remaining(deadline) == 0 => QueryError::DeadlineExceeded,
        _ => api_error(error),
    }
}

/// Milliseconds left until `deadline`, 0 once it has passed.
fn remaining(deadline: Instant) -> u64 {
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
