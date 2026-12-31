//! A query's run on DuckDB: prepared and bound on a blocking thread, its Arrow batches streamed, and the connection interrupted on deadline, cancel or a dropped stream.

use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, PoisonError};
use std::time::Instant;

use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use crate::query::_helpers::duckdb::session::{DuckDbQuery, bind, duckdb_error};
use crate::query::constants::BATCHES_AHEAD;
use crate::query::errors::QueryError;
use crate::query::models::{Param, QueryStream};

const RUNNING: u8 = 0;
const DEADLINE: u8 = 1;
const CANCELLED: u8 = 2;

/// Runs `sql` on `session`, its stream ending at `deadline` or when `cancel` (a token only this query holds) is cancelled.
pub(crate) async fn run(
    session: Arc<DuckDbQuery>,
    sql: &str,
    params: &[Param],
    deadline: Option<Instant>,
    cancel: CancellationToken,
) -> Result<QueryStream, QueryError> {
    if deadline.is_some_and(|deadline| deadline <= Instant::now()) {
        return Err(QueryError::DeadlineExceeded);
    }
    if cancel.is_cancelled() {
        return Err(QueryError::Cancelled);
    }
    let stop = Arc::new(AtomicU8::new(RUNNING));
    let done = CancellationToken::new();
    let watcher = tokio::spawn(watch(
        session.clone(),
        deadline,
        cancel.clone(),
        done.clone(),
        stop.clone(),
    ));
    let (schema_sender, schema) = oneshot::channel();
    let (sender, batches) = mpsc::channel(BATCHES_AHEAD);
    let (sql, params) = (sql.to_owned(), params.to_vec());
    let reason = stop.clone();
    tokio::task::spawn_blocking(move || {
        let _done = done.drop_guard();
        let file = session.file.lock().unwrap_or_else(PoisonError::into_inner);
        let stopped = |error: &duckdb::Error| match reason.load(Ordering::SeqCst) {
            DEADLINE => QueryError::DeadlineExceeded,
            CANCELLED => QueryError::Cancelled,
            _ => duckdb_error(error),
        };
        let prepared = file.connection.prepare(&sql).and_then(|mut statement| {
            bind(&mut statement, &params)?;
            Ok(statement)
        });
        let mut statement = match prepared {
            Ok(statement) => statement,
            Err(error) => {
                let _ = schema_sender.send(Err(stopped(&error)));
                return;
            }
        };
        let stream = match statement.stream_arrow([] as [&dyn duckdb::ToSql; 0]) {
            Ok(stream) => stream,
            Err(error) => {
                let _ = schema_sender.send(Err(stopped(&error)));
                return;
            }
        };
        if schema_sender.send(Ok(stream.get_schema())).is_err() {
            return;
        }
        for batch in stream {
            let item = batch.map_err(|error| stopped(&error));
            let failed = item.is_err();
            if sender.blocking_send(item).is_err() || failed {
                return;
            }
        }
        match reason.load(Ordering::SeqCst) {
            DEADLINE => drop(sender.blocking_send(Err(QueryError::DeadlineExceeded))),
            CANCELLED => drop(sender.blocking_send(Err(QueryError::Cancelled))),
            _ => {}
        }
    });
    let schema = match schema.await {
        Ok(Ok(schema)) => schema,
        Ok(Err(error)) => {
            watcher.abort();
            return Err(error);
        }
        Err(_) => {
            watcher.abort();
            return Err(QueryError::Cancelled);
        }
    };
    Ok(QueryStream {
        schema,
        batches,
        _cancel_on_drop: cancel.drop_guard(),
    })
}

/// Interrupts the session's connection at `deadline` or on `cancel`, recording which in `stop`; nothing once the query is `done`.
async fn watch(
    session: Arc<DuckDbQuery>,
    deadline: Option<Instant>,
    cancel: CancellationToken,
    done: CancellationToken,
    stop: Arc<AtomicU8>,
) {
    let sleep = async {
        match deadline {
            Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
            None => std::future::pending().await,
        }
    };
    let reason = tokio::select! {
        () = done.cancelled() => return,
        () = cancel.cancelled() => CANCELLED,
        () = sleep => DEADLINE,
    };
    stop.store(reason, Ordering::SeqCst);
    session.interrupt.interrupt();
}
