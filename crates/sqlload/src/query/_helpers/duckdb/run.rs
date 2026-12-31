//! A query's run on DuckDB: prepared and bound on a blocking thread, its Arrow batches streamed, and the connection interrupted on deadline, cancel or a dropped stream.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Instant;

use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use crate::query::_helpers::duckdb::convert::{
    Conversion, conversions, convert, converted_schema, text_cast,
};
use crate::query::_helpers::duckdb::session::{DuckDbQuery, values};
use crate::query::constants::{
    BASE_TABLE_NODE, BATCHES_AHEAD, DUCKDB_COMPRESSIONS, DUCKDB_FILE_FORMATS,
    DUCKDB_READING_FUNCTIONS, DUCKDB_READING_PREFIXES, DUCKDB_SCAN_SUFFIX, FILE_URL,
    FUNCTION_CLASS, KNOWN_RELATIONS, LOADED_FUNCTIONS, PARSER_ERROR, TABLE_FUNCTION_NODE,
    URL_SCHEME,
};
use crate::query::errors::QueryError;
use crate::query::models::{Param, QueryStream, Stops};

const WAITING: u8 = 0;
const RUNNING: u8 = 1;
const DEADLINE: u8 = 2;
const CANCELLED: u8 = 3;
const FINISHED: u8 = 4;

/// A query's state, which the watcher reads before it interrupts: the connection is interrupted only while this query holds it, never while it still waits for another query to let go of it or once it has finished.
type State = Arc<Mutex<u8>>;

fn read(state: &State) -> u8 {
    *state.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Marks its query finished when dropped, before the query lets go of the connection.
struct Finished(State);

impl Drop for Finished {
    fn drop(&mut self) {
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if matches!(*state, WAITING | RUNNING) {
            *state = FINISHED;
        }
    }
}

/// Marks a query that now holds the connection running, or the reason it was stopped while it waited.
fn start(state: &State) -> Option<QueryError> {
    let mut state = state.lock().unwrap_or_else(PoisonError::into_inner);
    match *state {
        DEADLINE => Some(QueryError::DeadlineExceeded),
        CANCELLED => Some(QueryError::Cancelled),
        _ => {
            *state = RUNNING;
            None
        }
    }
}

/// Runs `sql` on `session`, its stream ending early at `stops`.
pub(crate) async fn run(
    session: Arc<DuckDbQuery>,
    sql: &str,
    params: &[Param],
    stops: Stops,
) -> Result<QueryStream, QueryError> {
    let Stops { deadline, cancel } = stops.clone();
    if deadline.is_some_and(|deadline| deadline <= Instant::now()) {
        return Err(QueryError::DeadlineExceeded);
    }
    if cancel.is_cancelled() {
        return Err(QueryError::Cancelled);
    }
    let stop: State = Arc::new(Mutex::new(WAITING));
    let done = CancellationToken::new();
    let watcher = tokio::spawn(watch(session.clone(), stops, done.clone(), stop.clone()));
    let (schema_sender, schema) = oneshot::channel();
    let (sender, batches) = mpsc::channel(BATCHES_AHEAD);
    let (sql, params) = (sql.to_owned(), params.to_vec());
    let reason = stop.clone();
    tokio::task::spawn_blocking(move || {
        let _done = done.drop_guard();
        let database = session
            .database
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let _finished = Finished(reason.clone());
        if let Some(error) = start(&reason) {
            let _ = schema_sender.send(Err(error));
            return;
        }
        let stopped = |error: &duckdb::Error| match read(&reason) {
            DEADLINE => QueryError::DeadlineExceeded,
            CANCELLED => QueryError::Cancelled,
            _ => session.error(error),
        };
        let connection = database.connection();
        if let Err(error) = reads_only(connection, &sql) {
            let _ = schema_sender.send(Err(error));
            return;
        }
        let values = values(&params);
        let (sql, conversions) = match planned(connection, &sql, &values) {
            Ok(planned) => planned,
            Err(error) => {
                let _ = schema_sender.send(Err(stopped(&error)));
                return;
            }
        };
        let mut statement = match connection.prepare(&sql) {
            Ok(statement) => statement,
            Err(error) => {
                let _ = schema_sender.send(Err(stopped(&error)));
                return;
            }
        };
        let stream = match statement.stream_arrow(duckdb::params_from_iter(values)) {
            Ok(stream) => stream,
            Err(error) => {
                let _ = schema_sender.send(Err(stopped(&error)));
                return;
            }
        };
        let schema = converted_schema(&stream.get_schema(), &conversions);
        if schema_sender.send(Ok(schema.clone())).is_err() {
            return;
        }
        for batch in stream {
            let item = batch
                .map_err(|error| stopped(&error))
                .and_then(|batch| convert(&batch, &schema, &conversions));
            let failed = item.is_err();
            if sender.blocking_send(item).is_err() || failed {
                return;
            }
        }
        match read(&reason) {
            DEADLINE => drop(sender.blocking_send(Err(QueryError::DeadlineExceeded))),
            CANCELLED => drop(sender.blocking_send(Err(QueryError::Cancelled))),
            _ => {}
        }
    });
    let waited = tokio::select! {
        biased;
        waited = schema => waited,
        () = cancel.cancelled() => return Err(QueryError::Cancelled),
        () = until(deadline) => return Err(QueryError::DeadlineExceeded),
    };
    let schema = match waited {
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

/// Ends at `deadline`, or never without one.
async fn until(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
        None => std::future::pending().await,
    }
}

/// Refuses `sql` unless DuckDB's own parser reads it as one `SELECT`. DuckDB's read-only mode refuses writes to the database file but not `COPY … TO`, a writable `ATTACH`, `INSTALL` or `SET`, and duckdb-rs runs every statement before a multi-statement string's last one as it prepares it, so nothing is prepared before this check; `json_serialize_sql` serializes only a single `SELECT` (with `SHOW`, `DESCRIBE`, `SUMMARIZE`, `FROM` and `VALUES` queries, which DuckDB reads as one).
fn reads_only(connection: &duckdb::Connection, sql: &str) -> Result<(), QueryError> {
    let serialized: String = connection
        .query_row("SELECT json_serialize_sql($1)", [sql], |row| row.get(0))
        .map_err(|error| QueryError::Sql {
            message: error.to_string(),
            code: None,
        })?;
    let parsed: serde_json::Value =
        serde_json::from_str(&serialized).map_err(|error| QueryError::Decode(error.to_string()))?;
    let statements = parsed["statements"].as_array().map_or(0, Vec::len);
    match (parsed["error"].as_bool(), statements) {
        (Some(false), 1) => {
            reads_through(&parsed).and_then(|()| loads_nothing(connection, &parsed))
        }
        (Some(false), _) => Err(QueryError::Sql {
            message: "a query runs one statement, and this SQL holds more than one".to_owned(),
            code: None,
        }),
        (Some(true), _) if parsed["error_type"] == PARSER_ERROR => Err(QueryError::Sql {
            message: parsed["error_message"]
                .as_str()
                .unwrap_or_default()
                .to_owned(),
            code: None,
        }),
        _ => Err(QueryError::ReadOnly(format!(
            "a DuckDB query only reads, and DuckDB does not read this as one SELECT: {}",
            parsed["error_message"].as_str().unwrap_or_default()
        ))),
    }
}

/// Refuses a parsed `SELECT` calling a table function outside those that only read: some, such as `enable_logging` and `enable_profiling`, write files or change the instance a load shares even on a read-only database.
fn reads_through(parsed: &serde_json::Value) -> Result<(), QueryError> {
    match table_functions(parsed)
        .into_iter()
        .find(|name| !reads(name))
    {
        None => Ok(()),
        Some(name) => Err(QueryError::ReadOnly(format!(
            "a DuckDB query only reads, and table function {name} may write or change settings"
        ))),
    }
}

/// Every object in `node`, itself first, at any depth.
fn objects(node: &serde_json::Value) -> Vec<&serde_json::Value> {
    let children: Vec<&serde_json::Value> = match node {
        serde_json::Value::Object(fields) => fields.values().collect(),
        serde_json::Value::Array(items) => items.iter().collect(),
        _ => Vec::new(),
    };
    let own = node.is_object().then_some(node);
    own.into_iter()
        .chain(children.into_iter().flat_map(objects))
        .collect()
}

/// Every table function `node` calls, at any depth.
fn table_functions(node: &serde_json::Value) -> Vec<&str> {
    objects(node)
        .into_iter()
        .filter(|object| object["type"] == TABLE_FUNCTION_NODE)
        .filter_map(|object| object["function"]["function_name"].as_str())
        .collect()
}

/// Refuses a parsed `SELECT` that would make DuckDB install or load an extension, which writes to its extension folder and changes the instance a load shares: a function DuckDB has not loaded, a URL a table function reads, or a file whose format an extension reads.
fn loads_nothing(
    connection: &duckdb::Connection,
    parsed: &serde_json::Value,
) -> Result<(), QueryError> {
    let known = |sql: &str| -> Result<std::collections::BTreeSet<String>, QueryError> {
        let mut statement = connection.prepare(sql).map_err(|error| QueryError::Sql {
            message: error.to_string(),
            code: None,
        })?;
        let names = statement
            .query_map([], |row| row.get::<_, String>(0))
            .and_then(|rows| rows.collect::<Result<_, _>>())
            .map_err(|error| QueryError::Sql {
                message: error.to_string(),
                code: None,
            })?;
        Ok(names)
    };
    let functions = known(LOADED_FUNCTIONS)?;
    let relations = known(KNOWN_RELATIONS)?;
    let found = objects(parsed);
    let unloaded = found
        .iter()
        .filter(|object| object["class"] == FUNCTION_CLASS)
        .filter_map(|object| object["function_name"].as_str())
        .find(|name| !functions.contains(&name.to_ascii_lowercase()));
    if let Some(name) = unloaded {
        return Err(QueryError::ReadOnly(format!(
            "a DuckDB query uses only what DuckDB has loaded, and {name} would load an extension"
        )));
    }
    let remote = found
        .iter()
        .filter(|object| object["type"] == TABLE_FUNCTION_NODE)
        .flat_map(|object| objects(object))
        .filter_map(|object| object["literal"]["text"].as_str())
        .find(|text| text.contains(URL_SCHEME) && !text.starts_with(FILE_URL));
    if let Some(url) = remote {
        return Err(QueryError::ReadOnly(format!(
            "a DuckDB query reads local files only, as {url} would load an extension"
        )));
    }
    let file = found
        .iter()
        .filter(|object| object["type"] == BASE_TABLE_NODE)
        .filter_map(|object| object["table_name"].as_str())
        .filter(|name| name.contains(['.', '/']) && !relations.contains(&name.to_ascii_lowercase()))
        .find(|name| !built_in_format(name));
    match file {
        None => Ok(()),
        Some(name) => Err(QueryError::ReadOnly(format!(
            "a DuckDB query reads CSV, JSON and Parquet files itself, and {name} would load an extension"
        ))),
    }
}

/// Whether file `name` is one DuckDB reads without an extension, compressed or not.
fn built_in_format(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    let name = DUCKDB_COMPRESSIONS
        .iter()
        .find_map(|suffix| name.strip_suffix(suffix))
        .unwrap_or(&name);
    DUCKDB_FILE_FORMATS
        .iter()
        .any(|suffix| name.ends_with(suffix))
}

/// Whether table function `name` only reads: a file, catalog or settings reader, or a generator.
fn reads(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    DUCKDB_READING_FUNCTIONS.contains(&name.as_str())
        || DUCKDB_READING_PREFIXES
            .iter()
            .any(|prefix| name.starts_with(prefix))
        || name.ends_with(DUCKDB_SCAN_SUFFIX)
}

/// The SQL to stream for `sql` and each column's conversion: `sql` itself, or, where a column must be read as text, `sql` inside a query that casts it, its column names taken from an empty run of `sql`.
fn planned(
    connection: &duckdb::Connection,
    sql: &str,
    values: &[duckdb::types::Value],
) -> duckdb::Result<(String, Vec<Conversion>)> {
    let conversions = conversions(&connection.prepare(sql)?);
    if !conversions.iter().any(Conversion::casts) {
        return Ok((sql.to_owned(), conversions));
    }
    let mut empty = connection.prepare(&format!("SELECT * FROM (\n{sql}\n) LIMIT 0"))?;
    let names: Vec<String> = empty
        .query_arrow(duckdb::params_from_iter(values))?
        .get_schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    Ok((text_cast(sql, &names, &conversions), conversions))
}

/// Interrupts the session's connection at `stops`, recording which in `stop`; nothing once the query is `done` or has finished with the connection.
async fn watch(session: Arc<DuckDbQuery>, stops: Stops, done: CancellationToken, stop: State) {
    let Stops { deadline, cancel } = stops;
    let sleep = async {
        match deadline {
            Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
            None => std::future::pending().await,
        }
    };
    let reason = tokio::select! {
        biased;
        () = done.cancelled() => return,
        () = cancel.cancelled() => CANCELLED,
        () = sleep => DEADLINE,
    };
    let mut state = stop.lock().unwrap_or_else(PoisonError::into_inner);
    match *state {
        WAITING => *state = reason,
        RUNNING => {
            *state = reason;
            session.interrupt.interrupt();
        }
        _ => {}
    }
}
