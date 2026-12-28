use std::sync::{Arc, Mutex};

use crate::adapters::duckdb::models::{DuckDbConnection, DuckDbDestination};
use crate::column_types::models::ColumnType;
use crate::loader::models::TableLayout;
use crate::schema_plan::models::{ColumnOrigin, DesiredColumn};

/// The connection of a destination on SQLLoad's own DuckDB.
pub(crate) fn local(
    destination: &DuckDbDestination,
) -> Result<Arc<Mutex<duckdb::Connection>>, String> {
    let DuckDbConnection::Local(connection) = &destination.connection else {
        return Err("the destination is MotherDuck's".to_owned());
    };
    Ok(connection.clone())
}

/// A column read from the source, as a load writes it.
pub(crate) fn column(name: &str, column_type: ColumnType) -> DesiredColumn {
    DesiredColumn {
        name: name.to_owned(),
        column_type,
        origin: ColumnOrigin::Source,
    }
}

/// One row unloaded as a warehouse writes it (the times and timestamps as whole microseconds in `DECIMAL(18,0)`, a decimal as itself), loaded by DuckDB reading the file itself, with ICU loaded and the session in `time_zone` when one is given (otherwise without ICU, as a fresh connection is), and read back as text: the timestamp, the timestamp with time zone's microseconds since the epoch, the time, the decimal, the load id, and a column the files lack.
pub(crate) fn unloaded_row_loaded(
    micros: [i64; 3],
    time_zone: Option<&str>,
) -> Result<Vec<String>, String> {
    use crate::adapters::contract::models::TableName;
    use crate::adapters::duckdb::_helpers::pull_sql::{UnloadedColumns, unloaded_insert};
    use crate::postgres_source::models::{ReadColumn, WireType};

    let failed = |error: duckdb::Error| error.to_string();
    let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
    let file = folder.path().join("data_0_0_0.snappy.parquet");
    let file = file.display().to_string();
    let [ntz, tz, time] = micros;
    let connection = duckdb::Connection::open_in_memory().map_err(failed)?;
    connection
        .execute_batch(&format!(
            "{}
             COPY (SELECT CAST({ntz} AS DECIMAL(18,0)) AS \"SQLLOAD_COLUMN_1\", CAST({tz} AS DECIMAL(18,0)) AS \"SQLLOAD_COLUMN_2\", CAST({time} AS DECIMAL(18,0)) AS \"SQLLOAD_COLUMN_3\", CAST(12.50 AS DECIMAL(10,2)) AS \"SQLLOAD_COLUMN_4\") TO '{file}' (FORMAT parquet);
             CREATE TABLE loaded (\"NTZ\" TIMESTAMP, \"TZ\" TIMESTAMPTZ, \"T\" TIME, \"AMOUNT\" DECIMAL(10,2), \"_sqlload_load_id\" VARCHAR, \"missing\" VARCHAR);",
            time_zone.map_or_else(String::new, |zone| format!("SET TimeZone = '{zone}';"))
        ))
        .map_err(failed)?;
    let typed = [
        ("NTZ", ColumnType::TimestampNtz),
        ("TZ", ColumnType::TimestampTz),
        ("T", ColumnType::Time),
        (
            "AMOUNT",
            ColumnType::Decimal {
                precision: 10,
                scale: 2,
            },
        ),
    ];
    let read: Vec<ReadColumn> = typed
        .iter()
        .map(|(name, output)| ReadColumn {
            name: (*name).to_owned(),
            expression: format!("\"{name}\""),
            wire: WireType::Text,
            output: output.clone(),
        })
        .collect();
    let mut columns: Vec<DesiredColumn> = typed
        .iter()
        .map(|(name, column_type)| column(name, column_type.clone()))
        .collect();
    columns.push(column("_sqlload_load_id", ColumnType::Text));
    columns.push(column("missing", ColumnType::Text));
    let table = TableName {
        database: None,
        schema: "main".to_owned(),
        table: "loaded".to_owned(),
    };
    let insert = unloaded_insert(
        &table,
        UnloadedColumns {
            columns: &columns,
            read: &read,
            constants: &[],
            compat: crate::load_naming::models::Compat::Sqlload,
            batch: 1,
        },
        &[file],
        ("L1", "2026-11-08T00:00:00Z"),
    );
    connection.execute(&insert, []).map_err(failed)?;
    connection
        .query_row(
            "SELECT CAST(\"NTZ\" AS VARCHAR), CAST(epoch_us(\"TZ\") AS VARCHAR), CAST(\"T\" AS VARCHAR), CAST(\"AMOUNT\" AS VARCHAR), \"_sqlload_load_id\", coalesce(\"missing\", 'NULL') FROM loaded",
            [],
            |row| (0..6).map(|index| row.get::<_, String>(index)).collect(),
        )
        .map_err(failed)
}

/// An unload of two rows written as one Parquet file in a local folder (no file at all when not `with_files`), said to hold `reported` rows, loaded by DuckDB reading it itself straight into the table; then any open batch rolled back, as a load's close does. What the load returned (`failed` for an error), and the rows the table holds afterwards.
pub(crate) fn pulled_unloaded(reported: u64, with_files: bool) -> Result<(String, u64), String> {
    use crate::adapters::contract::models::{TableName, UnloadedBatch, WriteTarget};
    use crate::adapters::contract::types::TableWriter;
    use crate::adapters::duckdb::models::DuckDbWriter;
    use crate::postgres_source::models::{ReadColumn, WireType};
    use crate::snowflake_source::models::UnloadedFiles;
    use crate::store_paths::models::{Location, StoreKind};

    let failed = |error: duckdb::Error| error.to_string();
    let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
    let root = folder.path().display().to_string();
    let connection = duckdb::Connection::open_in_memory().map_err(failed)?;
    connection
        .execute_batch(&format!(
            "COPY (SELECT * FROM (VALUES (1), (2)) AS v(\"SQLLOAD_COLUMN_1\")) TO '{root}/data_0.parquet' (FORMAT parquet);
             CREATE TABLE loaded (\"ID\" BIGINT, \"_sqlload_load_id\" VARCHAR);"
        ))
        .map_err(failed)?;
    let mut writer = DuckDbWriter {
        destination: DuckDbDestination {
            connection: DuckDbConnection::Local(Arc::new(Mutex::new(connection))),
            ddl: Arc::new(tokio::sync::Mutex::new(())),
            motherduck: false,
            bridge_duckdb: String::new(),
            memory: None,
            own_limit: None,
            unflushed: Arc::default(),
            secrets: Arc::default(),
            stage: None,
            written: None,
        },
        open_transaction: false,
        staged: Default::default(),
    };
    let files = UnloadedFiles {
        folder: Location {
            store: StoreKind::Filesystem { root },
            prefix: String::new(),
        },
        keys: [vec![], vec!["data_0.parquet".to_owned()]][usize::from(with_files)].clone(),
        rows: reported,
    };
    let read = [ReadColumn {
        name: "ID".to_owned(),
        expression: "\"ID\"".to_owned(),
        wire: WireType::Int8,
        output: ColumnType::Int,
    }];
    let columns = [
        column("ID", ColumnType::Int),
        column("_sqlload_load_id", ColumnType::Text),
    ];
    let table = TableName {
        database: None,
        schema: "main".to_owned(),
        table: "loaded".to_owned(),
    };
    let batch = UnloadedBatch {
        source: crate::adapters::contract::models::UnloadedSource::Files(&files),
        merge_key: &[],
        read: &read,
        write_columns: &columns,
        target: WriteTarget {
            table: &table,
            staging: None,
            columns: &columns,
            write_columns: &columns,
            compat: crate::load_naming::models::Compat::Sqlload,
            load_id: "L1",
            batch: 1,
            direct: true,
            builds: false,
            constants: &[],
        },
        loaded_at: "2026-11-08T00:00:00Z",
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| error.to_string())?;
    let outcome = runtime.block_on(async {
        let outcome = writer
            .pull_unloaded(&batch)
            .await
            .map_or_else(|_| "failed".to_owned(), |loaded| format!("{loaded:?}"));
        writer.rollback_batch().await;
        outcome
    });
    let held: i64 = local(&writer.destination)?
        .lock()
        .map_err(|error| error.to_string())?
        .query_row("SELECT count(*) FROM loaded", [], |row| row.get(0))
        .map_err(failed)?;
    Ok((outcome, held.unsigned_abs()))
}

/// The statement loading an unload's file into `main.loaded`: its `ID` column, a `tenant_id` and an `n` column the files lack, and the load id; `constants` fill such columns.
pub(crate) fn unloaded_insert_sql(constants: &[(&str, ColumnType, &str)]) -> String {
    use crate::adapters::contract::models::TableName;
    use crate::adapters::duckdb::_helpers::pull_sql::{UnloadedColumns, unloaded_insert};
    use crate::postgres_source::models::{ReadColumn, WireType};

    let constants: Vec<(String, ColumnType, String)> = constants
        .iter()
        .map(|(name, column_type, value)| {
            ((*name).to_owned(), column_type.clone(), (*value).to_owned())
        })
        .collect();
    let read = [ReadColumn {
        name: "ID".to_owned(),
        expression: "\"ID\"".to_owned(),
        wire: WireType::Int8,
        output: ColumnType::Int,
    }];
    let columns = [
        column("ID", ColumnType::Int),
        column("tenant_id", ColumnType::Text),
        column("n", ColumnType::Int),
        column("_sqlload_load_id", ColumnType::Text),
    ];
    let table = TableName {
        database: None,
        schema: "main".to_owned(),
        table: "loaded".to_owned(),
    };
    unloaded_insert(
        &table,
        UnloadedColumns {
            columns: &columns,
            read: &read,
            constants: &constants,
            compat: crate::load_naming::models::Compat::Sqlload,
            batch: 1,
        },
        &["/unloaded/data_0.parquet".to_owned()],
        ("L1", "2026-11-08T00:00:00Z"),
    )
}

/// The rows, as `id:name` sorted, of `raw.app__accounts (id, name, score)` holding `existing` after DuckDB runs the merge on `id` that SQLLoad renders, with dedupe on (ranking by `_sqlload_row`, and by `newest_by`, newest first, which also keeps out a row older than the table's), from a staging table holding `staged` with its `_sqlload_row`.
pub(crate) fn merged_rows(
    newest_by: &[&str],
    (existing, staged): (&[&str], &[&str]),
) -> Result<Vec<String>, String> {
    use crate::adapters::contract::models::{
        MergeDedupe, TableName, WriteMode, WriteStatementsRequest,
    };
    use crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter;
    use crate::column_types::models::Warehouse;

    let failed = |error: duckdb::Error| error.to_string();
    let table = TableName {
        database: None,
        schema: "raw".to_owned(),
        table: "app__accounts".to_owned(),
    };
    let staging = TableName {
        table: "app__accounts__sqlload_staging_load1".to_owned(),
        ..table.clone()
    };
    let columns = [
        column("id", ColumnType::Int),
        column("name", ColumnType::Text),
        column("score", ColumnType::Int),
    ];
    let mode = WriteMode::Merge {
        unique_key: vec!["id".to_owned()],
        not_null_keys: Vec::new(),
        dedupe: Some(MergeDedupe {
            ordinal: "_sqlload_row".to_owned(),
            newest_by: newest_by
                .iter()
                .map(|column| (*column).to_owned())
                .collect(),
        }),
    };
    let statements = sql_adapter(Warehouse::DuckDb).render_commit(
        &WriteStatementsRequest {
            table: &table,
            columns: &columns,
            mode: &mode,
            hashed: &[],
            carried: None,
            replaces: None,
            layout: &TableLayout::default(),
            built: None,
            spared_load: None,
        },
        &staging,
        (None, false),
    );
    let inserts: Vec<String> = existing
        .iter()
        .map(|row| format!("INSERT INTO raw.app__accounts VALUES {row};"))
        .chain(staged.iter().map(|row| {
            format!("INSERT INTO raw.app__accounts__sqlload_staging_load1 VALUES {row};")
        }))
        .collect();
    let connection = duckdb::Connection::open_in_memory().map_err(failed)?;
    connection
        .execute_batch(&format!(
            "CREATE SCHEMA raw;
             CREATE TABLE raw.app__accounts (id BIGINT, name VARCHAR, score BIGINT);
             CREATE TABLE raw.app__accounts__sqlload_staging_load1 (id BIGINT, name VARCHAR, score BIGINT, _sqlload_row BIGINT);
             {}
             {};",
            inserts.join("\n"),
            statements.join(";\n")
        ))
        .map_err(failed)?;
    let mut query = connection
        .prepare("SELECT COALESCE(CAST(id AS VARCHAR), 'NULL') || ':' || name FROM raw.app__accounts ORDER BY 1")
        .map_err(failed)?;
    query
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(failed)?
        .collect::<Result<Vec<String>, _>>()
        .map_err(failed)
}

/// A count over `rows` hashed rows run on a table's own connection to SQLLoad's own DuckDB, with the table's load cancelled from another thread `cancel_after` the statement's thread starts it (never when `None`): the count, or whether its error is the interrupt a cancel sends; and whether it ended within 60 seconds.
pub(crate) fn cancelled_statement(
    rows: u64,
    cancel_after: Option<std::time::Duration>,
) -> Result<(Result<i64, bool>, bool), String> {
    use crate::adapters::duckdb::_helpers::blocking::with_connection;
    use crate::adapters::duckdb::errors::DuckDbError;
    use crate::adapters::duckdb::main::_own_connection::own_connection;
    use crate::load_cancel::main::interrupt_error::interrupt_error;
    use crate::load_cancel::main::with_cancel::with_cancel;
    use crate::load_cancel::models::LoadCancel;

    let connection = duckdb::Connection::open_in_memory().map_err(|error| error.to_string())?;
    let destination = DuckDbDestination {
        connection: DuckDbConnection::Local(Arc::new(Mutex::new(connection))),
        ddl: Arc::new(tokio::sync::Mutex::new(())),
        motherduck: false,
        bridge_duckdb: String::new(),
        memory: None,
        own_limit: None,
        unflushed: Arc::default(),
        secrets: Arc::default(),
        stage: None,
        written: None,
    };
    let cancel = LoadCancel::default();
    let canceller = cancel.clone();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|error| error.to_string())?;
    runtime.block_on(with_cancel(Some(cancel), async move {
        let own = own_connection(&destination).map_err(|error| error.to_string())?;
        let started = std::time::Instant::now();
        let sql = format!("SELECT count(*) FROM range({rows}) WHERE hash(range) % 7 >= 0");
        let ran = with_connection(&own, move |connection| {
            let _canceller = cancel_after.map(|after| {
                std::thread::spawn(move || {
                    std::thread::sleep(after);
                    canceller.cancel();
                })
            });
            connection
                .query_row(&sql, [], |row| row.get::<_, i64>(0))
                .map_err(DuckDbError::from)
        })
        .await;
        Ok((
            ran.map_err(|error| interrupt_error(&error.to_string())),
            started.elapsed() < std::time::Duration::from_secs(60),
        ))
    }))
}

/// Recovery before a load of `loaded` tables (`raw.t0` …) in an in-memory DuckDB holding `relations` tables in `raw`, where load `L1` of `raw.t0` stopped between its pieces: the lines recovery returned, the rows `raw.t0` keeps (one of `L0`, one of `L1`, before), and how long recovery took.
pub(crate) fn recovered_among(
    relations: usize,
    loaded: usize,
) -> Result<(Vec<String>, i64, std::time::Duration), String> {
    use crate::adapters::contract::models::TableName;
    use crate::adapters::dispatch::main::session::recover_unfinished::recover_unfinished;
    use crate::adapters::dispatch::models::Destination;
    use crate::adapters::duckdb::main::_open_duckdb::open_duckdb;
    use crate::column_types::models::Warehouse;
    use crate::run_log::main::unfinished_marker::unfinished_marker;

    let failed = |error: duckdb::Error| error.to_string();
    let destination = open_duckdb(":memory:", None).map_err(|error| error.to_string())?;
    let names: Vec<TableName> = (0..relations)
        .map(|index| TableName {
            database: None,
            schema: "raw".to_owned(),
            table: format!("t{index}"),
        })
        .collect();
    let marker = unfinished_marker(
        &names[0],
        ("_sqlload_load_id", "L1", "2026-01-01 00:00:00+00"),
        Warehouse::DuckDb,
    );
    let tables: String = (1..relations)
        .map(|index| format!("CREATE TABLE raw.t{index} (id INTEGER);"))
        .collect();
    let setup = format!(
        "CREATE SCHEMA raw; CREATE TABLE raw.t0 (id INTEGER, _sqlload_load_id VARCHAR); INSERT INTO raw.t0 VALUES (1, 'L0'), (2, 'L1'); {tables} {}; {};",
        marker.create, marker.mark
    );
    let connection = local(&destination)?;
    connection
        .lock()
        .map_err(|_| "poisoned".to_owned())?
        .execute_batch(&setup)
        .map_err(failed)?;
    let destination = Destination::DuckDb(destination);
    let loading: Vec<&TableName> = names.iter().take(loaded).collect();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|error| error.to_string())?;
    let started = std::time::Instant::now();
    let removed = runtime
        .block_on(recover_unfinished(&destination, &loading))
        .map_err(|error| error.to_string())?;
    let took = started.elapsed();
    let kept = connection
        .lock()
        .map_err(|_| "poisoned".to_owned())?
        .query_row("SELECT count(*) FROM raw.t0", [], |row| {
            row.get::<_, i64>(0)
        })
        .map_err(failed)?;
    Ok((removed, kept, took))
}

/// The `name|rows` lines DuckDB's file-rows query returns over a table holding one file of each of four days (as a date, an int and a text cursor: `2026-11-01`/`1`/`a` to `2026-11-04`/`4`/`d`, the 3rd's file with two rows), within `range` (the cursor column, its type and bounds) when given.
pub(crate) fn file_rows_in_range(
    range: Option<crate::adapters::contract::models::CursorRange<'_>>,
) -> Result<Vec<String>, String> {
    use crate::adapters::contract::models::TableName;
    use crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter;
    use crate::column_types::models::Warehouse;

    let failed = |error: duckdb::Error| error.to_string();
    let table = TableName {
        database: None,
        schema: "raw".to_owned(),
        table: "events".to_owned(),
    };
    let sql = sql_adapter(Warehouse::DuckDb).render_file_rows_query(
        (&table, &TableLayout::default()),
        "_sqlload_source_file",
        range,
    );
    let connection = duckdb::Connection::open_in_memory().map_err(failed)?;
    connection
        .execute_batch(
            "CREATE SCHEMA raw;
             CREATE TABLE raw.events (_sqlload_source_file VARCHAR, day DATE, seq BIGINT, code VARCHAR);
             INSERT INTO raw.events VALUES
               ('d1.csv', DATE '2026-11-01', 1, 'a'),
               ('d2.csv', DATE '2026-11-02', 2, 'b'),
               ('d3.csv', DATE '2026-11-03', 3, 'c'),
               ('d3.csv', DATE '2026-11-03', 3, 'c'),
               ('d4.csv', DATE '2026-11-04', 4, 'd');",
        )
        .map_err(failed)?;
    let mut query = connection.prepare(&sql).map_err(failed)?;
    let mut lines = query
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(failed)?
        .collect::<Result<Vec<String>, _>>()
        .map_err(failed)?;
    lines.sort();
    Ok(lines)
}
