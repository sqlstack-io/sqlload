use std::sync::Arc;
use std::time::Duration;

use arrow_array::{ArrayRef, Decimal128Array, RecordBatch};
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType, Field, Schema};
use futures_util::StreamExt;

use crate::adapters::dispatch::main::session::open_source_session::open_source_session;
use crate::adapters::session::tests::helpers::{
    loaded, on_load_stack, run_sql, runtime, session_project_with, snowflake_source_load,
    snowflake_source_project, unload_call,
};
use crate::adapters::session::tests::test_types::{Calls, SnowflakeSourceCaller};
use crate::column_types::models::{ColumnType, Warehouse};
use crate::postgres_source::models::{PgType, ReadColumn, SourceColumn, SourceTable, WireType};
use crate::snowflake_source::_helpers::convert::{convert_batch, output_schema};
use crate::snowflake_source::main::connect_snowflake_source::connect_snowflake_source;
use crate::snowflake_source::main::session_unload_rows::session_unload_rows;
use crate::snowflake_source::models::UnloadRequest;
use crate::snowflake_source::tests::test_types::SharedSessionTestCase;
use crate::sql_api::models::SqlRows;
use sqlload_auth::auth::models::{AuthConfig, Secret, SnowflakeConfig};

pub(crate) fn column(
    name: &str,
    spelling: Option<&str>,
    type_text: &str,
    column_type: ColumnType,
) -> SourceColumn {
    SourceColumn {
        name: name.to_owned(),
        postgres_type: type_text.to_owned(),
        pg_type: PgType::Other,
        column_type: Ok(column_type),
        nullable: true,
        source_spelling: spelling.map(str::to_owned),
        repeat_of: None,
    }
}

/// `MARTS.EVENTS`: two upper-case columns, which load in lower case, and a quoted mixed-case one.
pub(crate) fn events() -> SourceTable {
    SourceTable {
        schema: "MARTS".to_owned(),
        name: "EVENTS".to_owned(),
        columns: vec![
            column(
                "event_id",
                Some("EVENT_ID"),
                "NUMBER(18,0)",
                ColumnType::Int,
            ),
            column("MixedCase", None, "VARCHAR(10)", ColumnType::Varchar(10)),
            column(
                "seen_at",
                Some("SEEN_AT"),
                "TIMESTAMP_TZ(9)",
                ColumnType::TimestampTz,
            ),
        ],
        primary_key: Vec::new(),
        indexed_columns: Vec::new(),
        estimated_rows: 0,
        estimated_bytes: 0,
        split_pages: None,
        comment: None,
        listed_keys: Vec::new(),
        other_location: None,
    }
}

/// One unloaded column `value` holding `values` as a Parquet decimal of `precision` and `scale`, converted to `output`; each value as text, or the error.
pub(crate) fn convert_values(
    (precision, scale): (u8, i8),
    values: &[Option<i128>],
    output: &ColumnType,
) -> Result<Vec<String>, String> {
    let unloaded = Schema::new(vec![Field::new(
        "SQLLOAD_COLUMN_1",
        DataType::Decimal128(precision, scale),
        true,
    )]);
    let array = Decimal128Array::from(values.to_vec())
        .with_precision_and_scale(precision, scale)
        .map_err(|error| error.to_string())?;
    let batch = RecordBatch::try_new(Arc::new(unloaded), vec![Arc::new(array) as ArrayRef])
        .map_err(|error| error.to_string())?;
    let schema = output_schema(&[ReadColumn {
        name: "value".to_owned(),
        expression: "\"VALUE\"".to_owned(),
        wire: WireType::Text,
        output: output.clone(),
    }])?;
    let converted = convert_batch(&batch, &schema)?;
    (0..converted.num_rows())
        .map(|row| {
            array_value_to_string(converted.column(0), row).map_err(|error| error.to_string())
        })
        .collect()
}

/// Whether an unloaded file whose header is `header`, each column an integer, converts as the unload of two integer columns; the error when it does not.
pub(crate) fn convert_header(header: &[&str]) -> Result<(), String> {
    let fields: Vec<(String, ArrayRef)> = header
        .iter()
        .map(|name| {
            let values: ArrayRef = Arc::new(arrow_array::Int64Array::from(vec![1_i64]));
            ((*name).to_owned(), values)
        })
        .collect();
    let batch = RecordBatch::try_from_iter(fields).map_err(|error| error.to_string())?;
    let read = |name: &str| ReadColumn {
        name: name.to_owned(),
        expression: format!("\"{}\"", name.to_uppercase()),
        wire: WireType::Text,
        output: ColumnType::Int,
    };
    let schema = output_schema(&[read("order_id"), read("quantity")])?;
    convert_batch(&batch, &schema).map(|_| ())
}

/// A SQL API result with `columns` and `rows`.
pub(crate) fn sql_rows(columns: &[&str], rows: &[Vec<Option<&str>>]) -> SqlRows {
    SqlRows {
        columns: columns.iter().map(|column| (*column).to_owned()).collect(),
        rows: rows
            .iter()
            .map(|row| row.iter().map(|value| value.map(str::to_owned)).collect())
            .collect(),
    }
}

/// A Snowflake connection for `user`, signing in with a password when `password`, else a programmatic access token.
fn source_config(user: &str, password: bool) -> SnowflakeConfig {
    let auths = [
        AuthConfig::Pat {
            token: Secret("t".to_owned()),
        },
        AuthConfig::Password {
            password: Secret("pw".to_owned()),
            passcode: None,
            passcode_in_password: false,
            cache_mfa_token: false,
        },
    ];
    SnowflakeConfig {
        account: "acct".to_owned(),
        user: user.to_owned(),
        auth: auths.into_iter().nth(usize::from(password)).expect("auth"),
        role: None,
        warehouse: None,
        database: "RAW".to_owned(),
        schema: "PUBLIC".to_owned(),
        base_url: Some("http://127.0.0.1:1".to_owned()),
        session: Default::default(),
    }
}

/// Whether readers opened for `test_case`'s two connections share one driver session.
pub(crate) fn shares_session(test_case: &SharedSessionTestCase) -> bool {
    let (first_user, first_password) = test_case.first;
    let (second_user, second_password) = test_case.second;
    let first =
        connect_snowflake_source(source_config(first_user, first_password), None).expect("first");
    let second = connect_snowflake_source(source_config(second_user, second_password), None)
        .expect("second");
    Arc::ptr_eq(&first.driver, &second.driver)
}

/// The calls `calls` recorded, as [`unload_call`] writes each `COPY INTO`, `GET` and `REMOVE` (the run's folder `<run>`, the local folder `<folder>`) and every other call as it is.
fn recorded(calls: &Calls) -> Result<Vec<String>, String> {
    let calls = calls.lock().map_err(|_| "poisoned".to_owned())?;
    Ok(calls
        .iter()
        .map(|call| unload_call(call).map_or_else(|| call.clone(), |(call, _)| call))
        .collect())
}

/// The `SHOW`, `DESCRIBE` and `COPY INTO` statements one replace load of `SHOP.ORDERS` sends through a fake Snowflake session whose connection names `database`.
pub(crate) fn session_reads_in(database: Option<&str>) -> Result<Vec<String>, String> {
    let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
    let target = folder.path().join("warehouse.duckdb");
    run_sql(&target, "SELECT 1")?;
    let caller = SnowflakeSourceCaller {
        served: vec![(1, "first", "2026-01-01 00:00:00")],
        database: database.map(str::to_owned),
        ..SnowflakeSourceCaller::default()
    };
    let calls = caller.calls.clone();
    let project = snowflake_source_project(&target, "write_strategy = \"replace\"");
    let (outcomes, _) = snowflake_source_load(&project, caller)?;
    loaded(outcomes)?;
    Ok(recorded(&calls)?
        .into_iter()
        .filter(|call| {
            ["SHOW TABLES ", "SHOW VIEWS ", "DESCRIBE ", "COPY INTO "]
                .iter()
                .any(|start| call.starts_with(start))
        })
        .collect())
}

/// A `session` source read of `SHOP.ORDERS` (no columns) through a fake Snowflake session whose `COPY INTO` takes `copy_stall` and `stage_files` `get_stall`, dropped after `drop_after` if still running: whether it was, and every `COPY INTO` (up to its query), `GET`, `REMOVE` and `returned` marker the session recorded over the whole run, in order. The run waits for a `REMOVE` (ten seconds at most), then half a second more, and ends only once its runtime has shut down and every session call it started has returned, so a late second `REMOVE` would be counted.
pub(crate) fn dropped_session_read(
    (copy_stall, get_stall, drop_after): (Duration, Duration, Duration),
) -> Result<(bool, Vec<String>), String> {
    let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
    let caller = SnowflakeSourceCaller {
        served: vec![(1, "first", "2026-01-01 00:00:00")],
        copy_stall,
        get_stall,
        ..SnowflakeSourceCaller::default()
    };
    let calls = caller.calls.clone();
    let parsed = session_project_with(
        &snowflake_source_project(
            &folder.path().join("warehouse.duckdb"),
            "write_strategy = \"replace\"",
        ),
        (Warehouse::Snowflake, Arc::new(caller)),
        (None, serde_json::Map::new()),
    )?;
    let removed = |calls: &Calls| {
        recorded(calls).is_ok_and(|calls| calls.iter().any(|call| call.starts_with("REMOVE ")))
    };
    let watched = calls.clone();
    let running = on_load_stack(move || {
        runtime()?.block_on(async {
            let session = open_source_session(&parsed, "caller")
                .await
                .map_err(|error| error.to_string())?;
            let table = SourceTable {
                schema: "SHOP".to_owned(),
                ..SourceTable::of_columns("ORDERS".to_owned(), Vec::new())
            };
            let request = UnloadRequest {
                database: None,
                table: &table,
                sql: None,
                columns: &[],
                filter: None,
                batch_rows: 1024,
            };
            let read = session_unload_rows(&session, &request, async |_| Ok(()));
            let running = tokio::time::timeout(drop_after, read).await.is_err();
            let _ = futures_util::stream::iter(0..1000)
                .then(|_| tokio::time::sleep(Duration::from_millis(10)))
                .filter(|()| std::future::ready(removed(&calls)))
                .boxed()
                .next()
                .await;
            tokio::time::sleep(Duration::from_millis(500)).await;
            Ok(running)
        })
    })?;
    let statements = recorded(&watched)?
        .into_iter()
        .filter(|call| {
            ["COPY INTO ", "GET ", "REMOVE ", "returned "]
                .iter()
                .any(|start| call.starts_with(start))
        })
        .map(|call| call.split(" FROM (").next().unwrap_or_default().to_owned())
        .collect();
    Ok((running, statements))
}
