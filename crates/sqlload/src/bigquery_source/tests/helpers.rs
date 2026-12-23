use std::sync::Arc;

use arrow_array::builder::{Float64Builder, ListBuilder};
use arrow_array::{ArrayRef, Decimal128Array, Int64Array, StringArray, StructArray};
use arrow_schema::{DataType, Field};
use serde_json::json;

use crate::adapters::session::tests::arrow_helpers::arrow_source_load;
use crate::adapters::session::tests::helpers::{loaded, run_sql, session_source_project};
use crate::adapters::session::tests::test_types::ArrowSourceCaller;
use crate::bigquery_source::_helpers::type_map::source_column;
use crate::column_types::models::Warehouse;
use crate::postgres_source::models::SourceTable;

/// A `STRUCT<a INT64, s STRING>` holding `(1, "x")`.
pub(crate) fn record() -> ArrayRef {
    Arc::new(StructArray::from(vec![
        (
            Arc::new(Field::new("a", DataType::Int64, true)),
            Arc::new(Int64Array::from(vec![1])) as ArrayRef,
        ),
        (
            Arc::new(Field::new("s", DataType::Utf8, true)),
            Arc::new(StringArray::from(vec!["x"])) as ArrayRef,
        ),
    ]))
}

/// A `NUMERIC` holding 1.25, as the Read API sends it: `Decimal128(38, 9)`.
pub(crate) fn numeric() -> ArrayRef {
    Arc::new(
        Decimal128Array::from(vec![1_250_000_000_i128])
            .with_precision_and_scale(38, 9)
            .expect("a NUMERIC column"),
    )
}

/// A repeated `FLOAT64` holding `[NaN, 1.5]`.
pub(crate) fn floats() -> ArrayRef {
    let mut list = ListBuilder::new(Float64Builder::new());
    list.values().append_value(f64::NAN);
    list.values().append_value(1.5);
    list.append(true);
    Arc::new(list.finish())
}

/// `marts.orders` with an `INT64` id, a repeated `STRING` and an `INTERVAL`.
pub(crate) fn orders() -> SourceTable {
    SourceTable {
        schema: "marts".to_owned(),
        name: "orders".to_owned(),
        columns: [
            json!({"name": "id", "type": "INT64"}),
            json!({"name": "tags", "type": "STRING", "mode": "REPEATED"}),
            json!({"name": "span", "type": "INTERVAL"}),
        ]
        .iter()
        .map(source_column)
        .collect(),
        primary_key: Vec::new(),
        indexed_columns: Vec::new(),
        estimated_rows: -1,
        estimated_bytes: -1,
        split_pages: None,
        comment: None,
        listed_keys: Vec::new(),
        other_location: None,
    }
}

/// One load of a `session` source including `sh*.orders` through a fake BigQuery session whose options name `location`: why it failed (`None` when it loaded), and the queries it listed datasets with.
pub(crate) fn glob_dataset_load(
    location: Option<&str>,
) -> Result<(Option<String>, Vec<String>), String> {
    let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
    let target = folder.path().join("warehouse.duckdb");
    run_sql(&target, "SELECT 1")?;
    let caller = ArrowSourceCaller {
        options: location
            .map(|location| serde_json::Map::from_iter([("location".to_owned(), json!(location))]))
            .unwrap_or_default(),
        ..ArrowSourceCaller::on(Warehouse::BigQuery)
    };
    let calls = caller.calls.clone();
    let project = session_source_project(
        &target,
        "connection = \"caller\"\ninclude = [\"sh*.orders\"]\nwrite_strategy = \"replace\"\n",
    );
    let failed = arrow_source_load(&project, caller)
        .and_then(|(outcomes, _, _)| loaded(outcomes))
        .err();
    let listed = calls
        .lock()
        .map_err(|_| "poisoned".to_owned())?
        .iter()
        .filter(|call| call.contains("INFORMATION_SCHEMA.SCHEMATA"))
        .cloned()
        .collect();
    Ok((failed, listed))
}
