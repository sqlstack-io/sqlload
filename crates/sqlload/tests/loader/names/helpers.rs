//! Fixtures for loads into tables another tool created, whose names win over `naming`.

use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use sqlload_testkit::fake_snowflake::models::FakeSnowflake;

use crate::helpers::integration;

/// `columns` as one day's single Parquet file.
fn one_day_file(columns: Vec<(&str, ArrayRef)>) -> Result<Vec<(String, bytes::Bytes)>, String> {
    let batch = RecordBatch::try_from_iter(columns).map_err(|error| error.to_string())?;
    let mut buffer: Vec<u8> = Vec::new();
    let mut writer = parquet::arrow::ArrowWriter::try_new(&mut buffer, batch.schema(), None)
        .map_err(|error| error.to_string())?;
    writer.write(&batch).map_err(|error| error.to_string())?;
    writer.close().map_err(|error| error.to_string())?;
    Ok(vec![(
        "day=2026-11-01/part-00000.parquet".to_owned(),
        bytes::Bytes::from(buffer),
    )])
}

/// One day's Parquet file whose columns are named as another tool's loader yielded them: `x_dropout_rate:mean`, `to_`, `rating_prior_P`, `LOADED_AT`, and one new column, `New Col`.
pub(crate) fn mixed_case_names() -> Result<Vec<(String, bytes::Bytes)>, String> {
    one_day_file(vec![
        (
            "x_dropout_rate:mean",
            std::sync::Arc::new(Float64Array::from(vec![0.25])),
        ),
        (
            "to_",
            std::sync::Arc::new(StringArray::from(vec!["warehouse"])),
        ),
        (
            "rating_prior_P",
            std::sync::Arc::new(Float64Array::from(vec![0.5])),
        ),
        (
            "LOADED_AT",
            std::sync::Arc::new(StringArray::from(vec!["2026-11-01T00:00:00"])),
        ),
        ("New Col", std::sync::Arc::new(Int64Array::from(vec![7]))),
    ])
}

/// One day's Parquet file with columns `Id` and `ID`, which differ only in case.
pub(crate) fn case_twin_names() -> Result<Vec<(String, bytes::Bytes)>, String> {
    one_day_file(vec![
        ("Id", std::sync::Arc::new(Int64Array::from(vec![1]))),
        ("ID", std::sync::Arc::new(Int64Array::from(vec![2]))),
    ])
}

/// One day's Parquet file with one column `iD`, spelled as no column of [`twin_id_table`] is.
pub(crate) fn mixed_id_name() -> Result<Vec<(String, bytes::Bytes)>, String> {
    one_day_file(vec![("iD", std::sync::Arc::new(Int64Array::from(vec![1])))])
}

/// `table` in the fake with `columns`, as another tool created it.
fn fake_table(fake: &FakeSnowflake, table: &str, columns: &[(&str, &str)]) {
    fake.state
        .lock()
        .tables
        .entry(table.to_owned())
        .or_default()
        .columns = columns
        .iter()
        .map(|(name, data_type)| ((*name).to_owned(), (*data_type).to_owned()))
        .collect();
}

/// The integration, and `STAGE2F_TOTALS` as another tool created it and a load of these files filled since: every name upper-cased, `X_DROPOUT_RATE:MEAN` quoted.
pub(crate) fn upper_case_table(fake: &FakeSnowflake) {
    integration(fake);
    fake_table(
        fake,
        "STAGE2F_TOTALS",
        &[
            ("X_DROPOUT_RATE:MEAN", "FLOAT"),
            ("TO_", "TEXT"),
            ("RATING_PRIOR_P", "FLOAT"),
            ("LOADED_AT", "TEXT"),
            ("DAY", "DATE"),
            ("_SQLLOAD_SOURCE_FILE", "TEXT"),
            ("_SQLLOAD_SOURCE_VERSION", "TEXT"),
            ("_SQLLOAD_SOURCE_ROW", "NUMBER"),
            ("_SQLLOAD_LOAD_ID", "TEXT"),
            ("_SQLLOAD_LOADED_AT", "TIMESTAMP_TZ"),
        ],
    );
}

/// `ORDERS` with one column `ID`, as another tool created it and a load filled since.
pub(crate) fn id_table(fake: &FakeSnowflake) {
    fake_table(
        fake,
        "ORDERS",
        &[
            ("ID", "NUMBER"),
            ("DAY", "DATE"),
            ("_SQLLOAD_SOURCE_FILE", "TEXT"),
            ("_SQLLOAD_SOURCE_VERSION", "TEXT"),
            ("_SQLLOAD_SOURCE_ROW", "NUMBER"),
            ("_SQLLOAD_LOAD_ID", "TEXT"),
            ("_SQLLOAD_LOADED_AT", "TIMESTAMP_TZ"),
        ],
    );
}

/// `ORDERS` with columns `Id` and `ID`, which differ only in case, as another tool created it.
pub(crate) fn twin_id_table(fake: &FakeSnowflake) {
    fake_table(
        fake,
        "ORDERS",
        &[
            ("Id", "NUMBER"),
            ("ID", "NUMBER"),
            ("DAY", "DATE"),
            ("_SQLLOAD_SOURCE_FILE", "TEXT"),
            ("_SQLLOAD_SOURCE_VERSION", "TEXT"),
            ("_SQLLOAD_SOURCE_ROW", "NUMBER"),
            ("_SQLLOAD_LOAD_ID", "TEXT"),
            ("_SQLLOAD_LOADED_AT", "TIMESTAMP_TZ"),
        ],
    );
}

/// The integration, and `Stage2_F_Totals` beside `stage2_F_Totals`, two tables differing only in case that another tool created, neither stored as the unquoted `stage2_f_totals` is.
pub(crate) fn twin_tables(fake: &FakeSnowflake) {
    integration(fake);
    for table in ["Stage2_F_Totals", "stage2_F_Totals"] {
        fake_table(fake, table, &[("TO_", "TEXT"), ("DAY", "DATE")]);
    }
}
