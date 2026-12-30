//! Fake Snowflake states for the Snowflake route tests.

use crate::helpers::{integration, no_internal_stage};

pub(crate) fn no_user_stage(fake: &sqlload_testkit::fake_snowflake::models::FakeSnowflake) {
    fake.state.lock().denied_stages.push("@~".to_owned());
}

pub(crate) fn no_stage_or_host(fake: &sqlload_testkit::fake_snowflake::models::FakeSnowflake) {
    no_internal_stage(fake);
    fake.state.lock().streaming_unreachable = true;
}

pub(crate) fn no_stage_or_channel(fake: &sqlload_testkit::fake_snowflake::models::FakeSnowflake) {
    no_internal_stage(fake);
    fake.state.lock().channels_refused = true;
}

/// The integration, and a `_SQLLOAD_STAGE` on the right URL that uses another one.
pub(crate) fn stage_on_other_integration(
    fake: &sqlload_testkit::fake_snowflake::models::FakeSnowflake,
) {
    integration(fake);
    fake.state.lock().stages.insert(
        "_SQLLOAD_STAGE".to_owned(),
        ("s3://fake-bucket/".to_owned(), "OTHER_INT".to_owned()),
    );
}

/// The integration, and a load folder a failed run left long ago.
pub(crate) fn old_leftovers(fake: &sqlload_testkit::fake_snowflake::models::FakeSnowflake) {
    integration(fake);
    let mut state = fake.state.lock();
    state.objects_modified = Some("2020-01-01T00:00:00.000Z".to_owned());
    state.objects.insert(
        "fake-bucket/_sqlload/old-load/00001/part-00001.parquet".to_owned(),
        b"PAR1".to_vec(),
    );
}

/// The managed stage already exists, reading the bucket.
pub(crate) fn stage_exists(fake: &sqlload_testkit::fake_snowflake::models::FakeSnowflake) {
    fake.state.lock().stages.insert(
        "_SQLLOAD_STAGE".to_owned(),
        ("s3://fake-bucket/".to_owned(), "LAKE_INT".to_owned()),
    );
}

/// Only an integration `LAKE_INT` matches through `SHOW`'s wildcard exists.
pub(crate) fn similar_integration(fake: &sqlload_testkit::fake_snowflake::models::FakeSnowflake) {
    fake.state.lock().integrations.insert("LAKEXINT".to_owned());
    fake.state
        .lock()
        .integrations
        .insert("LAKE_INT_OLD".to_owned());
}

/// The driver answers every `PUT` with a server problem.
pub(crate) fn flaky_probes(fake: &sqlload_testkit::fake_snowflake::models::FakeSnowflake) {
    fake.state.lock().driver_failure = Some(("000603".to_owned(), "internal error".to_owned()));
}

/// `ORDERS` already exists, its stage refused to this role (it does not own it), and so is `@~`.
pub(crate) fn not_owned(fake: &sqlload_testkit::fake_snowflake::models::FakeSnowflake) {
    orders_exists(fake);
    fake.state
        .lock()
        .denied_stages
        .extend(["@~".to_owned(), "%\"ORDERS\"".to_owned()]);
}

/// The integration, and `ORDERS` already loaded.
pub(crate) fn integration_and_orders(
    fake: &sqlload_testkit::fake_snowflake::models::FakeSnowflake,
) {
    integration(fake);
    orders_exists(fake);
}

/// The existing stage `LAKE_STAGE` on `s3://fake-bucket/`.
pub(crate) fn lake_stage(fake: &sqlload_testkit::fake_snowflake::models::FakeSnowflake) {
    fake.state.lock().stages.insert(
        "LAKE_STAGE".to_owned(),
        ("s3://fake-bucket/".to_owned(), String::new()),
    );
}

/// One CSV file whose third row holds `1.5` in `code`, which the case pins as `int`.
pub(crate) fn pinned_misfit_csv() -> Result<Vec<(String, bytes::Bytes)>, String> {
    Ok(vec![(
        "day=2026-11-01/part-0.csv".to_owned(),
        bytes::Bytes::from_static(b"id,code\n1,10\n2,20\n3,1.5\n"),
    )])
}

/// [`lake_stage`], the `COPY` stopping at the third row as live Snowflake does when it reads a metadata column: the file and line named, a placeholder in place of the value.
pub(crate) fn copy_stops_unexplained(
    fake: &sqlload_testkit::fake_snowflake::models::FakeSnowflake,
) {
    lake_stage(fake);
    fake.state.lock().failing_with.push((
        "COPY INTO".to_owned(),
        ("100038".to_owned(), "Numeric value '$METADATA$kFileRowNumber' is not recognized\n  File 'src/day=2026-11-01/part-0.csv', line 4, character 1\n  Row 3, column $METADATA$kFileRowNumber\n  If you would like to continue loading when an error is encountered, use other values such as 'SKIP_FILE' or 'CONTINUE' for the ON_ERROR option.".to_owned()),
    ));
}

/// [`copy_stops_unexplained`], the second read of that row failing with SQLLoad's own message, as it does live.
pub(crate) fn copy_stops_explained(fake: &sqlload_testkit::fake_snowflake::models::FakeSnowflake) {
    copy_stops_unexplained(fake);
    fake.state.lock().failing_with.push((
        "METADATA$FILE_ROW_NUMBER = 3".to_owned(),
        ("100038".to_owned(), "Numeric value 'sqlload: code: 1.5 does not convert to int, the type pinned for code in columns' is not recognized".to_owned()),
    ));
}

/// One CSV file as [`pinned_misfit_csv`], with a JSON column `attrs` the case pins as `json`.
pub(crate) fn pinned_misfit_json_csv() -> Result<Vec<(String, bytes::Bytes)>, String> {
    Ok(vec![(
        "day=2026-11-01/part-0.csv".to_owned(),
        bytes::Bytes::from_static(b"id,code,attrs\n1,10,{}\n2,20,{}\n3,1.5,{}\n"),
    )])
}

/// The `COPY` of uploaded files stopping at the third row, naming the file by its `@~` name as live Snowflake does, and the second read of that row failing with SQLLoad's own message.
pub(crate) fn uploaded_copy_stops_explained(
    fake: &sqlload_testkit::fake_snowflake::models::FakeSnowflake,
) {
    let mut state = fake.state.lock();
    state.failing_with.push((
        "METADATA$FILE_ROW_NUMBER = 3".to_owned(),
        ("100038".to_owned(), "Numeric value 'sqlload: code: 1.5 does not convert to int, the type pinned for code in columns' is not recognized".to_owned()),
    ));
    state.failing_with.push((
        "COPY INTO".to_owned(),
        ("100038".to_owned(), "Numeric value '$METADATA$kFileRowNumber' is not recognized\n  File '{FILENAME}', line 4, character 1\n  Row 3, column $METADATA$kFileRowNumber".to_owned()),
    ));
}

/// [`lake_stage`], the build table's checks finding 4 rows, none with a NULL `id` and no repeated `id`.
pub(crate) fn checks_pass(fake: &sqlload_testkit::fake_snowflake::models::FakeSnowflake) {
    lake_stage(fake);
    fake.state.lock().answers.extend([
        ("repeated_keys".to_owned(), vec!["0".to_owned()]),
        ("COUNT(*) - COUNT(".to_owned(), vec!["4,0".to_owned()]),
    ]);
}

/// [`checks_pass`], with `ORDERS` already holding 10 rows.
pub(crate) fn rows_dropped(fake: &sqlload_testkit::fake_snowflake::models::FakeSnowflake) {
    checks_pass(fake);
    orders_exists(fake);
    fake.state.lock().answers.push((
        "FROM \"DB\".\"RAW\".\"ORDERS\"".to_owned(),
        vec!["10".to_owned()],
    ));
}

/// Checks that pass on a build table of 10 rows replacing `ORDERS`'s 10, whose swap then fails in Snowflake.
pub(crate) fn swap_fails(fake: &sqlload_testkit::fake_snowflake::models::FakeSnowflake) {
    lake_stage(fake);
    orders_exists(fake);
    let mut state = fake.state.lock();
    state.answers.extend([
        ("repeated_keys".to_owned(), vec!["0".to_owned()]),
        ("COUNT(*) - COUNT(".to_owned(), vec!["10,0".to_owned()]),
        (
            "FROM \"DB\".\"RAW\".\"ORDERS\"".to_owned(),
            vec!["10".to_owned()],
        ),
    ]);
    state.failing_statements.push("SWAP WITH".to_owned());
}

/// `ORDERS` already exists, with the columns a load of the route files gives it.
fn orders_exists(fake: &sqlload_testkit::fake_snowflake::models::FakeSnowflake) {
    let mut state = fake.state.lock();
    state.tables.entry("ORDERS".to_owned()).or_default().columns = [
        "ID",
        "SCORE",
        "DAY",
        "_SQLLOAD_SOURCE_FILE",
        "_SQLLOAD_SOURCE_VERSION",
        "_SQLLOAD_SOURCE_ROW",
        "_SQLLOAD_LOAD_ID",
        "_SQLLOAD_LOADED_AT",
    ]
    .iter()
    .zip([
        "NUMBER",
        "FLOAT",
        "DATE",
        "TEXT",
        "TEXT",
        "NUMBER",
        "TEXT",
        "TIMESTAMP_TZ",
    ])
    .map(|(column, data_type)| ((*column).to_owned(), data_type.to_owned()))
    .collect();
}

/// [`checks_pass`], but `id` 7 is in two rows.
pub(crate) fn repeated_id(fake: &sqlload_testkit::fake_snowflake::models::FakeSnowflake) {
    lake_stage(fake);
    fake.state.lock().answers.extend([
        ("repeated_keys".to_owned(), vec!["1".to_owned()]),
        ("AS example".to_owned(), vec!["7".to_owned()]),
        ("COUNT(*) - COUNT(".to_owned(), vec!["4,0".to_owned()]),
    ]);
}

/// One Parquet file holding floats inside lists, as a model writes scores and samples: doubles, a list of lists, empty and NULL lists, a NULL element, NaN, both infinities, the largest double and the smallest subnormal one, and a plain double column beside them.
pub(crate) fn float_lists_parquet() -> Result<Vec<(String, bytes::Bytes)>, String> {
    use arrow_array::builder::{Float64Builder, ListBuilder};
    use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch};
    let mut scores = ListBuilder::new(Float64Builder::new());
    let rows: [Option<Vec<Option<f64>>>; 4] = [
        Some(vec![Some(0.25), Some(1.0)]),
        Some(vec![]),
        None,
        Some(vec![
            None,
            Some(f64::NAN),
            Some(f64::INFINITY),
            Some(f64::NEG_INFINITY),
            Some(f64::MAX),
            Some(5e-324),
        ]),
    ];
    for row in rows {
        scores.append_option(row);
    }
    let mut matrix = ListBuilder::new(ListBuilder::new(Float64Builder::new()));
    for row in [
        Some(vec![Some(vec![Some(0.1), Some(0.9)])]),
        Some(vec![Some(vec![Some(1.0)])]),
        Some(vec![]),
        None,
    ] {
        matrix.append_option(row);
    }
    let batch = RecordBatch::try_from_iter([
        (
            "id",
            std::sync::Arc::new(Int64Array::from(vec![1, 2, 3, 4])) as ArrayRef,
        ),
        ("scores", std::sync::Arc::new(scores.finish()) as ArrayRef),
        ("matrix", std::sync::Arc::new(matrix.finish()) as ArrayRef),
        (
            "ratio",
            std::sync::Arc::new(Float64Array::from(vec![
                Some(1.0),
                Some(f64::NAN),
                Some(f64::INFINITY),
                None,
            ])) as ArrayRef,
        ),
    ])
    .map_err(|error| error.to_string())?;
    let mut body: Vec<u8> = Vec::new();
    let mut writer = parquet::arrow::ArrowWriter::try_new(&mut body, batch.schema(), None)
        .map_err(|error| error.to_string())?;
    writer.write(&batch).map_err(|error| error.to_string())?;
    writer.close().map_err(|error| error.to_string())?;
    Ok(vec![(
        "day=2026-11-01/part-0.parquet".to_owned(),
        bytes::Bytes::from(body),
    )])
}

/// One Parquet file with a list of 32-bit floats (0.1, the largest one, NaN and a NULL list) and a 32-bit float column.
pub(crate) fn float32_lists_parquet() -> Result<Vec<(String, bytes::Bytes)>, String> {
    use arrow_array::builder::{Float32Builder, ListBuilder};
    use arrow_array::{ArrayRef, Float32Array, Int64Array, RecordBatch};
    let mut scores = ListBuilder::new(Float32Builder::new());
    for row in [
        Some(vec![Some(0.1_f32), Some(f32::MAX)]),
        Some(vec![None, Some(f32::NAN)]),
        None,
    ] {
        scores.append_option(row);
    }
    let batch = RecordBatch::try_from_iter([
        (
            "id",
            std::sync::Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
        ),
        ("scores", std::sync::Arc::new(scores.finish()) as ArrayRef),
        (
            "ratio",
            std::sync::Arc::new(Float32Array::from(vec![Some(0.1), None, Some(f32::MIN)]))
                as ArrayRef,
        ),
    ])
    .map_err(|error| error.to_string())?;
    let mut body: Vec<u8> = Vec::new();
    let mut writer = parquet::arrow::ArrowWriter::try_new(&mut body, batch.schema(), None)
        .map_err(|error| error.to_string())?;
    writer.write(&batch).map_err(|error| error.to_string())?;
    writer.close().map_err(|error| error.to_string())?;
    Ok(vec![(
        "day=2026-11-01/part-0.parquet".to_owned(),
        bytes::Bytes::from(body),
    )])
}
