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
