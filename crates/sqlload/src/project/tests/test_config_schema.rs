use crate::project::main::config_schema::config_schema;

/// The committed schema, which callers read for the SQLLoad version they pin.
const SCHEMA_FILE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/config.schema.json");

#[test]
fn given_the_connection_and_target_types_when_exporting_their_schema_then_the_committed_file_is_current() {
    let generated = format!("{:#}\n", config_schema());
    if std::env::var_os("SQLLOAD_WRITE_SCHEMA").is_some() {
        std::fs::write(SCHEMA_FILE, &generated).unwrap();
    }
    let committed = std::fs::read_to_string(SCHEMA_FILE).unwrap_or_default();
    assert!(
        committed == generated,
        "config.schema.json is out of date; rerun this test with SQLLOAD_WRITE_SCHEMA=1"
    );
}

#[test]
fn given_the_exported_schema_when_reading_its_routes_then_every_load_method_is_listed_and_no_session_kind() {
    let schema = config_schema().to_string();
    for route in [
        "\"external_stage\"",
        "\"internal_user_stage\"",
        "\"internal_table_stage\"",
        "\"internal_named_stage\"",
        "\"streaming\"",
        "\"insert\"",
        "\"local\"",
    ] {
        assert!(schema.contains(route), "{route} missing from the schema");
    }
    assert!(!schema.contains("\"session\""), "a caller's session is not a project option");
}
