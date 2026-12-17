use crate::project::main::config_schema::config_schema;
use crate::project::tests::helpers::connection_key_drift;
use crate::project::tests::test_types::{ConfigSchemaTestCase, ConnectionKeyDriftTestCase};

/// The committed schema, which callers read for the SQLLoad version they pin.
const SCHEMA_FILE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/src/project/config.schema.json"
);

#[test]
fn given_the_connection_and_target_types_when_exporting_their_schema_then_the_committed_file_is_current()
 {
    let generated = format!("{:#}\n", config_schema());
    let committed = std::fs::read_to_string(SCHEMA_FILE).unwrap_or_default();
    (committed != generated).then(|| {
        std::fs::write(SCHEMA_FILE, &generated)
            .expect("config.schema.json is out of date and could not be rewritten")
    });
    let test_cases = [ConfigSchemaTestCase {
        description: "config.schema.json was out of date and is now rewritten; commit it",
        text: "",
        expected_present: true,
    }];
    for test_case in test_cases {
        assert_eq!(
            committed == generated,
            test_case.expected_present,
            "{}{}",
            test_case.description,
            test_case.text
        );
    }
}

#[test]
fn given_the_exported_schema_when_reading_its_routes_then_every_load_method_is_listed_and_no_session_kind()
 {
    let schema = config_schema().to_string();
    let test_cases = [
        ConfigSchemaTestCase {
            description: "Snowflake's external stage",
            text: "\"external_stage\"",
            expected_present: true,
        },
        ConfigSchemaTestCase {
            description: "Snowflake's user stage",
            text: "\"internal_user_stage\"",
            expected_present: true,
        },
        ConfigSchemaTestCase {
            description: "Snowflake's table stage",
            text: "\"internal_table_stage\"",
            expected_present: true,
        },
        ConfigSchemaTestCase {
            description: "Snowflake's named stage",
            text: "\"internal_named_stage\"",
            expected_present: true,
        },
        ConfigSchemaTestCase {
            description: "Snowpipe Streaming",
            text: "\"streaming\"",
            expected_present: true,
        },
        ConfigSchemaTestCase {
            description: "batched INSERT",
            text: "\"insert\"",
            expected_present: true,
        },
        ConfigSchemaTestCase {
            description: "MotherDuck's local route",
            text: "\"local\"",
            expected_present: true,
        },
        ConfigSchemaTestCase {
            description: "a caller's session is not a project option",
            text: "\"session\"",
            expected_present: false,
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            schema.contains(test_case.text),
            test_case.expected_present,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_the_shared_key_registry_when_comparing_it_with_each_connection_type_then_both_name_the_same_keys()
 {
    let test_cases = [
        ConnectionKeyDriftTestCase {
            description: "Snowflake",
            kind: "snowflake",
            expected_unlisted: &[],
        },
        ConnectionKeyDriftTestCase {
            description: "Databricks",
            kind: "databricks",
            expected_unlisted: &[],
        },
        ConnectionKeyDriftTestCase {
            description: "BigQuery",
            kind: "bigquery",
            expected_unlisted: &[],
        },
        ConnectionKeyDriftTestCase {
            description: "ClickHouse, whose username is an alias of user",
            kind: "clickhouse",
            expected_unlisted: &["username"],
        },
        ConnectionKeyDriftTestCase {
            description: "Postgres",
            kind: "postgres",
            expected_unlisted: &[],
        },
        ConnectionKeyDriftTestCase {
            description: "DuckDB",
            kind: "duckdb",
            expected_unlisted: &[],
        },
        ConnectionKeyDriftTestCase {
            description: "MotherDuck",
            kind: "motherduck",
            expected_unlisted: &[],
        },
        ConnectionKeyDriftTestCase {
            description: "ODBC",
            kind: "odbc",
            expected_unlisted: &[],
        },
    ];
    for test_case in &test_cases {
        let (untagged, unlisted) = connection_key_drift(test_case.kind);
        assert_eq!(
            untagged,
            Vec::<String>::new(),
            "{}: keys the registry doesn't tag",
            test_case.description
        );
        assert_eq!(
            unlisted, test_case.expected_unlisted,
            "{}: keys the connection type doesn't take",
            test_case.description
        );
    }
}
