use crate::adapters::session::models::Primitive;
use crate::adapters::session::tests::helpers::{session_calls_cases, session_with_calls};
use crate::adapters::session::tests::test_types::CallNameTestCase;

/// Every warehouse's session given only its required calls loads, refused every optional route `SESSION_CALLS` lists for it (reading files in place; on Snowflake, BigQuery and Databricks, a `session` source through it; on Databricks, removing emptied staging folders); without any required call it is refused; with an optional call it takes the route the call enables, and only that one. So `SESSION_CALLS` fails when a call it lists stops mattering or the adapters check one it doesn't list.
#[test]
fn given_a_session_with_some_calls_when_connecting_then_it_loads_and_reads_in_place_as_session_calls_says()
 {
    let test_cases = session_calls_cases();
    for test_case in test_cases {
        let found = session_with_calls(test_case.kind, &test_case.supports);
        assert_eq!(
            found.clone().map_err(|reason| test_case
                .expected_session
                .as_ref()
                .is_err_and(|text| reason.contains(text))),
            test_case.expected_session.clone().map_err(|_| true),
            "{}: {found:?}",
            test_case.description
        );
    }
}

#[test]
fn given_each_session_call_when_naming_it_then_the_name_is_its_session_methods() {
    let test_cases = [
        CallNameTestCase {
            description: "copy_in",
            call: Primitive::CopyIn,
            expected_name: "copy_in",
        },
        CallNameTestCase {
            description: "write_rows",
            call: Primitive::WriteRows,
            expected_name: "write_rows",
        },
        CallNameTestCase {
            description: "execute_bound",
            call: Primitive::ExecuteBound,
            expected_name: "execute_bound",
        },
        CallNameTestCase {
            description: "load_parquet",
            call: Primitive::LoadParquet,
            expected_name: "load_parquet",
        },
        CallNameTestCase {
            description: "named rows are query_named, the method",
            call: Primitive::NamedRows,
            expected_name: "query_named",
        },
        CallNameTestCase {
            description: "volume_files",
            call: Primitive::VolumeFiles,
            expected_name: "volume_files",
        },
        CallNameTestCase {
            description: "stage_files",
            call: Primitive::StageFiles,
            expected_name: "stage_files",
        },
        CallNameTestCase {
            description: "remove_volume_directory",
            call: Primitive::RemoveVolumeDirectory,
            expected_name: "remove_volume_directory",
        },
        CallNameTestCase {
            description: "query_arrow",
            call: Primitive::QueryArrow,
            expected_name: "query_arrow",
        },
        CallNameTestCase {
            description: "the BigQuery API is bigquery_api, not big_query_api",
            call: Primitive::BigQueryApi,
            expected_name: "bigquery_api",
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            (
                serde_json::to_value(test_case.call).ok(),
                serde_json::from_value::<Primitive>(test_case.expected_name.into()).ok(),
            ),
            (
                Some(serde_json::Value::from(test_case.expected_name)),
                Some(test_case.call)
            ),
            "{}",
            test_case.description
        );
    }
}
