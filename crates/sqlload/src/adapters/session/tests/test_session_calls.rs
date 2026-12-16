use crate::adapters::session::main::session_calls::session_calls;
use crate::adapters::session::main::session_options_schema::session_options_schema;
use crate::adapters::session::tests::helpers::{session_calls_cases, session_with_calls};

#[test]
fn given_a_session_with_some_calls_when_connecting_then_it_loads_and_reads_in_place_as_session_calls_says()
 {
    for test_case in session_calls_cases() {
        let found = session_with_calls(test_case.kind, &test_case.supports);
        match &test_case.expected_refusal {
            None => assert_eq!(
                found.as_ref().ok(),
                Some(&test_case.expected_in_place),
                "{}: {found:?}",
                test_case.description
            ),
            Some(fragment) => assert!(
                found
                    .as_ref()
                    .is_err_and(|reason| reason.contains(fragment.as_str())),
                "{}: {found:?}",
                test_case.description
            ),
        }
    }
}

#[test]
fn given_the_published_session_calls_when_reading_them_then_every_session_kind_is_listed_once() {
    let options = session_options_schema();
    let calls = session_calls();
    let expected_kinds: Vec<&String> = options["properties"]
        .as_object()
        .map(|kinds| kinds.keys().collect())
        .unwrap_or_default();
    let found_kinds: Vec<&String> = calls
        .as_object()
        .map(|kinds| kinds.keys().collect())
        .unwrap_or_default();
    assert_eq!(
        found_kinds, expected_kinds,
        "the same kinds as the session options"
    );
    assert_eq!(
        calls["clickhouse"],
        serde_json::json!({ "required": ["copy_in"], "optional": { "write_rows": "files read in place" } }),
        "calls are named as a caller's methods are"
    );
}
