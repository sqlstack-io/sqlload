use crate::sql_api::tests::helpers::{rows, run_in_driver_outcome};
use crate::sql_api::tests::test_types::RunInDriverTestCase;

#[test]
fn given_a_password_sign_in_when_running_statements_then_they_run_one_by_one_in_the_driver_session_and_return_every_row()
 {
    let test_cases = [RunInDriverTestCase {
        description: "the inline row then the encrypted chunk's; each script statement in its own request with booleans as the SQL API writes them; one login, never the SQL API, never a multi-statement request",
        statement: "SELECT N, S FROM T",
        script: &["SELECT 'x'", "SELECT 'y'"],
        expected_single: (
            &["N", "S"],
            &[
                &[Some("1"), Some("a")],
                &[Some("2"), None],
                &[Some("3"), Some("c")],
            ],
        ),
        expected_script: &[
            (
                &["A", "B"],
                &[&[Some("x"), Some("true")], &[None, Some("false")]],
            ),
            (
                &["A", "B"],
                &[&[Some("y"), Some("true")], &[None, Some("false")]],
            ),
        ],
        expected_paths: &[
            "POST /session/v1/login-request",
            "POST /queries/v1/query-request",
            "GET /chunk/1",
            "POST /queries/v1/query-request",
            "POST /queries/v1/query-request",
        ],
        expected_parameters: r#"{"PYTHON_CONNECTOR_QUERY_RESULT_FORMAT":"JSON","STATEMENT_TIMEOUT_IN_SECONDS":0,"TIMEZONE":"UTC"}"#,
    }];
    for test_case in &test_cases {
        let (single, script, seen) = run_in_driver_outcome(test_case.statement, test_case.script);
        let (columns, expected_rows) = test_case.expected_single;
        assert_eq!(
            single,
            Ok(rows(columns, expected_rows)),
            "{}",
            test_case.description
        );
        let expected_script: Vec<_> = test_case
            .expected_script
            .iter()
            .map(|(columns, expected_rows)| rows(columns, expected_rows))
            .collect();
        assert_eq!(script, Ok(expected_script), "{}", test_case.description);
        let paths: Vec<&str> = seen.iter().map(|(path, _)| path.as_str()).collect();
        assert_eq!(paths, test_case.expected_paths, "{}", test_case.description);
        assert_eq!(
            seen.get(1)
                .map(|(_, parameters)| parameters.to_string())
                .as_deref(),
            Some(test_case.expected_parameters),
            "{}",
            test_case.description
        );
        let multi_statement = seen
            .iter()
            .any(|(_, parameters)| !parameters["MULTI_STATEMENT_COUNT"].is_null());
        assert!(
            !multi_statement,
            "{}: a multi-statement request was sent",
            test_case.description
        );
    }
}
