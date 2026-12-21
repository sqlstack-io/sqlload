use crate::adapters::duckdb::tests::helpers::cancelled_statement;
use crate::adapters::duckdb::tests::test_types::CancelledStatementTestCase;

#[test]
fn given_a_statement_running_on_a_tables_own_duckdb_connection_when_its_load_is_cancelled_then_duckdb_interrupts_it()
 {
    let test_cases = [
        CancelledStatementTestCase {
            description: "a count over a trillion rows stops soon after the cancel, and the table counts as interrupted",
            rows: 1_000_000_000_000,
            cancel_after: Some(std::time::Duration::from_millis(500)),
            expected_outcome: (Err(true), true),
        },
        CancelledStatementTestCase {
            description: "without a cancel a short count finishes, and the table is not interrupted",
            rows: 10,
            cancel_after: None,
            expected_outcome: (Ok(10), false),
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            cancelled_statement(test_case.rows, test_case.cancel_after),
            Ok((
                test_case.expected_outcome.0,
                test_case.expected_outcome.1,
                true
            )),
            "{}",
            test_case.description
        );
    }
}
