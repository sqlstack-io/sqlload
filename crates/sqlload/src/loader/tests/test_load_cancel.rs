use crate::loader::tests::helpers::{cancelled_load, cancelled_replace};
use crate::loader::tests::test_types::{CancelledLoadTestCase, CancelledReplaceTestCase};

#[test]
fn given_tables_loading_one_at_a_time_when_the_load_is_cancelled_at_its_first_commit_then_the_running_table_stops_and_the_next_never_starts()
 {
    let test_cases = [CancelledLoadTestCase {
        description: "the delete_insert keeps its first day's commit and stops before the next; the replace never starts",
        bulk_rows: 5,
        expected_outcomes: &[
            "raw.a__events: failed: the load was cancelled",
            "raw.b__bulk: failed: not started: the load was cancelled",
        ],
        expected_heard: &[2],
        expected_rows: ["2:0:6", "3:1:3"],
    }];
    for test_case in test_cases {
        assert_eq!(
            cancelled_load(&test_case),
            Ok((
                test_case
                    .expected_outcomes
                    .iter()
                    .map(|outcome| (*outcome).to_owned())
                    .collect(),
                test_case.expected_heard.to_vec(),
                test_case.expected_rows.map(str::to_owned).to_vec(),
            )),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_replace_that_has_started_when_its_load_is_cancelled_then_it_never_swaps_in_and_its_table_keeps_its_rows()
 {
    let test_cases = [CancelledReplaceTestCase {
        description: "the replace reads its source but stops before its first write, and the table keeps its three earlier rows",
        bulk_rows: 100_000,
        expected_outcome: "raw.b__bulk: failed: the load was cancelled",
        expected_rows: ["1:0:0", "3:1:3"],
    }];
    for test_case in test_cases {
        assert_eq!(
            cancelled_replace(&test_case),
            Ok((
                test_case.expected_outcome.to_owned(),
                test_case.expected_rows.map(str::to_owned).to_vec(),
            )),
            "{}",
            test_case.description
        );
    }
}
