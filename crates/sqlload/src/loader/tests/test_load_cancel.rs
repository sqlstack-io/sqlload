use crate::loader::tests::helpers::cancelled_load;
use crate::loader::tests::test_types::CancelledLoadTestCase;

#[test]
fn given_a_load_cancelled_at_its_first_commit_then_no_table_writes_again_and_a_replace_leaves_its_table_as_it_was()
 {
    let test_cases = [
        CancelledLoadTestCase {
            description: "one table at a time: the delete_insert keeps its first day's commit and stops before the next; the replace never starts",
            concurrency: 1,
            bulk_rows: 5,
            expected_outcomes: &[
                "raw.a__events: failed: the load was cancelled",
                "raw.b__bulk: failed: not started: the load was cancelled",
            ],
            expected_heard: &[2],
            expected_rows: ["2:0:6", "3:1:3"],
        },
        CancelledLoadTestCase {
            description: "both at once: the replace, still reading its million rows, stops before its next write and never swaps in",
            concurrency: 2,
            bulk_rows: 1_000_000,
            expected_outcomes: &[
                "raw.a__events: failed: the load was cancelled",
                "raw.b__bulk: failed: the load was cancelled",
            ],
            expected_heard: &[2],
            expected_rows: ["2:0:6", "3:1:3"],
        },
    ];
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
