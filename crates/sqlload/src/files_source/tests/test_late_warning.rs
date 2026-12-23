use crate::files_source::tests::helpers::{block_on, late_warning_of};
use crate::files_source::tests::test_types::LateWarningTestCase;

#[test]
fn given_new_files_below_a_load_range_when_warning_then_files_holding_rows_are_named_with_how_to_load_them()
-> Result<(), String> {
    let test_cases = [
        LateWarningTestCase {
            description: "a late file holding rows is named, with the --start-cursor that loads it",
            late: &[("day=2026-11-03/a.parquet", 2)],
            expected_warning: Some(
                "new files below this load's range, which starts at 2026-11-05, were not loaded (1): events/day=2026-11-03/a.parquet. The table holds no rows of them, so they arrived late or their rows were deleted; to load them, run with --start-cursor 2026-11-03",
            ),
        },
        LateWarningTestCase {
            description: "a late file whose footer says it holds no rows gives no warning, as the table could never hold a row of it",
            late: &[("day=2026-11-03/a.parquet", 0)],
            expected_warning: None,
        },
        LateWarningTestCase {
            description: "beside an empty one, only the files holding rows are named, and the earliest of them starts the fix",
            late: &[
                ("day=2026-11-01/a.parquet", 0),
                ("day=2026-11-04/a.parquet", 1),
                ("day=2026-11-02/a.parquet", 3),
            ],
            expected_warning: Some(
                "(2): events/day=2026-11-04/a.parquet, events/day=2026-11-02/a.parquet. The table holds no rows of them, so they arrived late or their rows were deleted; to load them, run with --start-cursor 2026-11-02",
            ),
        },
    ];
    for test_case in test_cases {
        let warning = block_on(late_warning_of(test_case.late, "2026-11-05"))?;
        assert_eq!(
            warning.is_some(),
            test_case.expected_warning.is_some(),
            "{}: {warning:?}",
            test_case.description
        );
        assert!(
            warning
                .unwrap_or_default()
                .contains(test_case.expected_warning.unwrap_or_default()),
            "{}",
            test_case.description
        );
    }
    Ok(())
}
