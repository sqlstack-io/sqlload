//! A load's committed-rows callback hears only its own load's commits, as totals that never go down.

use crate::committed_helpers::{committed_project, load_counting};
use crate::helpers::{duckdb_execute, run_async};
use crate::test_types::CommittedRowsTestCase;

const SOURCE: &str = "
CREATE SCHEMA sales;
CREATE TABLE sales.events (id BIGINT NOT NULL, v VARCHAR);
INSERT INTO sales.events VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e');
";

#[test]
fn given_two_loads_at_once_when_their_tables_commit_then_each_callback_hears_only_its_own_rising_totals()
-> Result<(), String> {
    let test_cases = [CommittedRowsTestCase {
        description: "an append read in windows of two hears each commit; a replace hears its swap once",
        settings: [
            "write_strategy = \"append\"\ncursor_column = \"id\"\ncursor_start = \"1\"\nappend_cursor_inclusive = false\nbatch_size = 2",
            "write_strategy = \"replace\"",
        ],
        expected_totals: [&[2, 4], &[5]],
    }];
    for test_case in test_cases {
        let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
        let projects: Vec<String> = (test_case.settings.iter())
            .enumerate()
            .map(|(index, settings)| {
                let source = folder.path().join(format!("shop_{index}.duckdb"));
                let target = folder.path().join(format!("out_{index}.duckdb"));
                duckdb_execute(&source, SOURCE)
                    .map(|()| committed_project(&source, &target, settings))
            })
            .collect::<Result<_, _>>()?;
        run_async(|| async {
            let (first, second) =
                tokio::join!(load_counting(&projects[0]), load_counting(&projects[1]));
            let heard_by_load = [first?, second?];
            for (index, (heard, rows)) in heard_by_load.into_iter().enumerate() {
                assert!(
                    heard.windows(2).all(|pair| pair[0] <= pair[1]),
                    "{}: totals never go down: {heard:?}",
                    test_case.description
                );
                assert_eq!(
                    (heard.as_slice(), heard.last().copied()),
                    (test_case.expected_totals[index], Some(rows)),
                    "{}: each commit's total, ending at the rows the load reports",
                    test_case.description
                );
            }
            Ok(())
        })?;
    }
    Ok(())
}
