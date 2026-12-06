//! A load's committed-rows callback hears only its own load's commits, as totals that never go down.

use crate::committed_helpers::{committed_project, load_counting};
use crate::helpers::{duckdb_execute, run_async};
use crate::test_types::CommittedRowsTestCase;

const SOURCE: &str = "
CREATE SCHEMA sales;
CREATE TABLE sales.events (id BIGINT NOT NULL, happened_on DATE NOT NULL);
INSERT INTO sales.events VALUES
    (1, '2026-01-01'), (2, '2026-01-01'), (3, '2026-01-02'), (4, '2026-01-03'), (5, '2026-01-03');
";

#[test]
fn given_two_loads_at_once_when_their_tables_commit_then_each_callback_hears_only_its_own_rising_totals()
-> Result<(), String> {
    let test_cases = [CommittedRowsTestCase {
        description: "a delete_insert read in windows of a day hears each commit; a replace hears its swap once",
        settings: [
            "write_strategy = \"delete_insert\"\ncursor_column = \"happened_on\"\ncursor_start = \"2026-01-01\"\nbatch_size = \"1d\"",
            "write_strategy = \"replace\"",
        ],
        end_cursors: [Some("2026-01-04"), None],
        expected_totals: [&[2, 3, 5], &[5]],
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
            let (first, second) = tokio::join!(
                load_counting(&projects[0], test_case.end_cursors[0]),
                load_counting(&projects[1], test_case.end_cursors[1])
            );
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
