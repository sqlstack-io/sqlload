//! A load's committed-rows callback hears only its own load's commits, as totals that never go down.

use sqlload::loader::models::PlanOptions;

use crate::committed_helpers::{committed_project, load_counting, load_hearing_tables};
use crate::helpers::{duckdb_execute, run_async};
use crate::test_types::{CommittedReloadTestCase, CommittedRowsTestCase, TableDoneTestCase};

const SOURCE: &str = "
CREATE SCHEMA sales;
CREATE TABLE sales.events (id BIGINT NOT NULL, happened_on DATE NOT NULL);
INSERT INTO sales.events VALUES
    (1, '2026-01-01'), (2, '2026-01-01'), (3, '2026-01-02'), (4, '2026-01-03'), (5, '2026-01-03');
";

const SHOP_TABLES: &str = "
CREATE SCHEMA sales;
CREATE TABLE sales.audits (id BIGINT NOT NULL, reason VARCHAR);
INSERT INTO sales.audits VALUES (1, 'late'), (2, NULL), (3, 'broken');
CREATE TABLE sales.events (id BIGINT NOT NULL, happened_on DATE NOT NULL);
INSERT INTO sales.events VALUES (1, '2026-01-01'), (2, '2026-01-01'), (3, '2026-01-02'), (4, '2026-01-03'), (5, '2026-01-03');
CREATE TABLE sales.orders (id BIGINT NOT NULL, note VARCHAR);
INSERT INTO sales.orders VALUES (1, 'a'), (2, 'b');
";

const AUDITS_CHECKED: &str = "write_strategy = \"replace\"\n\n[sources.shop.tables.\"sales.audits\"]\ndescription = \"Audits.\"\nchecks = { not_null = [\"reason\"] }\n";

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
        let options = test_case.end_cursors.map(|end_cursor| PlanOptions {
            end_cursor: end_cursor.map(str::to_owned),
            ..PlanOptions::default()
        });
        run_async(|| async {
            let (first, second) = tokio::join!(
                load_counting(&projects[0], &options[0]),
                load_counting(&projects[1], &options[1])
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

#[test]
fn given_a_files_merge_when_it_loads_then_reloads_then_each_commit_is_heard_then_the_rebuild_once_at_its_swap()
-> Result<(), String> {
    let test_cases = [CommittedReloadTestCase {
        description: "a first load merges the first 1,000 files in one commit and the last in another; --reload merges both into a build table and swaps it in once",
        expected_totals: [&[1_000, 1_001], &[1_001]],
    }];
    for test_case in test_cases {
        let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
        let drop = folder.path().join("drop");
        std::fs::create_dir(&drop).map_err(|error| error.to_string())?;
        for id in 0..1_001 {
            std::fs::write(
                drop.join(format!("f{id:05}.csv")),
                format!("id,v\n{id},a\n"),
            )
            .map_err(|error| error.to_string())?;
        }
        let text = format!(
            "[connections.files]\nkind = \"filesystem\"\nroot = \"{root}\"\n\n[connections.warehouse]\nkind = \"duckdb\"\ndatabase = \"{target}\"\n\n[targets.local]\nconnection = \"warehouse\"\nloader_schema = \"raw\"\n\n[sources.orders]\nkind = \"files\"\ndescription = \"Orders, one file per drop.\"\nconnection = \"files\"\npath = \"drop/\"\nformat = \"csv\"\nwrite_strategy = \"merge\"\nunique_key = [\"id\"]\n",
            root = folder.path().display(),
            target = folder.path().join("out.duckdb").display(),
        );
        run_async(|| async {
            let mut heard_by_load = Vec::new();
            for reload in [false, true] {
                let options = PlanOptions {
                    reload,
                    ..PlanOptions::default()
                };
                heard_by_load.push(load_counting(&text, &options).await?);
            }
            assert_eq!(
                heard_by_load,
                test_case
                    .expected_totals
                    .map(|totals| (totals.to_vec(), 1_001)),
                "{}: each total heard, and the rows each load reports",
                test_case.description
            );
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn given_a_load_of_several_tables_when_each_finishes_then_its_caller_hears_that_tables_outcome_once_before_the_next_table_commits()
-> Result<(), String> {
    let test_cases = [
        TableDoneTestCase {
            description: "a table failing its not_null check and two that load: each is heard once, as it finishes, before the next table commits",
            source: SHOP_TABLES,
            settings: AUDITS_CHECKED,
            fail_fast: false,
            expected_log: &[
                "done raw.shop__audits: failed: checks.not_null failed: 1 row has no reason",
                "commit 5",
                "done raw.shop__events: rows 5",
                "commit 7",
                "done raw.shop__orders: rows 2",
            ],
        },
        TableDoneTestCase {
            description: "--fail-fast after the first table fails: the tables it never starts are each heard once, as not started",
            source: SHOP_TABLES,
            settings: AUDITS_CHECKED,
            fail_fast: true,
            expected_log: &[
                "done raw.shop__audits: failed: checks.not_null failed",
                "done raw.shop__events: failed: not started: --fail-fast",
                "done raw.shop__orders: failed: not started: --fail-fast",
            ],
        },
    ];
    for test_case in test_cases {
        let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
        let source = folder.path().join("shop.duckdb");
        let target = folder.path().join("out.duckdb");
        duckdb_execute(&source, test_case.source)?;
        let text = committed_project(&source, &target, "")
            .replace("include = [\"sales.events\"]", "include = [\"sales.*\"]")
            .replace(
                "[sources.shop.tables.\"sales.events\"]\ndescription = \"Events, one row each.\"\n",
                test_case.settings,
            );
        run_async(|| async {
            let (log, heard, returned) = load_hearing_tables(&text, test_case.fail_fast).await?;
            assert_eq!(
                heard, returned,
                "{}: each table heard once, with the outcome the load returns",
                test_case.description
            );
            assert!(
                log.len() == test_case.expected_log.len()
                    && (log.iter().zip(test_case.expected_log))
                        .all(|(event, expected)| event.contains(expected)),
                "{}: {log:#?}",
                test_case.description
            );
            Ok(())
        })?;
    }
    Ok(())
}
