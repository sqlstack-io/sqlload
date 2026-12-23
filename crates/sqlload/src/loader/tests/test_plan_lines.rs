use std::time::Duration;

use crate::adapters::contract::models::WriteMode;
use crate::batch_plan::models::{WindowPlan, WindowStep};
use crate::loader::_helpers::render::batch_line;
use crate::loader::_helpers::table_plan::blocked_table;
use crate::loader::main::render_plan::render_plan;
use crate::loader::models::{CommitRule, ProjectPlan, PythonTable, SkippedTable};
use crate::loader::tests::helpers::{
    in_place_files_route, merge_failing_repeats, merge_newest, python_spec, replace_mode,
    streamed_route, unload_spec, unload_store,
};
use crate::loader::tests::test_types::{
    LoadsHeadingTestCase, ModedTable, MostWindowsTestCase, PlanLinesTestCase, UnloadStoreTestCase,
    WindowLineTestCase,
};
use crate::project::models::{BatchStep, SendMode};

#[test]
fn given_tables_when_printing_the_plan_without_verbose_then_only_their_own_lines_show_grouped_by_source()
 {
    let test_cases = [
        PlanLinesTestCase {
            description: "a table that keeps every default is one line under its source, with no source, route or memory line",
            tables: &[ModedTable {
                name: "orders",
                mode: replace_mode,
            }],
            skipped: &[],
            expected_output: "Loads (1)  into DuckDB dev                                                      sqlload load\n\u{2514}\u{2500}\u{2500} s sources/s.py  into RAW\n    \u{2514}\u{2500}\u{2500} orders   replace\n\n\u{2713} Plan complete  1 to load",
        },
        PlanLinesTestCase {
            description: "names aligned across the section and sorted, keys after the strategy, and only what differs from the defaults as child lines",
            tables: &[
                ModedTable {
                    name: "people",
                    mode: merge_newest,
                },
                ModedTable {
                    name: "issue_changelogs",
                    mode: merge_failing_repeats,
                },
            ],
            skipped: &[],
            expected_output: "Loads (2)  into DuckDB dev                                                      sqlload load\n\u{2514}\u{2500}\u{2500} s sources/s.py  into RAW\n    \u{251c}\u{2500}\u{2500} issue_changelogs   merge on tenant_id, id\n    \u{2502}   \u{2514}\u{2500}\u{2500} repeated keys fail\n    \u{2514}\u{2500}\u{2500} people             merge on id\n        \u{2514}\u{2500}\u{2500} newest by updated_at\n\n\u{2713} Plan complete  2 to load",
        },
        PlanLinesTestCase {
            description: "skipped tables: one line per reason, named without their schema, file counts kept",
            tables: &[],
            skipped: &[
                ("files.receipts", "no new files in drop/receipts/"),
                (
                    "files.estimates",
                    "up to date: 0 new of 3 files in data/drop/estimates/ (csv)",
                ),
                ("files.prices", "no new files in drop/prices/"),
                (
                    "files.kpis",
                    "up to date: 0 new of 1 files in data/drop/kpis/ (xlsx)",
                ),
            ],
            expected_output: "Skipped (4)\n\u{251c}\u{2500}\u{2500} no new files   prices, receipts\n\u{2514}\u{2500}\u{2500} up to date     estimates (3 files), kpis (1 file)\n\n\u{2713} Plan complete  4 skipped",
        },
    ];
    let mut spec = python_spec("{}").expect("spec");
    spec.python = Some(PythonTable {
        module: "sources/s.py".to_owned(),
        declared: Vec::new(),
        lists: Default::default(),
        literal_paths: None,
    });
    for test_case in test_cases {
        let tables = test_case
            .tables
            .iter()
            .map(|moded| {
                let mut spec = spec.clone();
                spec.destination.table = format!("s__{}", moded.name);
                let mut table = blocked_table(&spec, Vec::new());
                table.schema.blocked = None;
                table.route = Some(streamed_route());
                table.mode = (moded.mode)();
                table
            })
            .collect();
        let skipped = test_case
            .skipped
            .iter()
            .map(|(destination, reason)| SkippedTable {
                source_name: "files".to_owned(),
                source_table: (*destination).to_owned(),
                destination: (*destination).to_owned(),
                reason: (*reason).to_owned(),
            })
            .collect();
        let plan = ProjectPlan {
            tables,
            skipped,
            ..ProjectPlan::default()
        };
        assert_eq!(
            render_plan(&plan, false).0.join("\n"),
            test_case.expected_output,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_tables_sent_at_commit_when_printing_the_plan_then_the_heading_says_so_only_when_their_rows_pass_through_sqlload()
 {
    let test_cases = [
        LoadsHeadingTestCase {
            description: "rows streamed through SQLLoad are sent at commit",
            route: streamed_route,
            expected_heading: "Loads (1)  into DuckDB dev \u{b7} rows sent at commit",
        },
        LoadsHeadingTestCase {
            description: "files the destination reads where they are send no rows, so the heading says nothing of sending",
            route: in_place_files_route,
            expected_heading: "Loads (1)  into DuckDB dev",
        },
    ];
    let mut spec = python_spec("{}").expect("spec");
    spec.send = SendMode::AtCommit;
    for test_case in test_cases {
        let mut table = blocked_table(&spec, Vec::new());
        table.schema.blocked = None;
        table.route = Some((test_case.route)());
        let plan = ProjectPlan {
            tables: vec![table],
            ..ProjectPlan::default()
        };
        let lines = render_plan(&plan, false).0;
        let heading = lines
            .first()
            .map(|line| line.trim_end_matches("sqlload load").trim_end());
        assert_eq!(
            heading,
            Some(test_case.expected_heading),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_snowflake_stage_url_when_resolving_its_table_then_the_unload_store_is_a_folder_ending_in_a_slash()
 {
    let test_cases = [
        UnloadStoreTestCase {
            description: "a url without a trailing slash is the folder, so an external location of that folder covers it",
            url: "s3://lake/unload",
            expected_store: "Ok(\"ObjectStore(\\\"s3://lake/unload/\\\")\")",
        },
        UnloadStoreTestCase {
            description: "a url with a trailing slash keeps it",
            url: "s3://lake/unload/",
            expected_store: "Ok(\"ObjectStore(\\\"s3://lake/unload/\\\")\")",
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            format!("{:?}", unload_store(test_case.url)),
            test_case.expected_store,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_table_when_splitting_its_read_into_windows_then_an_unloaded_table_takes_fewer_so_its_merge_row_numbers_fit_64_bits()
 {
    let test_cases = [
        MostWindowsTestCase {
            description: "a table SQLLoad reads takes up to 100,000 windows",
            spec: || python_spec("{}"),
            expected_most: Ok(100_000),
        },
        MostWindowsTestCase {
            description: "an unloaded table's rows number from the window times 2^48, so it takes up to 32,767",
            spec: || unload_spec("s3://lake/unload/"),
            expected_most: Ok(32_767),
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            (test_case.spec)()
                .map(|spec| spec.most_windows())
                .map_err(|_| "no spec"),
            test_case.expected_most,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_table_read_in_windows_when_printing_its_commits_line_then_the_window_reads_as_a_count_of_units()
 {
    let test_cases = [
        WindowLineTestCase {
            description: "days, with a space and a plural",
            batch: BatchStep::Duration(Duration::from_secs(7 * 86_400)),
            count: 11,
            expected_line: "11 windows of 7 days, one commit each",
        },
        WindowLineTestCase {
            description: "one day is singular",
            batch: BatchStep::Duration(Duration::from_secs(86_400)),
            count: 1,
            expected_line: "1 window of 1 day, one commit each",
        },
        WindowLineTestCase {
            description: "hours",
            batch: BatchStep::Duration(Duration::from_secs(6 * 3_600)),
            count: 4,
            expected_line: "4 windows of 6 hours, one commit each",
        },
        WindowLineTestCase {
            description: "an integer batch_size is a number of cursor units",
            batch: BatchStep::Integer(50_000),
            count: 4,
            expected_line: "4 windows of 50000, one commit each",
        },
    ];
    for test_case in test_cases {
        let mut spec = python_spec("{}").expect("spec");
        spec.batch = Some(test_case.batch);
        let mut table = blocked_table(&spec, Vec::new());
        table.mode = WriteMode::Merge {
            unique_key: vec!["id".to_owned()],
            dedupe: None,
            not_null_keys: Vec::new(),
        };
        table.commits = CommitRule::Windows(WindowPlan {
            start: "0".to_owned(),
            end: "1".to_owned(),
            step: WindowStep::Integer(1),
            inclusive: true,
            count: test_case.count,
        });
        assert_eq!(
            batch_line(&table),
            test_case.expected_line,
            "{}",
            test_case.description
        );
    }
}
