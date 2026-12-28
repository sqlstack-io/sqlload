use sqlload_testkit::postgres::constants::PASSWORD;
use sqlload_testkit::postgres::main::connect::connect;
use sqlload_testkit::postgres::main::start_postgres::start_postgres;

use crate::helpers::run_async;
use crate::merge_helpers::{load_step, run_merge_case};
use crate::test_types::{FilesMergeTestCase, MergeFile, MergeStep};

/// Every row as `id:v`, ordered by id.
const ROWS: &str = "SELECT COALESCE(string_agg(CAST(id AS VARCHAR) || ':' || v, ',' ORDER BY id), '') FROM raw.scores";

/// Every row as `day:id`, ordered by id.
const DAYS: &str = "SELECT COALESCE(string_agg(CAST(day AS VARCHAR) || ':' || CAST(id AS VARCHAR), ',' ORDER BY id), '') FROM raw.scores";

const APPEND: &str = "write_strategy = \"append\"\non_changed_files = \"append\"\n";

const REPLACE: &str = "write_strategy = \"append\"\non_changed_files = \"replace\"\n";

const PARTITIONED: &str = "write_strategy = \"delete_insert\"\ncursor_column = \"day\"\nlookback = \"3d\"\npartition_columns = { day = \"date\" }\n";

const A_FIRST: MergeFile = MergeFile {
    key: "a.csv",
    contents: "id,v\n1,a\n2,a\n",
    modified_secs: 1_000,
};

const A_SECOND: MergeFile = MergeFile {
    key: "a.csv",
    contents: "id,v\n3,b\n4,b\n5,b\n",
    modified_secs: 2_000,
};

const A_THIRD: MergeFile = MergeFile {
    key: "a.csv",
    contents: "id,v\n6,c\n",
    modified_secs: 3_000,
};

/// `a.csv` rewritten with an empty `v`, which the table refuses once `v` is `NOT NULL`, so the commit replacing its rows fails at the insert.
const A_BROKEN: MergeFile = MergeFile {
    key: "a.csv",
    contents: "id,v\n3,b\n4,\n",
    modified_secs: 2_000,
};

const B_FIRST: MergeFile = MergeFile {
    key: "b.csv",
    contents: "id,v\n7,x\n",
    modified_secs: 1_000,
};

const TWO_VERSIONS: &[MergeStep] = &[
    load_step(&[A_FIRST, B_FIRST], "", ""),
    load_step(&[A_SECOND], "", ""),
];

const THREE_VERSIONS: &[MergeStep] = &[
    load_step(&[A_FIRST, B_FIRST], "", ""),
    load_step(&[A_SECOND], "", ""),
    load_step(&[A_THIRD], "", ""),
];

const UNCHANGED_RERUN: &[MergeStep] = &[
    load_step(&[A_FIRST, B_FIRST], "", ""),
    load_step(&[A_SECOND], "", ""),
    load_step(&[], "", ""),
];

const FAILED_REPLACE: &[MergeStep] = &[
    load_step(&[A_FIRST, B_FIRST], "", ""),
    MergeStep {
        before: &["ALTER TABLE raw.scores ALTER COLUMN v SET NOT NULL"],
        files: &[A_BROKEN],
        removed: &[],
        loads: true,
        reload: false,
        expected_error: "constraint",
        expected_plan: "",
    },
];

const DEFAULT_FAILS: &[MergeStep] = &[
    load_step(&[A_FIRST, B_FIRST], "", ""),
    load_step(
        &[A_SECOND],
        "set on_changed_files = \"append\" to load its rows beside the old ones or \"replace\" to replace them, set after_load",
        "",
    ),
];

const NOV_1: MergeFile = MergeFile {
    key: "day=2026-11-01/a.csv",
    contents: "id,v\n1,a\n",
    modified_secs: 1_000,
};

const NOV_2: MergeFile = MergeFile {
    key: "day=2026-11-02/a.csv",
    contents: "id,v\n2,a\n",
    modified_secs: 1_000,
};

const NOV_3: MergeFile = MergeFile {
    key: "day=2026-11-03/a.csv",
    contents: "id,v\n3,a\n",
    modified_secs: 1_000,
};

/// The 3rd's file rewritten, so the second run reads the range again.
const NOV_3_AGAIN: MergeFile = MergeFile {
    key: "day=2026-11-03/a.csv",
    contents: "id,v\n4,b\n",
    modified_secs: 2_000,
};

/// Three days loaded, then the 2nd's folder emptied and the 3rd's file rewritten.
const NOV_2_GONE: &[MergeStep] = &[
    load_step(&[NOV_1, NOV_2, NOV_3], "", ""),
    MergeStep {
        before: &[],
        files: &[NOV_3_AGAIN],
        removed: &["day=2026-11-02/a.csv"],
        loads: true,
        reload: false,
        expected_error: "",
        expected_plan: "1 partition has rows in the table but no files (day=2026-11-02",
    },
];

const NOV_2_GONE_DELETED: &[MergeStep] = &[
    load_step(&[NOV_1, NOV_2, NOV_3], "", ""),
    MergeStep {
        before: &[],
        files: &[NOV_3_AGAIN],
        removed: &["day=2026-11-02/a.csv"],
        loads: true,
        reload: false,
        expected_error: "",
        expected_plan: "deletes the rows of day=2026-11-02 (1 row), which the folder holds no files of",
    },
];

/// A day long before the range, which stays in the folder.
const OCT_20: MergeFile = MergeFile {
    key: "day=2026-10-20/a.csv",
    contents: "id,v\n0,a\n",
    modified_secs: 1_000,
};

/// Every file of the range gone, an older day's left: `delete` refuses instead of emptying the range.
const RANGE_EMPTIED: &[MergeStep] = &[
    load_step(&[OCT_20, NOV_1, NOV_2, NOV_3], "", ""),
    MergeStep {
        before: &[],
        files: &[],
        removed: &[
            "day=2026-11-01/a.csv",
            "day=2026-11-02/a.csv",
            "day=2026-11-03/a.csv",
        ],
        loads: true,
        reload: false,
        expected_error: "but no file of the range is in the folder, which more likely means a wrong path or a failed export; nothing was deleted",
        expected_plan: "",
    },
];

#[test]
fn given_rewritten_files_and_emptied_partitions_when_loading_into_duckdb_and_postgres_then_on_changed_files_and_on_missing_partitions_decide_their_rows()
-> Result<(), String> {
    run_async(|| async move {
        let postgres = start_postgres().await?;
        let client = connect(&postgres).await?;
        let postgres_target = format!(
            "kind = \"postgres\"\nhost = \"127.0.0.1\"\nport = {}\nuser = \"sqlload\"\npassword = \"{PASSWORD}\"\ndbname = \"app\"",
            postgres.port
        );
        let test_cases = [
            FilesMergeTestCase {
                description: "append loads a rewritten file's rows beside its old ones",
                settings: APPEND,
                steps: TWO_VERSIONS,
                check_query: ROWS,
                expected_result: "1:a,2:a,3:b,4:b,5:b,7:x",
            },
            FilesMergeTestCase {
                description: "append keeps the rows of every version of a file rewritten twice",
                settings: APPEND,
                steps: THREE_VERSIONS,
                check_query: ROWS,
                expected_result: "1:a,2:a,3:b,4:b,5:b,6:c,7:x",
            },
            FilesMergeTestCase {
                description: "replace swaps a rewritten file's rows for its new ones and leaves other files' rows",
                settings: REPLACE,
                steps: TWO_VERSIONS,
                check_query: ROWS,
                expected_result: "3:b,4:b,5:b,7:x",
            },
            FilesMergeTestCase {
                description: "replace keeps only the newest of three versions",
                settings: REPLACE,
                steps: THREE_VERSIONS,
                check_query: ROWS,
                expected_result: "6:c,7:x",
            },
            FilesMergeTestCase {
                description: "after a replace, a rerun with nothing changed reads nothing again",
                settings: REPLACE,
                steps: UNCHANGED_RERUN,
                check_query: ROWS,
                expected_result: "3:b,4:b,5:b,7:x",
            },
            FilesMergeTestCase {
                description: "a replace whose new version fails to load keeps the old rows whole",
                settings: REPLACE,
                steps: FAILED_REPLACE,
                check_query: ROWS,
                expected_result: "1:a,2:a,7:x",
            },
            FilesMergeTestCase {
                description: "by default a rewritten file fails the load, naming the settings, and the rows stay",
                settings: "write_strategy = \"append\"\n",
                steps: DEFAULT_FAILS,
                check_query: ROWS,
                expected_result: "1:a,2:a,7:x",
            },
            FilesMergeTestCase {
                description: "a partition only the table still holds warns by default and keeps its rows",
                settings: PARTITIONED,
                steps: NOV_2_GONE,
                check_query: DAYS,
                expected_result: "2026-11-01:1,2026-11-02:2,2026-11-03:4",
            },
            FilesMergeTestCase {
                description: "on_missing_partitions = \"delete\" deletes that partition's rows with the range's load",
                settings: "write_strategy = \"delete_insert\"\ncursor_column = \"day\"\nlookback = \"3d\"\npartition_columns = { day = \"date\" }\non_missing_partitions = \"delete\"\n",
                steps: NOV_2_GONE_DELETED,
                check_query: DAYS,
                expected_result: "2026-11-01:1,2026-11-03:4",
            },
            FilesMergeTestCase {
                description: "on_missing_partitions = \"delete\" refuses a range with no file left and deletes nothing",
                settings: "write_strategy = \"delete_insert\"\ncursor_column = \"day\"\nlookback = \"3d\"\npartition_columns = { day = \"date\" }\non_missing_partitions = \"delete\"\n",
                steps: RANGE_EMPTIED,
                check_query: DAYS,
                expected_result: "2026-10-20:0,2026-11-01:1,2026-11-02:2,2026-11-03:3",
            },
        ];
        for test_case in &test_cases {
            client
                .batch_execute("DROP SCHEMA IF EXISTS raw CASCADE")
                .await
                .map_err(|error| error.to_string())?;
            let results = [
                run_merge_case(
                    ("kind = \"duckdb\"\ndatabase = \":memory:\"", "raw"),
                    test_case,
                )
                .await?,
                run_merge_case((&postgres_target, "raw"), test_case).await?,
            ];
            assert_eq!(
                results,
                [
                    Some(test_case.expected_result.to_owned()),
                    Some(test_case.expected_result.to_owned())
                ],
                "{} (DuckDB, Postgres)",
                test_case.description
            );
        }
        Ok(())
    })
}
