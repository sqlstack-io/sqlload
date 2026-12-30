use crate::helpers::{
    nan_after_a_slice, nan_in_a_list, nonfinite_scores_and_tags, run_async, run_file_set,
};
use crate::test_types::FileSetTestCase;

#[test]
fn given_nan_in_a_parquet_list_when_loading_it_as_json_into_duckdb_then_it_fails_unless_on_nonfinite_loads_it_as_null()
-> Result<(), String> {
    let test_cases = [
        FileSetTestCase {
            description: "a NaN inside a list fails the load, naming the column, its row and the fixes, and loads no rows rather than loading it as null",
            settings: "write_strategy = \"replace\"\n",
            file_set: nan_in_a_list,
            expected_error: "column scores: row 1 of a batch holds NaN inside a nested value, which json can't hold; pin scores as array(float) when it is a list of numbers, or set on_nonfinite = \"null\" to load NaN and infinities as NULL",
            check_query: "SELECT CAST(count(*) AS VARCHAR) FROM raw.scores",
            expected_result: "0",
        },
        FileSetTestCase {
            description: "the refusal names the NaN's row in its batch, past the slices nested values are written in",
            settings: "write_strategy = \"replace\"\n",
            file_set: nan_after_a_slice,
            expected_error: "column scores: row 1050 of a batch holds NaN inside a nested value",
            check_query: "SELECT CAST(count(*) AS VARCHAR) FROM raw.scores",
            expected_result: "0",
        },
        FileSetTestCase {
            description: "on_nonfinite = \"null\" loads the NaN as null and keeps the list's other value",
            settings: "write_strategy = \"replace\"\n[sources.scores.tables.scores]\non_nonfinite = \"null\"\n",
            file_set: nan_in_a_list,
            expected_error: "",
            check_query: "SELECT CAST(scores AS VARCHAR) FROM raw.scores",
            expected_result: "[1.5,null]",
        },
        FileSetTestCase {
            description: "a list pinned as array(float) keeps the NaN",
            settings: "write_strategy = \"replace\"\n[sources.scores.tables.scores]\ncolumns = { scores = \"array(float)\" }\n",
            file_set: nan_in_a_list,
            expected_error: "",
            check_query: "SELECT CAST(scores AS VARCHAR) FROM raw.scores",
            expected_result: "[1.5, nan]",
        },
    ];
    run_async(|| async move {
        for test_case in &test_cases {
            let directory = tempfile::tempdir().map_err(|error| error.to_string())?;
            assert_eq!(
                run_file_set(directory.path(), test_case).await?.as_deref(),
                Some(test_case.expected_result),
                "{}",
                test_case.description
            );
        }
        Ok(())
    })
}

#[test]
fn given_nan_and_infinities_in_a_parquet_list_when_unnesting_into_duckdb_then_the_child_floats_keep_them_unless_on_nonfinite_loads_them_as_null()
-> Result<(), String> {
    const CHILD_VALUES: &str = "SELECT string_agg(coalesce(CAST(value AS VARCHAR), 'NULL'), ',' ORDER BY _sqlload_list_idx) FROM raw.scores__scores";
    let test_cases = [
        FileSetTestCase {
            description: "an unnested list of doubles loads NaN and infinities as themselves in the child table's float column",
            settings: "write_strategy = \"replace\"\n[sources.scores.tables.scores]\nunnest = [\"scores\"]\n",
            file_set: nonfinite_scores_and_tags,
            expected_error: "",
            check_query: CHILD_VALUES,
            expected_result: "1.5,nan,inf,-inf",
        },
        FileSetTestCase {
            description: "on_nonfinite = \"null\" loads them as NULL in the child table",
            settings: "write_strategy = \"replace\"\n[sources.scores.tables.scores]\nunnest = [\"scores\"]\non_nonfinite = \"null\"\n",
            file_set: nonfinite_scores_and_tags,
            expected_error: "",
            check_query: CHILD_VALUES,
            expected_result: "1.5,NULL,NULL,NULL",
        },
        FileSetTestCase {
            description: "unnesting another list while the parent keeps the NaN's list as json fails, naming the column, and loads no rows",
            settings: "write_strategy = \"replace\"\n[sources.scores.tables.scores]\nunnest = [\"tags\"]\n",
            file_set: nonfinite_scores_and_tags,
            expected_error: "column scores: row 1 of a batch holds NaN inside a nested value, which json can't hold",
            check_query: "SELECT CAST(count(*) AS VARCHAR) FROM raw.scores",
            expected_result: "0",
        },
    ];
    run_async(|| async move {
        for test_case in &test_cases {
            let directory = tempfile::tempdir().map_err(|error| error.to_string())?;
            assert_eq!(
                run_file_set(directory.path(), test_case).await?.as_deref(),
                Some(test_case.expected_result),
                "{}",
                test_case.description
            );
        }
        Ok(())
    })
}
