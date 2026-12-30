use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};

use crate::column_types::models::Warehouse;
use crate::file_store::models::StoredFile;
use crate::files_source::_helpers::plan::partitions::data_file;
use crate::files_source::_helpers::plan::shape::shape_batch;
use crate::files_source::main::constant_columns::constant_columns;
use crate::files_source::main::path_template::path_template;
use crate::files_source::models::{PathValues, UnmatchedPaths};
use crate::files_source::tests::test_types::{
    ConstantColumnsTestCase, CursorProblemTestCase, PathColumnsTestCase, PathTemplateErrorTestCase,
    RelativePathTestCase, UnmatchedNullTestCase,
};
use crate::row_batches::models::NonFinite;

#[test]
fn given_a_path_template_when_listing_keys_then_captures_become_typed_values() -> Result<(), String>
{
    let test_cases = [
        PathColumnsTestCase {
            description: "plain folders: text captures and an ISO date, the file name matched by *",
            template: "{region}/{dataset}/{snapshot_date:date}/*",
            unmatched: UnmatchedPaths::Fail,
            key: "west/daily/2026-11-08/part-0.parquet",
            expected_values: Some("region=west,dataset=daily,snapshot_date=2026-11-08,source=lake"),
            expected_problem: "",
        },
        PathColumnsTestCase {
            description: "a compact date between wildcards is found by its digits, not by the first _, and stored as an ISO date",
            template: "*_{run_date:date}_*.json",
            unmatched: UnmatchedPaths::Fail,
            key: "report_a_20261108_v2.json",
            expected_values: Some("run_date=2026-11-08,source=lake"),
            expected_problem: "",
        },
        PathColumnsTestCase {
            description: "an integer capture takes digits only, stored without leading zeros, so the text after it stays literal",
            template: "{name}-{part:int}.parquet",
            unmatched: UnmatchedPaths::Fail,
            key: "scores-2026-007.parquet",
            expected_values: Some("name=scores-2026,part=7,source=lake"),
            expected_problem: "",
        },
        PathColumnsTestCase {
            description: "** matches no folder",
            template: "**/{day:date}.parquet",
            unmatched: UnmatchedPaths::Fail,
            key: "2026-11-08.parquet",
            expected_values: Some("day=2026-11-08,source=lake"),
            expected_problem: "",
        },
        PathColumnsTestCase {
            description: "** matches several folders",
            template: "**/{day:date}.parquet",
            unmatched: UnmatchedPaths::Fail,
            key: "a/b/2026-11-09.parquet",
            expected_values: Some("day=2026-11-09,source=lake"),
            expected_problem: "",
        },
        PathColumnsTestCase {
            description: "a template's dots are literal",
            template: "{day:date}.parquet",
            unmatched: UnmatchedPaths::Fail,
            key: "2026-11-08Xparquet",
            expected_values: Some("source=lake"),
            expected_problem: "2026-11-08Xparquet does not match path_columns",
        },
        PathColumnsTestCase {
            description: "a template matches whole keys: no folder before it",
            template: "{day:date}.parquet",
            unmatched: UnmatchedPaths::Fail,
            key: "x/2026-11-08.parquet",
            expected_values: Some("source=lake"),
            expected_problem: "x/2026-11-08.parquet does not match path_columns",
        },
        PathColumnsTestCase {
            description: "unmatched_paths = skip still loads matching files",
            template: "{region}/*.parquet",
            unmatched: UnmatchedPaths::Skip,
            key: "west/a.parquet",
            expected_values: Some("region=west,source=lake"),
            expected_problem: "",
        },
        PathColumnsTestCase {
            description: "unmatched_paths = null loads a file that doesn't match with only its constants, so captured columns are NULL",
            template: "{region}/{day:date}/*.parquet",
            unmatched: UnmatchedPaths::Null,
            key: "west/a.parquet",
            expected_values: Some("source=lake"),
            expected_problem: "",
        },
        PathColumnsTestCase {
            description: "unmatched_paths = null still captures a file that matches",
            template: "{region}/{day:date}/*.parquet",
            unmatched: UnmatchedPaths::Null,
            key: "west/2026-11-08/a.parquet",
            expected_values: Some("region=west,day=2026-11-08,source=lake"),
            expected_problem: "",
        },
        PathColumnsTestCase {
            description: "unmatched_paths = null doesn't hide a matching value that doesn't convert",
            template: "{day:date:%Y_%m_%d}/*.parquet",
            unmatched: UnmatchedPaths::Null,
            key: "2026_13_08/a.parquet",
            expected_values: Some("source=lake"),
            expected_problem: "2026_13_08/a.parquet: path column day is",
        },
        PathColumnsTestCase {
            description: "unmatched_paths = skip leaves a file with too few folders out without a problem",
            template: "{region}/*.parquet",
            unmatched: UnmatchedPaths::Skip,
            key: "a.parquet",
            expected_values: None,
            expected_problem: "",
        },
        PathColumnsTestCase {
            description: "* stays inside one folder, so a deeper file is skipped",
            template: "{region}/*.parquet",
            unmatched: UnmatchedPaths::Skip,
            key: "west/deep/a.parquet",
            expected_values: None,
            expected_problem: "",
        },
        PathColumnsTestCase {
            description: "a captured value that is not a valid date fails, naming the file, even with skip",
            template: "{day:date}/*",
            unmatched: UnmatchedPaths::Skip,
            key: "2026-13-45/a.parquet",
            expected_values: Some("source=lake"),
            expected_problem: "2026-13-45/a.parquet: path column day is \"2026-13-45\", which does not convert to date",
        },
        PathColumnsTestCase {
            description: "a sign is not part of an integer capture",
            template: "{name}{n:int}.parquet",
            unmatched: UnmatchedPaths::Fail,
            key: "v-12.parquet",
            expected_values: Some("name=v-,n=12,source=lake"),
            expected_problem: "",
        },
        PathColumnsTestCase {
            description: "%XX escapes in a captured value are undone, as for Hive folders",
            template: "{region}/*.parquet",
            unmatched: UnmatchedPaths::Fail,
            key: "eu%7E1/a.parquet",
            expected_values: Some("region=eu~1,source=lake"),
            expected_problem: "",
        },
        PathColumnsTestCase {
            description: "a boolean is stored as true or false, however the path spells it",
            template: "{active:bool}/*.parquet",
            unmatched: UnmatchedPaths::Fail,
            key: "on/a.parquet",
            expected_values: Some("active=true,source=lake"),
            expected_problem: "",
        },
        PathColumnsTestCase {
            description: "a zoned timestamp is stored in UTC, its offset right after the time",
            template: "{at:timestamp_tz}.parquet",
            unmatched: UnmatchedPaths::Fail,
            key: "2026-11-08T05:00:00+02:00.parquet",
            expected_values: Some("at=2026-11-08T03:00:00.000000+00:00,source=lake"),
            expected_problem: "",
        },
        PathColumnsTestCase {
            description: "a timestamp without a zone given an offset is stored as its UTC time, as SQLLoad's reader reads it",
            template: "{at:timestamp_ntz}.parquet",
            unmatched: UnmatchedPaths::Fail,
            key: "2026-11-08T05:00:00+02:00.parquet",
            expected_values: Some("at=2026-11-08 03:00:00.000000,source=lake"),
            expected_problem: "",
        },
        PathColumnsTestCase {
            description: "a date written with underscores reads through its format and is stored as an ISO date",
            template: "{day:date:%Y_%m_%d}/*.json",
            unmatched: UnmatchedPaths::Fail,
            key: "2026_11_08/events.json",
            expected_values: Some("day=2026-11-08,source=lake"),
            expected_problem: "",
        },
        PathColumnsTestCase {
            description: "a formatted date sits between literals, which stay literal",
            template: "export-{day:date:%d.%m.%Y}-v{part:int}.csv",
            unmatched: UnmatchedPaths::Fail,
            key: "export-08.11.2026-v3.csv",
            expected_values: Some("day=2026-11-08,part=3,source=lake"),
            expected_problem: "",
        },
        PathColumnsTestCase {
            description: "a formatted timestamp without a zone is stored as its time",
            template: "{at:timestamp_ntz:%Y%m%d_%H%M%S}.parquet",
            unmatched: UnmatchedPaths::Fail,
            key: "20261108_053000.parquet",
            expected_values: Some("at=2026-11-08 05:30:00.000000,source=lake"),
            expected_problem: "",
        },
        PathColumnsTestCase {
            description: "a percent sign in a format stays literal before digits",
            template: "{day:date:%Y%%%m%%%d}.csv",
            unmatched: UnmatchedPaths::Fail,
            key: "2026%11%08.csv",
            expected_values: Some("day=2026-11-08,source=lake"),
            expected_problem: "",
        },
        PathColumnsTestCase {
            description: "a two-digit year up to 69 reads in this century",
            template: "{day:date:%y%m%d}.csv",
            unmatched: UnmatchedPaths::Fail,
            key: "691108.csv",
            expected_values: Some("day=2069-11-08,source=lake"),
            expected_problem: "",
        },
        PathColumnsTestCase {
            description: "a two-digit year from 70 reads in the last century",
            template: "{day:date:%y%m%d}.csv",
            unmatched: UnmatchedPaths::Fail,
            key: "701108.csv",
            expected_values: Some("day=1970-11-08,source=lake"),
            expected_problem: "",
        },
        PathColumnsTestCase {
            description: "an ISO date doesn't match a format with underscores",
            template: "{day:date:%Y_%m_%d}/*.json",
            unmatched: UnmatchedPaths::Fail,
            key: "2026-11-08/events.json",
            expected_values: Some("source=lake"),
            expected_problem: "2026-11-08/events.json does not match path_columns",
        },
        PathColumnsTestCase {
            description: "digits in the format's shape that aren't a date fail, naming the format",
            template: "{day:date:%Y_%m_%d}/*.json",
            unmatched: UnmatchedPaths::Fail,
            key: "2026_13_08/events.json",
            expected_values: Some("source=lake"),
            expected_problem: "2026_13_08/events.json: path column day is \"2026_13_08\", which does not convert to date: it does not read as \"%Y_%m_%d\"",
        },
    ];
    for test_case in test_cases {
        let values = PathValues {
            template: Some(path_template(test_case.template, &[Warehouse::DuckDb])?),
            unmatched: test_case.unmatched,
            constants: vec![("source".to_owned(), "lake".to_owned())],
            ..PathValues::default()
        };
        let file = StoredFile {
            path: object_store::path::Path::from(test_case.key),
            relative_key: test_case.key.to_owned(),
            size: 1,
            etag: None,
            modified_ms: 0,
            member: None,
        };
        let (data, problem) = data_file(file, &values);
        let found: Option<String> = data.map(|data| {
            data.partitions
                .iter()
                .map(|(name, value)| format!("{name}={value}"))
                .collect::<Vec<_>>()
                .join(",")
        });
        let problem = problem.unwrap_or_default();
        assert_eq!(
            found.as_deref(),
            test_case.expected_values,
            "{}",
            test_case.description
        );
        assert!(
            problem.starts_with(test_case.expected_problem)
                && problem.is_empty() == test_case.expected_problem.is_empty(),
            "{}: {problem}",
            test_case.description
        );
    }
    Ok(())
}

#[test]
fn given_unmatched_paths_null_when_a_file_holds_a_captured_column_then_the_path_decides_it()
-> Result<(), String> {
    let test_cases = [
        UnmatchedNullTestCase {
            description: "a file that doesn't match loads NULL, not its own region column",
            key: "misc.parquet",
            expected_region: "NULL,NULL",
        },
        UnmatchedNullTestCase {
            description: "a file that matches loads the captured region, not its own column",
            key: "north/a.parquet",
            expected_region: "north,north",
        },
    ];
    let values = PathValues {
        template: Some(path_template("{region}/*.parquet", &[Warehouse::DuckDb])?),
        unmatched: UnmatchedPaths::Null,
        ..PathValues::default()
    };
    let region: ArrayRef = Arc::new(StringArray::from(vec!["east", "west"]));
    let batch = RecordBatch::try_from_iter([("region", region)]).map_err(|e| e.to_string())?;
    let schema = Arc::new(Schema::new(vec![Field::new(
        "region",
        DataType::Utf8,
        true,
    )]));
    for test_case in test_cases {
        let file = StoredFile {
            path: object_store::path::Path::from(test_case.key),
            relative_key: test_case.key.to_owned(),
            size: 1,
            etag: None,
            modified_ms: 0,
            member: None,
        };
        let (Some(data), None) = data_file(file, &values) else {
            return Err(format!("{}: the file should load", test_case.description));
        };
        let shaped = shape_batch(
            &batch,
            &data,
            (test_case.key, 0),
            (&schema, NonFinite::Refuse),
        )
        .map_err(|error| format!("{}: {}", test_case.description, error.reason))?;
        let column = shaped.column(0).as_string::<i32>();
        let found: Vec<&str> = column.iter().map(|value| value.unwrap_or("NULL")).collect();
        assert_eq!(
            found.join(","),
            test_case.expected_region,
            "{}",
            test_case.description
        );
    }
    Ok(())
}

#[test]
fn given_a_relative_path_column_when_listing_keys_then_each_file_holds_its_key_below_path()
-> Result<(), String> {
    let test_cases = [
        RelativePathTestCase {
            description: "without path_columns the key below path is the only value besides constants",
            template: None,
            key: "2026/11/08/orders.json",
            expected_values: "file_path=2026/11/08/orders.json,source=lake",
        },
        RelativePathTestCase {
            description: "it follows the captures, as escaped in the key, which captures undo",
            template: Some("{region}/*.json"),
            key: "eu%7E1/orders.json",
            expected_values: "region=eu~1,file_path=eu%7E1/orders.json,source=lake",
        },
        RelativePathTestCase {
            description: "a file unmatched_paths = null loads still holds its key",
            template: Some("{region}/{day:date}/*.json"),
            key: "notes/readme.json",
            expected_values: "file_path=notes/readme.json,source=lake",
        },
    ];
    for test_case in test_cases {
        let values = PathValues {
            template: test_case
                .template
                .map(|text| path_template(text, &[Warehouse::DuckDb]))
                .transpose()?,
            unmatched: UnmatchedPaths::Null,
            relative_path: Some("file_path".to_owned()),
            constants: vec![("source".to_owned(), "lake".to_owned())],
            ..PathValues::default()
        };
        let file = StoredFile {
            path: object_store::path::Path::from(test_case.key),
            relative_key: test_case.key.to_owned(),
            size: 1,
            etag: None,
            modified_ms: 0,
            member: None,
        };
        let (Some(data), None) = data_file(file, &values) else {
            return Err(format!("{}: the file should load", test_case.description));
        };
        let found: Vec<String> = data
            .partitions
            .iter()
            .map(|(name, value)| format!("{name}={value}"))
            .collect();
        assert_eq!(
            found.join(","),
            test_case.expected_values,
            "{}",
            test_case.description
        );
    }
    Ok(())
}

#[test]
fn given_a_cursor_on_a_path_value_when_planning_then_only_a_safe_one_is_accepted()
-> Result<(), String> {
    let test_cases = [
        CursorProblemTestCase {
            description: "the relative path is different for every file, so it can't pick files",
            cursor: "file_path",
            unmatched: UnmatchedPaths::Fail,
            expected_problem: "cursor_column file_path is the relative_path_column",
        },
        CursorProblemTestCase {
            description: "a capture under unmatched_paths = null can be missing",
            cursor: "day",
            unmatched: UnmatchedPaths::Null,
            expected_problem: "cursor_column day is captured by path_columns",
        },
        CursorProblemTestCase {
            description: "a capture every loaded file matches is a cursor",
            cursor: "day",
            unmatched: UnmatchedPaths::Skip,
            expected_problem: "",
        },
    ];
    for test_case in test_cases {
        let values = PathValues {
            template: Some(path_template("{day:date}/*", &[Warehouse::DuckDb])?),
            unmatched: test_case.unmatched,
            relative_path: Some("file_path".to_owned()),
            ..PathValues::default()
        };
        let problem = values.cursor_problem(test_case.cursor).unwrap_or_default();
        assert!(
            problem.starts_with(test_case.expected_problem)
                && problem.is_empty() == test_case.expected_problem.is_empty(),
            "{}: {problem}",
            test_case.description
        );
    }
    Ok(())
}

#[test]
fn given_a_malformed_path_template_when_compiling_then_the_error_says_what_is_wrong() {
    let test_cases = [
        PathTemplateErrorTestCase {
            description: "a brace never closed",
            template: "{region/*",
            expected_error: "path_columns \"{region/*\": { in \"{region\" is never closed",
        },
        PathTemplateErrorTestCase {
            description: "a trailing slash would match no file",
            template: "{region}/",
            expected_error: "cannot end in /",
        },
        PathTemplateErrorTestCase {
            description: "a template without captures adds no column",
            template: "*/*.parquet",
            expected_error: "it captures nothing",
        },
        PathTemplateErrorTestCase {
            description: "the same column captured twice",
            template: "{day:date}/{day:date}.parquet",
            expected_error: "day is captured twice",
        },
        PathTemplateErrorTestCase {
            description: "a capture name must be a plain column name",
            template: "{a b}/*",
            expected_error: "must name a column",
        },
        PathTemplateErrorTestCase {
            description: "an unknown type",
            template: "{day:dat}/*",
            expected_error: "path_columns \"{day:dat}/*\": day: ",
        },
        PathTemplateErrorTestCase {
            description: "a format on a type that has none",
            template: "{region:text:%Y}/*",
            expected_error: "region: format \"%Y\" is for date and timestamp_ntz captures",
        },
        PathTemplateErrorTestCase {
            description: "a timestamp format without its hour and minute",
            template: "{at:timestamp_ntz:%Y_%m_%d}/*",
            expected_error: "at: format \"%Y_%m_%d\" must have %H and %M",
        },
        PathTemplateErrorTestCase {
            description: "a date format without its day",
            template: "{month:date:%Y%m}/*",
            expected_error: "month: format \"%Y%m\" must have %Y or %y, %m and %d",
        },
        PathTemplateErrorTestCase {
            description: "a literal %H is not an hour",
            template: "{at:timestamp_ntz:%Y%m%d%%H%M}/*",
            expected_error: "at: format \"%Y%m%d%%H%M\" must have %H and %M",
        },
        PathTemplateErrorTestCase {
            description: "a format directive SQLLoad doesn't read",
            template: "{day:date:%Y-%b-%d}/*",
            expected_error: "day: format \"%Y-%b-%d\" has %b, but only %Y, %y, %m, %d, %H, %M, %S and %% are allowed",
        },
    ];
    for test_case in test_cases {
        let error = path_template(test_case.template, &[])
            .err()
            .unwrap_or_default();
        assert!(
            error.contains(test_case.expected_error),
            "{}: {error}",
            test_case.description
        );
    }
}

#[test]
fn given_constant_columns_when_typing_them_then_their_values_or_declared_types_decide()
-> Result<(), String> {
    let test_cases = [
        ConstantColumnsTestCase {
            description: "scalars type themselves, in column name order",
            toml: "a = \"west\"\nb = 3\nc = 1.5\nd = true\n",
            expected_columns: Some("a:text=west,b:int=3,c:float=1.5,d:bool=true"),
            expected_error: "",
        },
        ConstantColumnsTestCase {
            description: "{ value, type } takes any type, the value stored in one form every destination reads alike",
            toml: "a = { value = \"20261108\", type = \"date\" }\nb = { value = 12.5, type = \"decimal(10,2)\" }\nc = { value = \"2026-11-08T05:00:00+02:00\", type = \"timestamp_tz\" }\n",
            expected_columns: Some(
                "a:date=2026-11-08,b:decimal(10,2)=12.50,c:timestamp_tz=2026-11-08T03:00:00.000000+00:00",
            ),
            expected_error: "",
        },
        ConstantColumnsTestCase {
            description: "a declared value that does not convert fails",
            toml: "a = { value = \"2026-02-30\", type = \"date\" }\n",
            expected_columns: None,
            expected_error: "constant column a: \"2026-02-30\" is not a date",
        },
        ConstantColumnsTestCase {
            description: "an array is not a column value",
            toml: "a = [1, 2]\n",
            expected_columns: None,
            expected_error: "constant column a: [1, 2] must be a string, number or boolean",
        },
    ];
    for test_case in test_cases {
        let constants: BTreeMap<String, toml::Value> =
            toml::from_str(test_case.toml).map_err(|error| error.to_string())?;
        let found = constant_columns(&constants, &[Warehouse::DuckDb]).map(|columns| {
            columns
                .iter()
                .map(|(name, column_type, value)| format!("{name}:{column_type}={value}"))
                .collect::<Vec<_>>()
                .join(",")
        });
        let error = found.clone().err().unwrap_or_default();
        assert_eq!(
            found.ok().as_deref(),
            test_case.expected_columns,
            "{}",
            test_case.description
        );
        assert!(
            error.starts_with(test_case.expected_error)
                && error.is_empty() == test_case.expected_error.is_empty(),
            "{}: {error}",
            test_case.description
        );
    }
    Ok(())
}
