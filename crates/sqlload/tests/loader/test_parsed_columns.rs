use crate::files_helpers::{names_case_outcome, text_bytes, utc_marked_times, zoned_dates};
use crate::helpers::{decimals_of_two_scales, run_async, run_file_set};
use crate::test_types::{ColumnNamesTestCase, FileSetTestCase, NamesRun};

/// Times in Paris around the change to summer time on 29 March 2026 (02:00 CET becomes 03:00 CEST): ISO and three US formats, the last with its own offset; `test_python_sources.py` loads the same values from a dict and expects the same instants.
const PARIS_TIMES: &str = "id,Updated At\n1,2026-03-29T01:30:00\n2,03/29/2026 03:30:00\n3,03/29/2026 12:00\n4,03/30/2026\n5,2026-03-29T09:00:00Z\n";

/// Each row's instant in UTC, in id order.
const UTC_INSTANTS: &str = "SELECT string_agg(CAST(timezone('UTC', updated_at) AS VARCHAR), ',' ORDER BY id) || '|' || (SELECT typeof(updated_at) FROM raw.shop_orders LIMIT 1) FROM raw.shop_orders";

#[test]
fn given_a_csv_column_of_mixed_formats_in_paris_when_loading_with_parse_then_each_value_loads_as_its_utc_instant()
-> Result<(), String> {
    let test_cases = [
        ColumnNamesTestCase {
            description: "the source's timezone reads the times without an offset, by the column's source spelling, and plan says where the zone comes from",
            settings: "format = \"csv\"\nwrite_strategy = \"append\"\ntimezone = \"Europe/Paris\"\n[sources.ShopOrders.tables.ShopOrders]\nparse = { \"Updated At\" = { timestamp = [\"iso\", \"%m/%d/%Y %H:%M:%S\", \"%m/%d/%Y %H:%M\", \"%m/%d/%Y\"] } }\n",
            runs: &[NamesRun {
                file: "a.csv",
                contents: PARIS_TIMES,
                settings: None,
                encode: text_bytes,
                expected_ok: true,
                expected_plan: "├── parse   updated_at  timestamp_tz from iso, \"%m/%d/%Y %H:%M:%S\", \"%m/%d/%Y %H:%M\", \"%m/%d/%Y\"; times without an offset in Europe/Paris (the source's timezone)",
            }],
            expected_columns: ("shop_orders", "id,updated_at"),
            check: (
                UTC_INSTANTS,
                "2026-03-29 00:30:00,2026-03-29 01:30:00,2026-03-29 10:00:00,2026-03-29 22:00:00,2026-03-29 09:00:00|TIMESTAMP WITH TIME ZONE",
            ),
        },
        ColumnNamesTestCase {
            description: "the column's tz wins over the source's timezone, and a value with an offset keeps its instant",
            settings: "format = \"csv\"\nwrite_strategy = \"append\"\ntimezone = \"America/New_York\"\n[sources.ShopOrders.tables.ShopOrders]\nparse = { updated_at = { timestamp = [\"iso\", \"%m/%d/%Y %H:%M:%S\", \"%m/%d/%Y %H:%M\", \"%m/%d/%Y\"], tz = \"Europe/Paris\" } }\n",
            runs: &[NamesRun {
                file: "a.csv",
                contents: PARIS_TIMES,
                settings: None,
                encode: text_bytes,
                expected_ok: true,
                expected_plan: "times without an offset in Europe/Paris (its tz)",
            }],
            expected_columns: ("shop_orders", "id,updated_at"),
            check: (
                UTC_INSTANTS,
                "2026-03-29 00:30:00,2026-03-29 01:30:00,2026-03-29 10:00:00,2026-03-29 22:00:00,2026-03-29 09:00:00|TIMESTAMP WITH TIME ZONE",
            ),
        },
        ColumnNamesTestCase {
            description: "without tz or timezone, times without an offset are UTC",
            settings: "format = \"csv\"\nwrite_strategy = \"append\"\n[sources.ShopOrders.tables.ShopOrders]\nparse = { updated_at = { timestamp = [\"iso\", \"%m/%d/%Y %H:%M:%S\", \"%m/%d/%Y %H:%M\", \"%m/%d/%Y\"] } }\n",
            runs: &[NamesRun {
                file: "a.csv",
                contents: PARIS_TIMES,
                settings: None,
                encode: text_bytes,
                expected_ok: true,
                expected_plan: "times without an offset in UTC (the default, as neither tz nor timezone is set)",
            }],
            expected_columns: ("shop_orders", "id,updated_at"),
            check: (
                UTC_INSTANTS,
                "2026-03-29 01:30:00,2026-03-29 03:30:00,2026-03-29 12:00:00,2026-03-30 00:00:00,2026-03-29 09:00:00|TIMESTAMP WITH TIME ZONE",
            ),
        },
    ];
    for test_case in &test_cases {
        let outcome = names_case_outcome(test_case)?;
        let expected_runs: Vec<(bool, bool, bool)> = test_case
            .runs
            .iter()
            .map(|run| (run.expected_ok, run.expected_ok, true))
            .collect();
        assert_eq!(
            (
                outcome.runs,
                outcome.columns.as_str(),
                outcome.checked.as_str()
            ),
            (
                expected_runs,
                test_case.expected_columns.1,
                test_case.check.1
            ),
            "{}: {}",
            test_case.description,
            outcome.output
        );
    }
    Ok(())
}

#[test]
fn given_parquet_files_whose_decimal_types_differ_when_a_pin_holds_both_then_they_load_as_it_and_otherwise_plan_names_the_files()
-> Result<(), String> {
    let test_cases = [
        FileSetTestCase {
            description: "a pinned decimal that holds both files' decimals loads each file converted to it",
            settings: "write_strategy = \"append\"\n\n[sources.scores.tables.scores]\ncolumns = { amount = \"decimal(14,4)\" }\n",
            file_set: decimals_of_two_scales,
            expected_error: "",
            check_query: "SELECT string_agg(CAST(amount AS VARCHAR), ',' ORDER BY id) || ' ' || any_value(typeof(amount)) FROM raw.scores",
            expected_result: "1.2500,2.1234 DECIMAL(14,4)",
        },
        FileSetTestCase {
            description: "a pinned decimal that holds only the older file's fails, naming the column, both types, the file and the pin",
            settings: "write_strategy = \"append\"\n\n[sources.scores.tables.scores]\ncolumns = { amount = \"decimal(13,2)\" }\n",
            file_set: decimals_of_two_scales,
            expected_error: "column amount is decimal(14,4) in newer files but decimal(12,2) in a.parquet, and its pinned type decimal(13,2) does not hold both; pin a type that holds both",
            check_query: "SELECT CAST(count(*) AS VARCHAR) FROM information_schema.tables WHERE table_name = 'scores'",
            expected_result: "0",
        },
        FileSetTestCase {
            description: "without a pin the files' decimals still conflict",
            settings: "write_strategy = \"append\"\n",
            file_set: decimals_of_two_scales,
            expected_error: "column amount is decimal(14,4) in newer files but decimal(12,2) in a.parquet; pin a type that holds both",
            check_query: "SELECT CAST(count(*) AS VARCHAR) FROM information_schema.tables WHERE table_name = 'scores'",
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

#[test]
fn given_a_parquet_timestamp_pinned_as_timestamp_ntz_or_date_when_loading_then_it_keeps_its_time_or_its_date_and_its_zone_without_a_pin()
-> Result<(), String> {
    let test_cases = [
        FileSetTestCase {
            description: "a pinned timestamp_ntz drops the UTC marker and keeps the time, before 1970 and to the microsecond",
            settings: "write_strategy = \"replace\"\n[sources.scores.tables.scores]\ncolumns = { updated_at = \"timestamp_ntz\" }\n",
            file_set: utc_marked_times,
            expected_error: "",
            check_query: "SELECT string_agg(id || '=' || coalesce(CAST(updated_at AS VARCHAR), 'NULL') || ':' || typeof(updated_at), ',' ORDER BY id) FROM raw.scores",
            expected_result: "1=2026-12-31 22:24:25.123456:TIMESTAMP,2=1969-07-20 20:17:40.000001:TIMESTAMP,3=NULL:TIMESTAMP",
        },
        FileSetTestCase {
            description: "without a pin the column keeps its zone, as before",
            settings: "write_strategy = \"replace\"\n",
            file_set: utc_marked_times,
            expected_error: "",
            check_query: "SELECT typeof(updated_at) FROM raw.scores LIMIT 1",
            expected_result: "TIMESTAMP WITH TIME ZONE",
        },
        FileSetTestCase {
            description: "timestamps pinned as date load as their dates, the time dropped, a zoned one's in its zone",
            settings: "write_strategy = \"replace\"\n[sources.scores.tables.scores]\ncolumns = { naive = \"date\", utc = \"date\", kolkata = \"date\" }\n",
            file_set: zoned_dates,
            expected_error: "",
            check_query: "SELECT string_agg(id || '=' || coalesce(CAST(naive AS VARCHAR), 'NULL') || '/' || coalesce(CAST(utc AS VARCHAR), 'NULL') || '/' || coalesce(CAST(kolkata AS VARCHAR), 'NULL') || ':' || typeof(naive), ',' ORDER BY id) FROM raw.scores",
            expected_result: "1=1969-12-31/2026-12-31/2027-01-01:DATE,2=2026-12-31/1900-01-01/1970-01-01:DATE,3=NULL/NULL/NULL:DATE",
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
