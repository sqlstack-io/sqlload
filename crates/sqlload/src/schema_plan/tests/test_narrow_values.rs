use std::sync::Arc;

use arrow_array::{Array, Date32Array, Int64Array, RecordBatch, TimestampMicrosecondArray};
use arrow_schema::{DataType, Field, Schema, TimeUnit};

use crate::column_types::models::ColumnType;
use crate::project::models::{OnSubMillisecond, WriteStrategy};
use crate::schema_plan::main::narrow_values::narrow_values;
use crate::schema_plan::main::truncated_cursor_problem::truncated_cursor_problem;
use crate::schema_plan::tests::helpers::live;
use crate::schema_plan::tests::test_types::{
    NarrowDateTestCase, NarrowReadTypeTestCase, NarrowTimestampTestCase, TruncatedCursorTestCase,
};

#[test]
fn given_dates_into_a_clickhouse_date_column_when_checking_a_batch_then_the_first_outside_its_range_is_refused()
 {
    let test_cases = [
        NarrowDateTestCase {
            description: "the first and last dates the column holds, and NULL, load",
            days: &[Some(0), Some(65_535), None],
            expected_problem: "",
        },
        NarrowDateTestCase {
            description: "the day before 1970-01-01 is named",
            days: &[Some(10), Some(-1)],
            expected_problem: "day is native(\"Nullable(Date)\") in the table, which holds dates from 1970-01-01 to 2149-06-06 and can't hold 1969-12-31; alter the column to Date32 yourself, or exclude day",
        },
        NarrowDateTestCase {
            description: "the day after 2149-06-06 is named, the first outside the range when several are",
            days: &[Some(65_536), Some(-5)],
            expected_problem: "can't hold 2149-06-07",
        },
    ];
    for test_case in test_cases {
        let schema = Arc::new(Schema::new(vec![Field::new("day", DataType::Date32, true)]));
        let values = Date32Array::from(test_case.days.to_vec());
        let batch = RecordBatch::try_new(schema, vec![Arc::new(values)])
            .expect("one column matches its one-field schema");
        let narrowed = [(
            "day".to_owned(),
            live("day", ColumnType::Native("Nullable(Date)".to_owned())),
            false,
        )];
        let problem = narrow_values(batch, &narrowed, OnSubMillisecond::Fail)
            .err()
            .unwrap_or_default();
        assert_eq!(
            problem.is_empty(),
            test_case.expected_problem.is_empty(),
            "{}: {problem}",
            test_case.description
        );
        assert!(
            problem.contains(test_case.expected_problem),
            "{}: {problem}",
            test_case.description
        );
    }
}

#[test]
fn given_timestamps_into_a_clickhouse_millisecond_column_when_checking_a_batch_then_finer_digits_fail_or_are_cut()
 {
    let test_cases = [
        NarrowTimestampTestCase {
            description: "whole milliseconds, before and after 1970, and NULL, load as they are",
            micros: &[Some(1_767_261_600_123_000), Some(-1_000), None],
            on_sub_millisecond: OnSubMillisecond::Fail,
            expected_problem: "",
            expected_micros: &[Some(1_767_261_600_123_000), Some(-1_000), None],
        },
        NarrowTimestampTestCase {
            description: "a finer digit fails by default, naming the column and the value",
            micros: &[Some(1_767_261_600_123_000), Some(1_767_261_600_123_456)],
            on_sub_millisecond: OnSubMillisecond::Fail,
            expected_problem: "at is native(\"Nullable(DateTime64(3))\") in the table, which holds milliseconds and can't hold 2026-01-01 10:00:00.123456 without cutting its finer digits; set on_sub_millisecond = \"truncate\" to cut them",
            expected_micros: &[],
        },
        NarrowTimestampTestCase {
            description: "truncate refuses the earliest timestamp, which has no earlier millisecond to cut to",
            micros: &[Some(i64::MIN)],
            on_sub_millisecond: OnSubMillisecond::Truncate,
            expected_problem: "at: Compute error: -9223372036854775808 is too early a timestamp to cut to milliseconds",
            expected_micros: &[],
        },
        NarrowTimestampTestCase {
            description: "truncate cuts the finer digits, a time before 1970 keeping the digits it shows",
            micros: &[Some(1_767_261_600_123_999), Some(-1), None],
            on_sub_millisecond: OnSubMillisecond::Truncate,
            expected_problem: "",
            expected_micros: &[Some(1_767_261_600_123_000), Some(-1_000), None],
        },
    ];
    for test_case in test_cases {
        let field = Field::new("at", DataType::Timestamp(TimeUnit::Microsecond, None), true);
        let schema = Arc::new(Schema::new(vec![field]));
        let values = TimestampMicrosecondArray::from(test_case.micros.to_vec());
        let batch = RecordBatch::try_new(schema, vec![Arc::new(values)])
            .expect("one column matches its one-field schema");
        let narrowed = [(
            "at".to_owned(),
            live(
                "at",
                ColumnType::Native("Nullable(DateTime64(3))".to_owned()),
            ),
            false,
        )];
        let loaded = narrow_values(batch, &narrowed, test_case.on_sub_millisecond);
        let problem = loaded.as_ref().err().cloned().unwrap_or_default();
        let micros: Vec<Option<i64>> = loaded
            .iter()
            .flat_map(|batch| {
                let column = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .expect("a checked timestamp column keeps its type")
                    .clone();
                column.iter().collect::<Vec<_>>()
            })
            .collect();
        assert!(
            problem.contains(test_case.expected_problem)
                && problem.is_empty() == test_case.expected_problem.is_empty(),
            "{}: {problem}",
            test_case.description
        );
        assert_eq!(
            micros, test_case.expected_micros,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_integers_read_into_a_narrowed_column_when_checking_a_batch_then_the_live_type_picks_the_check()
 {
    let test_cases = [
        NarrowReadTypeTestCase {
            description: "an int32 column checks the integers, which fit",
            live_type: ColumnType::Int32,
            expected_problem: "",
        },
        NarrowReadTypeTestCase {
            description: "a DateTime64(3) column refuses integers it can't check",
            live_type: ColumnType::Native("DateTime64(3)".to_owned()),
            expected_problem: "at is read as Int64, which SQLLoad can't check against the table's native(\"DateTime64(3)\") column at",
        },
    ];
    for test_case in test_cases {
        let schema = Arc::new(Schema::new(vec![Field::new("at", DataType::Int64, true)]));
        let values = Int64Array::from(vec![Some(1)]);
        let batch = RecordBatch::try_new(schema, vec![Arc::new(values)])
            .expect("one column matches its one-field schema");
        let narrowed = [("at".to_owned(), live("at", test_case.live_type), false)];
        let problem = narrow_values(batch, &narrowed, OnSubMillisecond::Fail)
            .err()
            .unwrap_or_default();
        assert_eq!(
            problem, test_case.expected_problem,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_an_incremental_cursor_on_a_truncated_timestamp_column_when_planning_then_append_and_delete_insert_are_refused()
 {
    let test_cases = [
        TruncatedCursorTestCase {
            description: "an append by the truncated column is refused, naming it",
            cursor: &["Seen_At"],
            strategy: WriteStrategy::Append,
            on_sub_millisecond: OnSubMillisecond::Truncate,
            expected_problem: "cursor_column Seen_At loads into the table's native(\"Nullable(DateTime64(3))\") column seen_at, and on_sub_millisecond = \"truncate\" cuts its values, so each append would read again rows it already loaded",
        },
        TruncatedCursorTestCase {
            description: "a delete_insert coalescing it into its cursor is refused",
            cursor: &["updated", "seen_at"],
            strategy: WriteStrategy::DeleteInsert,
            on_sub_millisecond: OnSubMillisecond::Truncate,
            expected_problem: "so each delete_insert would read again",
        },
        TruncatedCursorTestCase {
            description: "a merge reads it again harmlessly",
            cursor: &["seen_at"],
            strategy: WriteStrategy::Merge,
            on_sub_millisecond: OnSubMillisecond::Truncate,
            expected_problem: "",
        },
        TruncatedCursorTestCase {
            description: "fail never cuts, so the cursor keeps up",
            cursor: &["seen_at"],
            strategy: WriteStrategy::Append,
            on_sub_millisecond: OnSubMillisecond::Fail,
            expected_problem: "",
        },
        TruncatedCursorTestCase {
            description: "a cursor on a checked Date column is never cut",
            cursor: &["day"],
            strategy: WriteStrategy::Append,
            on_sub_millisecond: OnSubMillisecond::Truncate,
            expected_problem: "",
        },
    ];
    let narrowed = [
        (
            "seen_at".to_owned(),
            live(
                "seen_at",
                ColumnType::Native("Nullable(DateTime64(3))".to_owned()),
            ),
            false,
        ),
        (
            "day".to_owned(),
            live("day", ColumnType::Native("Date".to_owned())),
            false,
        ),
    ];
    for test_case in test_cases {
        let problem = truncated_cursor_problem(
            &narrowed,
            test_case.cursor.iter().copied(),
            (test_case.strategy, test_case.on_sub_millisecond),
        )
        .unwrap_or_default();
        assert!(
            problem.contains(test_case.expected_problem)
                && problem.is_empty() == test_case.expected_problem.is_empty(),
            "{}: {problem}",
            test_case.description
        );
    }
}
