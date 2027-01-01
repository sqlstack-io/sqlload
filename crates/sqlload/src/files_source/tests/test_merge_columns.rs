use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema};

use crate::column_types::models::ColumnType;
use crate::files_source::_helpers::plan::columns::{
    ColumnMerge, SampledColumn, file_columns, merge_columns, merge_schema, schema_columns,
};
use crate::files_source::models::StoredRead;
use crate::files_source::tests::test_types::{
    LocalZoneTestCase, MergeColumnsTestCase, MergedReadTestCase, NullParquetColumnTestCase,
};

const DECIMAL_12_2: ColumnType = ColumnType::Decimal {
    precision: 12,
    scale: 2,
};
const DECIMAL_14_4: ColumnType = ColumnType::Decimal {
    precision: 14,
    scale: 4,
};

#[test]
fn given_int_and_float_in_different_files_when_merging_then_text_formats_widen_and_parquet_blocks()
{
    let test_cases = [
        MergeColumnsTestCase {
            description: "JSON and CSV: an older float file widens a newer int column",
            widen_numbers: true,
            pinned: None,
            newer: ColumnType::Int,
            older: ColumnType::Float,
            expected_type: ColumnType::Float,
            expected_problems: "",
        },
        MergeColumnsTestCase {
            description: "JSON and CSV: an older int file fits a newer float column",
            widen_numbers: true,
            pinned: None,
            newer: ColumnType::Float,
            older: ColumnType::Int,
            expected_type: ColumnType::Float,
            expected_problems: "",
        },
        MergeColumnsTestCase {
            description: "JSON and CSV: int and text still conflict",
            widen_numbers: true,
            pinned: None,
            newer: ColumnType::Int,
            older: ColumnType::Text,
            expected_type: ColumnType::Int,
            expected_problems: "column v is int in newer files but text in a; pin a type that holds both",
        },
        MergeColumnsTestCase {
            description: "Parquet: int and float conflict",
            widen_numbers: false,
            pinned: None,
            newer: ColumnType::Int,
            older: ColumnType::Float,
            expected_type: ColumnType::Int,
            expected_problems: "column v is int in newer files but float in a; pin a type that holds both",
        },
        MergeColumnsTestCase {
            description: "Parquet: decimals of different scales load as a pinned decimal that holds both",
            widen_numbers: false,
            pinned: Some(DECIMAL_14_4),
            newer: DECIMAL_14_4,
            older: DECIMAL_12_2,
            expected_type: DECIMAL_14_4,
            expected_problems: "",
        },
        MergeColumnsTestCase {
            description: "Parquet: a pinned decimal that holds only the older file's still conflicts, naming the pin",
            widen_numbers: false,
            pinned: Some(ColumnType::Decimal {
                precision: 13,
                scale: 2,
            }),
            newer: DECIMAL_14_4,
            older: DECIMAL_12_2,
            expected_type: DECIMAL_14_4,
            expected_problems: "column v is decimal(14,4) in newer files but decimal(12,2) in a, and its pinned type decimal(13,2) does not hold both; pin a type that holds both",
        },
        MergeColumnsTestCase {
            description: "Parquet: a pinned int clears a conflict where one file already holds int",
            widen_numbers: false,
            pinned: Some(ColumnType::Int),
            newer: ColumnType::Int,
            older: ColumnType::SmallInt,
            expected_type: ColumnType::Int,
            expected_problems: "",
        },
    ];
    for test_case in test_cases {
        let column = |column_type: ColumnType| {
            vec![SampledColumn {
                name: "v".to_owned(),
                column_type: Some(Ok(column_type)),
                direct_refusal: None,
                snowflake_refusal: None,
                stored_read: crate::files_source::models::StoredRead::Plain,
                lists: None,
                repeat_of: None,
                local_zone: false,
            }]
        };
        let pinned: BTreeMap<String, ColumnType> = test_case
            .pinned
            .clone()
            .map(|pin| ("v".to_owned(), pin))
            .into_iter()
            .collect();
        let merge = ColumnMerge {
            key: "a",
            replaced: &[],
            widen_numbers: test_case.widen_numbers,
            as_text: false,
            pinned: &pinned,
        };
        let (merged, problems) =
            merge_columns(column(test_case.newer), column(test_case.older), merge);
        let types: Vec<Result<ColumnType, String>> = file_columns(merged)
            .into_iter()
            .map(|column| column.column_type)
            .collect();
        assert_eq!(
            types,
            vec![Ok(test_case.expected_type)],
            "{}",
            test_case.description
        );
        assert_eq!(
            problems.join("; "),
            test_case.expected_problems,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_parquet_column_of_only_nulls_when_planning_then_other_files_type_it_and_snowflake_alone_reads_it_itself()
 {
    let test_cases = [
        NullParquetColumnTestCase {
            description: "alone it is text, NULL in every row: Snowflake reads it itself, other warehouses leave it to SQLLoad's reader",
            files: &[DataType::Null],
            expected_type: ColumnType::Text,
            expected_only_nulls: true,
            expected_refusals: (Some("Null"), None),
            expected_problems: "",
        },
        NullParquetColumnTestCase {
            description: "an older file of integers types it",
            files: &[DataType::Null, DataType::Int64],
            expected_type: ColumnType::Int,
            expected_only_nulls: false,
            expected_refusals: (Some("Null"), None),
            expected_problems: "",
        },
        NullParquetColumnTestCase {
            description: "a newer file of integers types it, the NULL file not conflicting as text would",
            files: &[DataType::Int64, DataType::Null],
            expected_type: ColumnType::Int,
            expected_only_nulls: false,
            expected_refusals: (Some("Null"), None),
            expected_problems: "",
        },
        NullParquetColumnTestCase {
            description: "two typed files still conflict as before",
            files: &[DataType::Int64, DataType::Null, DataType::Utf8],
            expected_type: ColumnType::Int,
            expected_only_nulls: false,
            expected_refusals: (Some("Null"), None),
            expected_problems: "column v is int in newer files but text in c; pin a type that holds both",
        },
    ];
    for test_case in test_cases {
        let mut columns = Vec::new();
        let mut problems = Vec::new();
        for (file, data_type) in ["a", "b", "c"].iter().zip(test_case.files) {
            let schema = Arc::new(Schema::new(vec![Field::new("v", data_type.clone(), true)]));
            let (merged, found) = merge_schema(columns, &schema, file, &[]);
            columns = merged;
            problems.extend(found);
        }
        let column = &columns[0];
        assert_eq!(
            (
                column.column_type.clone(),
                column.only_nulls,
                (
                    column.direct_refusal.as_deref(),
                    column.snowflake_refusal.as_deref(),
                ),
                problems.join("; ")
            ),
            (
                Ok(test_case.expected_type),
                test_case.expected_only_nulls,
                test_case.expected_refusals,
                test_case.expected_problems.to_owned()
            ),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_json_column_some_files_hold_as_a_list_of_floats_when_merging_then_snowflake_refuses_reading_it_one_way_for_all()
 {
    let refused = "v stored as a list of floats in some files only (in b or newer ones)";
    let test_cases = [
        MergedReadTestCase {
            description: "floats in every file: read alike",
            newer: StoredRead::Doubles,
            older: StoredRead::Doubles,
            expected_refusal: None,
        },
        MergedReadTestCase {
            description: "floats in a newer file, integers in an older one",
            newer: StoredRead::Doubles,
            older: StoredRead::Plain,
            expected_refusal: Some(refused),
        },
        MergedReadTestCase {
            description: "integers in a newer file, floats in an older one",
            newer: StoredRead::Plain,
            older: StoredRead::Doubles,
            expected_refusal: Some(refused),
        },
    ];
    let pinned = BTreeMap::new();
    for test_case in test_cases {
        let column = |stored_read: StoredRead| {
            vec![SampledColumn {
                name: "v".to_owned(),
                column_type: Some(Ok(ColumnType::Json)),
                direct_refusal: None,
                snowflake_refusal: None,
                stored_read,
                lists: Some(true),
                repeat_of: None,
                local_zone: false,
            }]
        };
        let merge = ColumnMerge {
            key: "b",
            replaced: &[],
            widen_numbers: false,
            as_text: false,
            pinned: &pinned,
        };
        let (merged, _) = merge_columns(column(test_case.newer), column(test_case.older), merge);
        assert_eq!(
            merged[0].snowflake_refusal.as_deref(),
            test_case.expected_refusal,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_parquet_timestamps_in_several_zones_when_merging_then_any_file_in_a_zone_other_than_utc_marks_the_column()
 {
    let test_cases = [
        LocalZoneTestCase {
            description: "a timestamp without a zone is in no other zone",
            zones: &[None],
            expected_local_zone: false,
        },
        LocalZoneTestCase {
            description: "UTC, however it is spelled, is not another zone",
            zones: &[Some("UTC"), Some("+00:00"), Some("Etc/UTC")],
            expected_local_zone: false,
        },
        LocalZoneTestCase {
            description: "one older file in Asia/Kolkata marks the column",
            zones: &[Some("UTC"), Some("UTC"), Some("Asia/Kolkata")],
            expected_local_zone: true,
        },
        LocalZoneTestCase {
            description: "a newer file in another zone marks it too, and later UTC files don't clear it",
            zones: &[Some("America/Los_Angeles"), Some("UTC")],
            expected_local_zone: true,
        },
        LocalZoneTestCase {
            description: "a fixed offset other than zero is another zone",
            zones: &[Some("+05:30")],
            expected_local_zone: true,
        },
    ];
    for test_case in &test_cases {
        let files = test_case.zones.iter().map(|zone| {
            schema_columns(&Arc::new(Schema::new(vec![Field::new(
                "at",
                DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, zone.map(Into::into)),
                true,
            )])))
        });
        let pinned: BTreeMap<String, ColumnType> = BTreeMap::new();
        let merge = ColumnMerge {
            key: "a",
            replaced: &[],
            widen_numbers: false,
            as_text: false,
            pinned: &pinned,
        };
        let merged = files.fold(Vec::new(), |seen, found| {
            merge_columns(seen, found, merge).0
        });
        let marked: Vec<bool> = file_columns(merged)
            .iter()
            .map(|column| column.local_zone)
            .collect();
        assert_eq!(
            marked,
            vec![test_case.expected_local_zone],
            "{}",
            test_case.description
        );
    }
}
