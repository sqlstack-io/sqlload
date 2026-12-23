use std::collections::BTreeMap;

use crate::column_types::models::ColumnType;
use crate::files_source::_helpers::plan::columns::{
    ColumnMerge, SampledColumn, file_columns, merge_columns,
};
use crate::files_source::tests::test_types::MergeColumnsTestCase;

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
                stored_read: crate::files_source::models::StoredRead::Plain,
                lists: None,
                repeat_of: None,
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
