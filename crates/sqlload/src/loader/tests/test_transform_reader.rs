use crate::column_types::models::ColumnType;
use crate::files_source::models::{CaseColumns, SourceFormat};
use crate::loader::tests::helpers::{
    bigquery_reader, case_replaced_parts, gcs_reader, selected_reader, snowflake_file_type,
    transform_reader,
};
use crate::loader::tests::test_types::{
    BigQueryReaderTestCase, CaseReplacedTestCase, GcsReaderTestCase, SelectedReaderTestCase,
    SnowflakeFileTypeTestCase, TransformReaderTestCase,
};
use crate::project::models::MaskMethod;

#[test]
fn given_a_files_table_with_a_transform_or_a_parse_when_routing_then_sqlload_reads_the_files_itself()
-> Result<(), String> {
    let test_cases = [
        TransformReaderTestCase {
            description: "a transform runs on each file, so no destination reads the files itself",
            transform: Some("metrics"),
            parse: None,
            expected_reason: Some("transform metrics runs on each file"),
        },
        TransformReaderTestCase {
            description: "without one, Parquet files on a local folder need no reader of SQLLoad's",
            transform: None,
            parse: None,
            expected_reason: None,
        },
        TransformReaderTestCase {
            description: "a parse runs in SQLLoad, so no destination reads the files itself",
            transform: None,
            parse: Some("updated"),
            expected_reason: Some("parse runs on updated"),
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            transform_reader(&test_case)?.as_deref(),
            test_case.expected_reason,
            "{}",
            test_case.description
        );
    }
    Ok(())
}

#[test]
fn given_parquet_files_in_gcs_when_routing_into_duckdb_then_duckdb_reads_them_only_with_the_connections_hmac_key()
-> Result<(), String> {
    let test_cases = [
        GcsReaderTestCase {
            description: "with an HMAC key DuckDB reads the bucket itself",
            hmac: true,
            endpoint: None,
            expected_reason: None,
        },
        GcsReaderTestCase {
            description: "without one SQLLoad reads the files, as DuckDB takes no service-account key",
            hmac: false,
            endpoint: None,
            expected_reason: Some(
                "the gcs connection sets no hmac_key_id, which DuckDB and MotherDuck read GCS with",
            ),
        },
        GcsReaderTestCase {
            description: "an emulator's endpoint is SQLLoad's to follow, not DuckDB's",
            hmac: true,
            endpoint: Some("http://127.0.0.1:4443"),
            expected_reason: Some("the GCS connection sets a custom endpoint"),
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            gcs_reader(&test_case)?.as_deref(),
            test_case.expected_reason,
            "{}",
            test_case.description
        );
    }
    Ok(())
}

#[test]
fn given_parquet_files_in_gcs_when_routing_into_bigquery_then_bigquery_reads_them_only_without_a_row_number()
-> Result<(), String> {
    let test_cases = [
        BigQueryReaderTestCase {
            description: "a table writing _sqlload_source_row keeps SQLLoad's reader, as BigQuery can't number a file's rows, and the reason names the opt-in",
            columns: vec![
                ("id", ColumnType::Int),
                ("_sqlload_source_row", ColumnType::Int),
            ],
            endpoint: None,
            expected_reason: Some(
                "BigQuery doesn't report a row's position in its file, so it can't fill _sqlload_source_row; to have BigQuery load the files itself, add _sqlload_source_row to exclude_columns",
            ),
        },
        BigQueryReaderTestCase {
            description: "without it BigQuery reads the files itself",
            columns: vec![
                ("id", ColumnType::Int),
                (
                    "amount",
                    ColumnType::Decimal {
                        precision: 12,
                        scale: 2,
                    },
                ),
                ("at", ColumnType::TimestampTz),
            ],
            endpoint: None,
            expected_reason: None,
        },
        BigQueryReaderTestCase {
            description: "a UUID, which BigQuery reads from Parquet as bytes, keeps SQLLoad's reader",
            columns: vec![("id", ColumnType::Uuid)],
            endpoint: None,
            expected_reason: Some("id is a UUID, which BigQuery reads from Parquet as bytes"),
        },
        BigQueryReaderTestCase {
            description: "decimal(20,0), the type an unsigned 64-bit integer loads as, keeps SQLLoad's reader, as BigQuery reads it as a signed one",
            columns: vec![(
                "n",
                ColumnType::Decimal {
                    precision: 20,
                    scale: 0,
                },
            )],
            endpoint: None,
            expected_reason: Some(
                "n is decimal(20,0), the type of an unsigned 64-bit integer, which BigQuery reads from Parquet as a signed one and fails on values above 9223372036854775807",
            ),
        },
        BigQueryReaderTestCase {
            description: "a list keeps SQLLoad's reader",
            columns: vec![("tags", ColumnType::Array(Box::new(ColumnType::Text)))],
            endpoint: None,
            expected_reason: Some("tags is a list, which BigQuery reads from Parquet as a record"),
        },
        BigQueryReaderTestCase {
            description: "a column name BigQuery renames keeps SQLLoad's reader, as BigQuery would read it under another name",
            columns: vec![("Order ID", ColumnType::Int)],
            endpoint: None,
            expected_reason: Some(
                "BigQuery would not read column \"Order ID\" as it is: BigQuery renames a name that isn't letters, digits and underscores starting with a letter or underscore",
            ),
        },
        BigQueryReaderTestCase {
            description: "two names differing only in case keep SQLLoad's reader",
            columns: vec![("id", ColumnType::Int), ("ID", ColumnType::Text)],
            endpoint: None,
            expected_reason: Some(
                "BigQuery would not read column \"ID\" as it is: another column has the same name in another case, and BigQuery's names ignore case",
            ),
        },
        BigQueryReaderTestCase {
            description: "a name with a prefix BigQuery reserves keeps SQLLoad's reader",
            columns: vec![("_file_name", ColumnType::Text)],
            endpoint: None,
            expected_reason: Some(
                "BigQuery would not read column \"_file_name\" as it is: _FILE_ is a prefix BigQuery reserves",
            ),
        },
        BigQueryReaderTestCase {
            description: "an emulator's endpoint is SQLLoad's to follow, not BigQuery's",
            columns: vec![("id", ColumnType::Int)],
            endpoint: Some("http://127.0.0.1:4443"),
            expected_reason: Some("the GCS connection sets a custom endpoint"),
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            bigquery_reader(&test_case)?.as_deref(),
            test_case.expected_reason,
            "{}",
            test_case.description
        );
    }
    Ok(())
}

#[test]
fn given_a_bigquery_source_on_the_targets_connection_when_routing_then_bigquery_selects_the_rows_unless_sqlload_must_see_them_and_plan_says_why()
-> Result<(), String> {
    let test_cases = [
        SelectedReaderTestCase {
            description: "a plain table is selected by BigQuery itself",
            mask: None,
            parse: None,
            expected_selected: true,
            expected_reason: None,
        },
        SelectedReaderTestCase {
            description: "a hashed column is masked by SQLLoad, which says so",
            mask: Some(("note", MaskMethod::Hash)),
            parse: None,
            expected_selected: false,
            expected_reason: Some("the table masks columns"),
        },
        SelectedReaderTestCase {
            description: "an HMAC key must never appear in SQL",
            mask: Some(("note", MaskMethod::Hmac)),
            parse: None,
            expected_selected: false,
            expected_reason: Some("note masked with hmac, whose key must never appear in SQL"),
        },
        SelectedReaderTestCase {
            description: "a parse runs in SQLLoad, which says so",
            mask: None,
            parse: Some("updated"),
            expected_selected: false,
            expected_reason: Some("parse runs on updated"),
        },
    ];
    for test_case in test_cases {
        let (selected, reason) = selected_reader(&test_case)?;
        assert_eq!(
            (selected, reason.as_deref()),
            (test_case.expected_selected, test_case.expected_reason),
            "{}",
            test_case.description
        );
    }
    Ok(())
}

#[test]
fn given_a_files_column_of_only_nulls_when_snowflake_copies_the_files_then_its_pin_needs_no_conversion()
-> Result<(), String> {
    let test_cases = [
        SnowflakeFileTypeTestCase {
            description: "a Parquet column of only NULLs gives no file type, so a pin loads it in place",
            only_nulls: true,
            format: SourceFormat::Parquet,
            expected_file_type: None,
        },
        SnowflakeFileTypeTestCase {
            description: "a column with values keeps the type the files hold",
            only_nulls: false,
            format: SourceFormat::Parquet,
            expected_file_type: Some(ColumnType::Text),
        },
        SnowflakeFileTypeTestCase {
            description: "a JSON key NULL in every sampled value keeps its text, so a pin still converts later values as the reader does",
            only_nulls: true,
            format: SourceFormat::Ndjson,
            expected_file_type: Some(ColumnType::Text),
        },
        SnowflakeFileTypeTestCase {
            description: "a CSV column empty in every sampled line keeps its text, so a pin still converts later values",
            only_nulls: true,
            format: SourceFormat::Csv,
            expected_file_type: Some(ColumnType::Text),
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            snowflake_file_type(&test_case)?,
            test_case.expected_file_type,
            "{}",
            test_case.description
        );
    }
    Ok(())
}

#[test]
fn given_a_file_column_differing_only_in_case_from_a_partition_column_when_making_the_table_then_the_path_replaces_it_unless_earlier_loads_named_both()
 {
    const CONFLICT: &str = "column ORDER_DATE is date in newer files but timestamp in a.parquet, and its pinned type int does not hold both; pin a type that holds both";
    let test_cases = [
        CaseReplacedTestCase {
            description: "a new table has one order_date, from the path",
            numbered: &[],
            replaced_type: Ok(()),
            expected_error: None,
            expected_columns: &["ORDER_ID", "order_date"],
            expected_kept: &[],
            expected_notes: &["ORDER_DATE in the files is replaced by this load's order_date"],
        },
        CaseReplacedTestCase {
            description: "a table earlier loads numbered keeps the files' column beside the path's",
            numbered: &[("order_date", "ORDER_DATE"), ("order_date_1", "order_date")],
            replaced_type: Ok(()),
            expected_error: None,
            expected_columns: &["ORDER_ID", "ORDER_DATE", "order_date"],
            expected_kept: &["ORDER_DATE"],
            expected_notes: &[
                "keeps ORDER_DATE from the files beside this load's order_date, as earlier loads named both; --reload loads only this load's",
            ],
        },
        CaseReplacedTestCase {
            description: "a kept column whose files disagree on its type fails the plan as any such column does, even when pinned",
            numbered: &[("order_date", "ORDER_DATE"), ("order_date_1", "order_date")],
            replaced_type: Err(CONFLICT),
            expected_error: Some(CONFLICT),
            expected_columns: &[],
            expected_kept: &[],
            expected_notes: &[],
        },
        CaseReplacedTestCase {
            description: "a replaced column whose files disagree on its type loads, as the path fills it",
            numbered: &[],
            replaced_type: Err(CONFLICT),
            expected_error: None,
            expected_columns: &["ORDER_ID", "order_date"],
            expected_kept: &[],
            expected_notes: &["ORDER_DATE in the files is replaced by this load's order_date"],
        },
    ];
    for test_case in test_cases {
        let owned = |names: &[&str]| -> Vec<String> {
            names.iter().map(|name| (*name).to_owned()).collect()
        };
        let parts = case_replaced_parts(&test_case);
        let (columns, case) = parts.clone().unwrap_or_default();
        assert_eq!(
            (parts.err().as_deref(), columns, case),
            (
                test_case.expected_error,
                owned(test_case.expected_columns),
                CaseColumns {
                    kept: owned(test_case.expected_kept),
                    notes: owned(test_case.expected_notes),
                },
            ),
            "{}",
            test_case.description
        );
    }
}
