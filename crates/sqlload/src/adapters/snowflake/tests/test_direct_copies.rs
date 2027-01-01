use crate::adapters::snowflake::_helpers::dialect::text_values::snowflake_encoding;
use crate::adapters::snowflake::_helpers::dialect::text_values::{
    csv_value, json_value, pinned_csv_value,
};
use crate::adapters::snowflake::main::copy::_failed_row::failed_row;
use crate::adapters::snowflake::models::CopyValue;
use crate::adapters::snowflake::tests::helpers::{
    EXTERNAL, INTERNAL, called_functions, column, csv_in, direct_sql, many_files, order_columns,
};
use crate::adapters::snowflake::tests::test_types::{
    CopyFrom, CopyFunctionsTestCase, DirectCopiesTestCase, FailedRowTestCase, PinnedOffsetTestCase,
    SnowflakeEncodingTestCase,
};
use crate::column_types::main::arrow_field::arrow_field;
use crate::column_types::main::exact_cast::exact_cast;
use crate::column_types::models::ColumnType;
use crate::files_source::constants::RECORD_COLUMN;
use crate::files_source::main::text_charset::text_charset;
use crate::files_source::models::{
    CsvOptions, FilesEncoding, InPlaceConversion, SourceFormat, StoredRead,
};

/// The functions a `COPY` transformation may call, from Snowflake's list (`user-guide/data-load-transform`), with `LEFT` and `TYPEOF`, which its list leaves out but its `COPY` has run since SQLLoad first loaded files in place. A plain `SELECT` takes others, such as `LOWER`, that fail a `COPY`.
const COPY_FUNCTIONS: [&str; 21] = [
    "CAST",
    "CONVERT_TIMEZONE",
    "GET",
    "IFF",
    "IS_NULL_VALUE",
    "IS_OBJECT",
    "LEFT",
    "NULLIF",
    "PARSE_JSON",
    "REGEXP_SUBSTR",
    "TO_BINARY",
    "TO_NUMBER",
    "TO_VARCHAR",
    "TRIM",
    "TRY_TO_DATE",
    "TRY_TO_DOUBLE",
    "TRY_TO_NUMBER",
    "TRY_TO_TIME",
    "TRY_TO_TIMESTAMP_NTZ",
    "TRY_TO_TIMESTAMP_TZ",
    "TYPEOF",
];

const WHOLE_FILE: CopyValue = CopyValue::File {
    file_type: None,
    stored: StoredRead::Plain,
    short: false,
    conversion: None,
};

const TWO_FILES: &str = "COPY INTO \"ANALYTICS\".\"RAW\".\"SHOP__ORDERS\" (\"ID\", \"NAME\", \"DAY\", \"_SQLLOAD_SOURCE_FILE\", \"_SQLLOAD_SOURCE_VERSION\") FROM (SELECT CAST(GET($1, 'id') AS NUMBER(38,0)), CAST(GET($1, 'name') AS VARCHAR), CASE WHEN METADATA$FILENAME = 'raw/shop/orders/day=2026-11-03/part-0.parquet' THEN CAST('2026-11-03' AS DATE) WHEN METADATA$FILENAME = 'raw/shop/orders/day=2026-11-04/part-0.parquet' THEN CAST('2026-11-04' AS DATE) ELSE NULL END, CASE WHEN METADATA$FILENAME = 'raw/shop/orders/day=2026-11-03/part-0.parquet' THEN 's3://lake/raw/shop/orders/day=2026-11-03/part-0.parquet' WHEN METADATA$FILENAME = 'raw/shop/orders/day=2026-11-04/part-0.parquet' THEN 's3://lake/raw/shop/orders/day=2026-11-04/part-0.parquet' ELSE TO_VARCHAR(TO_NUMBER('sqlload: unexpected staged file ' || METADATA$FILENAME)) END, CASE WHEN METADATA$FILENAME = 'raw/shop/orders/day=2026-11-03/part-0.parquet' THEN 'etag-2026-11-03' WHEN METADATA$FILENAME = 'raw/shop/orders/day=2026-11-04/part-0.parquet' THEN 'etag-2026-11-04' ELSE NULL END FROM @\"ANALYTICS\".\"RAW\".\"_SQLLOAD_STAGE\"/shop/orders/) FILES = ('day=2026-11-03/part-0.parquet', 'day=2026-11-04/part-0.parquet') FILE_FORMAT = (TYPE = PARQUET USE_LOGICAL_TYPE = TRUE BINARY_AS_TEXT = FALSE) ON_ERROR = ABORT_STATEMENT FORCE = TRUE";

#[test]
fn given_files_under_the_stage_when_building_direct_copies_then_values_match_the_rust_reader() {
    let test_cases = [
        DirectCopiesTestCase {
            description: "data columns by name, typed partition values, file name and version per file, FORCE and ABORT",
            files: vec![
                ("day=2026-11-03/part-0.parquet".to_owned(), "2026-11-03"),
                ("day=2026-11-04/part-0.parquet".to_owned(), "2026-11-04"),
            ],
            columns: order_columns(),
            from: EXTERNAL,
            encoding: FilesEncoding::default(),
            header: &[],
            expected_copies: Ok((1, TWO_FILES)),
        },
        DirectCopiesTestCase {
            description: "on an external stage METADATA$FILENAME is the bucket-relative key: the stage's prefix included, no URL",
            files: vec![("part-0.parquet".to_owned(), "2026-11-04")],
            columns: vec![column(
                "_sqlload_source_file",
                ColumnType::Text,
                CopyValue::SourceFile,
            )],
            from: EXTERNAL,
            encoding: FilesEncoding::default(),
            header: &[],
            expected_copies: Ok((
                1,
                "COPY INTO \"ANALYTICS\".\"RAW\".\"SHOP__ORDERS\" (\"_SQLLOAD_SOURCE_FILE\") FROM (SELECT CASE WHEN METADATA$FILENAME = 'raw/shop/orders/part-0.parquet' THEN 's3://lake/raw/shop/orders/part-0.parquet' ELSE TO_VARCHAR(TO_NUMBER('sqlload: unexpected staged file ' || METADATA$FILENAME)) END FROM @\"ANALYTICS\".\"RAW\".\"_SQLLOAD_STAGE\"/shop/orders/)",
            )),
        },
        DirectCopiesTestCase {
            description: "a UTC-marked timestamp pinned as timestamp_ntz is read as its time in UTC, whatever the session's TIMEZONE",
            files: vec![("part-0.parquet".to_owned(), "2026-11-04")],
            columns: vec![column(
                "updated_at",
                ColumnType::TimestampNtz,
                CopyValue::File {
                    file_type: Some(ColumnType::TimestampTz),
                    stored: StoredRead::Plain,
                    short: false,
                    conversion: Some(InPlaceConversion::UtcTimeKept),
                },
            )],
            from: EXTERNAL,
            encoding: FilesEncoding::default(),
            header: &[],
            expected_copies: Ok((
                1,
                "COPY INTO \"ANALYTICS\".\"RAW\".\"SHOP__ORDERS\" (\"UPDATED_AT\") FROM (SELECT CAST(CONVERT_TIMEZONE('UTC', GET($1, 'updated_at')::TIMESTAMP_LTZ(9)) AS TIMESTAMP_NTZ(9)) FROM",
            )),
        },
        DirectCopiesTestCase {
            description: "a timestamp without a time zone declared as date loads as its date, its time part dropped",
            files: vec![("part-0.parquet".to_owned(), "2026-11-04")],
            columns: vec![column(
                "order_date",
                ColumnType::Date,
                CopyValue::File {
                    file_type: Some(ColumnType::TimestampNtz),
                    stored: StoredRead::Nanos,
                    short: false,
                    conversion: Some(InPlaceConversion::TimestampDate),
                },
            )],
            from: EXTERNAL,
            encoding: FilesEncoding::default(),
            header: &[],
            expected_copies: Ok((
                1,
                "COPY INTO \"ANALYTICS\".\"RAW\".\"SHOP__ORDERS\" (\"ORDER_DATE\") FROM (SELECT CAST(GET($1, 'order_date')::TIMESTAMP_NTZ(9) AS DATE) FROM",
            )),
        },
        DirectCopiesTestCase {
            description: "a UTC-marked timestamp declared as date loads as its date in UTC, whatever the session's TIMEZONE",
            files: vec![("part-0.parquet".to_owned(), "2026-11-04")],
            columns: vec![column(
                "order_date",
                ColumnType::Date,
                CopyValue::File {
                    file_type: Some(ColumnType::TimestampTz),
                    stored: StoredRead::Plain,
                    short: false,
                    conversion: Some(InPlaceConversion::TimestampDate),
                },
            )],
            from: EXTERNAL,
            encoding: FilesEncoding::default(),
            header: &[],
            expected_copies: Ok((
                1,
                "COPY INTO \"ANALYTICS\".\"RAW\".\"SHOP__ORDERS\" (\"ORDER_DATE\") FROM (SELECT CAST(CONVERT_TIMEZONE('UTC', GET($1, 'order_date')::TIMESTAMP_LTZ(9)) AS DATE) FROM",
            )),
        },
        DirectCopiesTestCase {
            description: "a timestamp_ntz in the files is cast as it is",
            files: vec![("part-0.parquet".to_owned(), "2026-11-04")],
            columns: vec![column(
                "updated_at",
                ColumnType::TimestampNtz,
                CopyValue::File {
                    file_type: Some(ColumnType::TimestampNtz),
                    stored: StoredRead::Plain,
                    short: false,
                    conversion: None,
                },
            )],
            from: EXTERNAL,
            encoding: FilesEncoding::default(),
            header: &[],
            expected_copies: Ok((
                1,
                "COPY INTO \"ANALYTICS\".\"RAW\".\"SHOP__ORDERS\" (\"UPDATED_AT\") FROM (SELECT CAST(GET($1, 'updated_at') AS TIMESTAMP_NTZ(9)) FROM",
            )),
        },
        DirectCopiesTestCase {
            description: "a timestamp partition is printed in full with its offset",
            files: vec![("hour=x/part-0.parquet".to_owned(), "2026-11-04T10:00:00Z")],
            columns: vec![column("day", ColumnType::TimestampTz, CopyValue::Partition)],
            from: EXTERNAL,
            encoding: FilesEncoding::default(),
            header: &[],
            expected_copies: Ok((
                1,
                "COPY INTO \"ANALYTICS\".\"RAW\".\"SHOP__ORDERS\" (\"DAY\") FROM (SELECT CASE WHEN METADATA$FILENAME = 'raw/shop/orders/hour=x/part-0.parquet' THEN CAST('2026-11-04 10:00:00.000000 +00:00' AS TIMESTAMP_TZ(9)) ELSE NULL END FROM",
            )),
        },
        DirectCopiesTestCase {
            description: "an integer partition keeps the reader's conversion (leading zeros dropped)",
            files: vec![("n=007/part-0.parquet".to_owned(), "007")],
            columns: vec![column("day", ColumnType::Int, CopyValue::Partition)],
            from: EXTERNAL,
            encoding: FilesEncoding::default(),
            header: &[],
            expected_copies: Ok((
                1,
                "COPY INTO \"ANALYTICS\".\"RAW\".\"SHOP__ORDERS\" (\"DAY\") FROM (SELECT CASE WHEN METADATA$FILENAME = 'raw/shop/orders/n=007/part-0.parquet' THEN CAST('7' AS NUMBER(38,0)) ELSE NULL END FROM",
            )),
        },
        DirectCopiesTestCase {
            description: "a partition value the reader cannot convert fails, compat the file",
            files: vec![("day=soon/part-0.parquet".to_owned(), "soon")],
            columns: order_columns(),
            from: EXTERNAL,
            encoding: FilesEncoding::default(),
            header: &[],
            expected_copies: Err(
                "partition column day of day=soon/part-0.parquet: \"soon\" does not convert to date",
            ),
        },
        DirectCopiesTestCase {
            description: "1,001 files take two COPY statements",
            files: many_files(1001, 0),
            columns: order_columns(),
            from: EXTERNAL,
            encoding: FilesEncoding::default(),
            header: &[],
            expected_copies: Ok((2, "COPY INTO \"ANALYTICS\".\"RAW\".\"SHOP__ORDERS\"")),
        },
        DirectCopiesTestCase {
            description: "a batch whose statement would pass 900 KiB is split",
            files: many_files(900, 400),
            columns: order_columns(),
            from: EXTERNAL,
            encoding: FilesEncoding::default(),
            header: &[],
            expected_copies: Ok((4, "COPY INTO \"ANALYTICS\".\"RAW\".\"SHOP__ORDERS\"")),
        },
        DirectCopiesTestCase {
            description: "files copied unchanged to @~ are read under the batch's folder, and matched by the prefix the load gives them",
            files: vec![("day=2026-11-04/part-0.parquet".to_owned(), "2026-11-04")],
            columns: order_columns(),
            from: INTERNAL,
            encoding: FilesEncoding::default(),
            header: &[],
            expected_copies: Ok((
                1,
                "WHEN METADATA$FILENAME = '@~/sqlload/L/00001/day=2026-11-04/part-0.parquet' THEN 's3://lake/other/day=2026-11-04/part-0.parquet' ELSE TO_VARCHAR(TO_NUMBER('sqlload: unexpected staged file ' || METADATA$FILENAME)) END",
            )),
        },
        DirectCopiesTestCase {
            description: "files copied unchanged to @~ are loaded from there",
            files: vec![("day=2026-11-04/part-0.parquet".to_owned(), "2026-11-04")],
            columns: order_columns(),
            from: INTERNAL,
            encoding: FilesEncoding::default(),
            header: &[],
            expected_copies: Ok((
                1,
                "FROM @~/sqlload/L/00001/) FILES = ('day=2026-11-04/part-0.parquet')",
            )),
        },
        DirectCopiesTestCase {
            description: "record shape, ndjson: each record itself, failing on one that is not an object",
            files: vec![("part-0.ndjson".to_owned(), "2026-11-04")],
            columns: vec![column(RECORD_COLUMN, ColumnType::Json, WHOLE_FILE)],
            from: EXTERNAL,
            encoding: FilesEncoding {
                format: SourceFormat::Ndjson,
                record: Some(RECORD_COLUMN.to_owned()),
                ..FilesEncoding::default()
            },
            header: &[],
            expected_copies: Ok((
                1,
                "(\"RECORD\") FROM (SELECT IFF(IS_OBJECT($1), $1, CAST(TO_VARCHAR(TO_NUMBER('sqlload: ' || METADATA$FILENAME || ' row ' || METADATA$FILE_ROW_NUMBER || ': the record is not a JSON object')) AS VARIANT)) FROM",
            )),
        },
        DirectCopiesTestCase {
            description: "record shape, csv: each line an array of its fields as strings, a NULL value as JSON null, a line with another number of fields failing",
            files: vec![("part-0.csv".to_owned(), "2026-11-04")],
            columns: vec![column(RECORD_COLUMN, ColumnType::Json, WHOLE_FILE)],
            from: EXTERNAL,
            encoding: FilesEncoding {
                format: SourceFormat::Csv,
                csv: CsvOptions {
                    null_values: vec!["NA".to_owned()],
                    ..CsvOptions::default()
                },
                record: Some(RECORD_COLUMN.to_owned()),
                ..FilesEncoding::default()
            },
            header: &["column_1", "column_2"],
            expected_copies: Ok((
                1,
                "(SELECT IFF($2 IS NULL OR $3 IS NOT NULL, CAST(TO_VARCHAR(TO_NUMBER('sqlload: a line does not have 2 fields, as the file''s first line does')) AS VARIANT), ARRAY_CONSTRUCT(COALESCE(TO_VARIANT(NULLIF($1, 'NA')), PARSE_JSON('null')), COALESCE(TO_VARIANT(NULLIF($2, 'NA')), PARSE_JSON('null')))) FROM",
            )),
        },
        DirectCopiesTestCase {
            description: "record shape, parquet: each row an object of its file's columns, a NULL kept as null where Snowflake's own row leaves it out",
            files: vec![("part-0.parquet".to_owned(), "2026-11-04")],
            columns: vec![column(RECORD_COLUMN, ColumnType::Json, WHOLE_FILE)],
            from: EXTERNAL,
            encoding: FilesEncoding {
                format: SourceFormat::Parquet,
                record: Some(RECORD_COLUMN.to_owned()),
                ..FilesEncoding::default()
            },
            header: &["id", "it's"],
            expected_copies: Ok((
                1,
                "(\"RECORD\") FROM (SELECT OBJECT_CONSTRUCT_KEEP_NULL('id', GET($1, 'id'), 'it''s', GET($1, 'it''s')) FROM",
            )),
        },
        DirectCopiesTestCase {
            description: "csv in cp1252 with two lines before the header: Snowflake decodes WINDOWS1252 and skips the two lines and the header",
            files: vec![("part-0.csv".to_owned(), "2026-11-04")],
            columns: vec![column(RECORD_COLUMN, ColumnType::Json, WHOLE_FILE)],
            from: EXTERNAL,
            encoding: csv_in("cp1252", true, 2),
            header: &["column_1"],
            expected_copies: Ok((
                1,
                "SKIP_HEADER = 3 NULL_IF = () EMPTY_FIELD_AS_NULL = FALSE COMPRESSION = AUTO ENCODING = 'WINDOWS1252')",
            )),
        },
        DirectCopiesTestCase {
            description: "csv in latin-1 without a header, one line skipped: ISO88591, and only that line skipped",
            files: vec![("part-0.csv".to_owned(), "2026-11-04")],
            columns: vec![column(RECORD_COLUMN, ColumnType::Json, WHOLE_FILE)],
            from: EXTERNAL,
            encoding: csv_in("latin-1", false, 1),
            header: &["column_1"],
            expected_copies: Ok((
                1,
                "SKIP_HEADER = 1 NULL_IF = () EMPTY_FIELD_AS_NULL = FALSE COMPRESSION = AUTO ENCODING = 'ISO88591')",
            )),
        },
        DirectCopiesTestCase {
            description: "a CSV column pinned as int converts as the reader's integer parse does (surrounding spaces, a sign, leading zeros), and fails naming the column on text it would refuse, such as 1.5, which a cast would round",
            files: vec![("orders.csv".to_owned(), "2026-11-04")],
            columns: vec![column(
                "code",
                ColumnType::Int,
                CopyValue::File {
                    file_type: Some(ColumnType::Text),
                    stored: StoredRead::Plain,
                    short: false,
                    conversion: None,
                },
            )],
            from: EXTERNAL,
            encoding: FilesEncoding {
                format: SourceFormat::Csv,
                ..FilesEncoding::default()
            },
            header: &["code"],
            expected_copies: Ok((
                1,
                r#"FROM (SELECT IFF(NULLIF($1, '') IS NULL OR (REGEXP_SUBSTR(TRIM(NULLIF($1, ''), ' \t\r\n\f'), '^[+-]?[0-9]+$') IS NOT NULL AND TRY_TO_NUMBER(TRIM(NULLIF($1, ''), ' \t\r\n\f')) BETWEEN -9223372036854775808 AND 9223372036854775807), CAST(TRIM(NULLIF($1, ''), ' \t\r\n\f') AS NUMBER(38,0)), CAST(TO_VARCHAR(TO_NUMBER('sqlload: ' || 'code: ' || LEFT(TO_VARCHAR(NULLIF($1, '')), 80) || ' does not convert to int, the type pinned for code in columns')) AS NUMBER(38,0))) FROM"#,
            )),
        },
        DirectCopiesTestCase {
            description: "a CSV column pinned as bool takes the reader's texts, a prefix of true, false, yes or no among them, ignoring case and spaces",
            files: vec![("orders.csv".to_owned(), "2026-11-04")],
            columns: vec![column(
                "paid",
                ColumnType::Bool,
                CopyValue::File {
                    file_type: Some(ColumnType::Text),
                    stored: StoredRead::Plain,
                    short: false,
                    conversion: None,
                },
            )],
            from: EXTERNAL,
            encoding: FilesEncoding {
                format: SourceFormat::Csv,
                ..FilesEncoding::default()
            },
            header: &["paid"],
            expected_copies: Ok((
                1,
                r#"FROM (SELECT IFF(NULLIF($1, '') IS NULL OR (REGEXP_SUBSTR(TRIM(NULLIF($1, ''), ' \t\r\n\f'), '^(t|tr|tru|true|y|ye|yes|on|1|f|fa|fal|fals|false|n|no|of|off|0)$', 1, 1, 'i') IS NOT NULL), CASE WHEN REGEXP_SUBSTR(TRIM(NULLIF($1, ''), ' \t\r\n\f'), '^(t|tr|tru|true|y|ye|yes|on|1)$', 1, 1, 'i') IS NOT NULL THEN TRUE WHEN REGEXP_SUBSTR(TRIM(NULLIF($1, ''), ' \t\r\n\f'), '^(f|fa|fal|fals|false|n|no|of|off|0)$', 1, 1, 'i') IS NOT NULL THEN FALSE END"#,
            )),
        },
        DirectCopiesTestCase {
            description: "a CSV column pinned as text loads the field exactly as written, leading zeros kept, whatever sampling guessed",
            files: vec![("orders.csv".to_owned(), "2026-11-04")],
            columns: vec![column(
                "code",
                ColumnType::Text,
                CopyValue::File {
                    file_type: Some(ColumnType::Int),
                    stored: StoredRead::Plain,
                    short: false,
                    conversion: None,
                },
            )],
            from: EXTERNAL,
            encoding: FilesEncoding {
                format: SourceFormat::Csv,
                ..FilesEncoding::default()
            },
            header: &["code"],
            expected_copies: Ok((1, r#"FROM (SELECT NULLIF($1, '') FROM"#)),
        },
        DirectCopiesTestCase {
            description: "a folder holding a space is read from a quoted stage path, and its files named as they are",
            files: vec![("New York/a.parquet".to_owned(), "2026-11-04")],
            columns: vec![column(
                "_sqlload_source_file",
                ColumnType::Text,
                CopyValue::SourceFile,
            )],
            from: EXTERNAL,
            encoding: FilesEncoding::default(),
            header: &[],
            expected_copies: Ok((
                1,
                "WHEN METADATA$FILENAME = 'raw/shop/orders/New York/a.parquet' THEN 's3://lake/raw/shop/orders/New York/a.parquet'",
            )),
        },
        DirectCopiesTestCase {
            description: "a source folder holding a space is read from a quoted stage path",
            files: vec![("a.parquet".to_owned(), "2026-11-04")],
            columns: order_columns(),
            from: CopyFrom {
                source: "raw/New York/",
                stage: "@\"ANALYTICS\".\"RAW\".\"_SQLLOAD_STAGE\"",
                folder: "New York/",
                filename_prefix: "raw/New York/",
            },
            encoding: FilesEncoding::default(),
            header: &[],
            expected_copies: Ok((
                1,
                r#"FROM '@"ANALYTICS"."RAW"."_SQLLOAD_STAGE"/New York/') FILES = ('a.parquet')"#,
            )),
        },
        DirectCopiesTestCase {
            description: "csv in utf-8 under another label leaves ENCODING to its UTF8 default",
            files: vec![("part-0.csv".to_owned(), "2026-11-04")],
            columns: vec![column(RECORD_COLUMN, ColumnType::Json, WHOLE_FILE)],
            from: EXTERNAL,
            encoding: csv_in("UTF8", true, 0),
            header: &["column_1"],
            expected_copies: Ok((
                1,
                "SKIP_HEADER = 1 NULL_IF = () EMPTY_FIELD_AS_NULL = FALSE COMPRESSION = AUTO)",
            )),
        },
    ];
    for test_case in test_cases {
        let copies = direct_sql(
            &test_case.files,
            &test_case.columns,
            &test_case.from,
            (&test_case.encoding, test_case.header),
        );
        let (count, first) = copies.clone().unwrap_or_default();
        let (expected_count, expected_start) = test_case.expected_copies.unwrap_or_default();
        assert_eq!(count, expected_count, "{}", test_case.description);
        assert!(
            first.contains(expected_start),
            "{}: {first}",
            test_case.description
        );
        assert!(
            copies
                .err()
                .unwrap_or_default()
                .contains(test_case.expected_copies.err().unwrap_or_default()),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_csv_encoding_when_choosing_snowflakes_then_only_charsets_decoded_alike_map() {
    let test_cases = [
        SnowflakeEncodingTestCase {
            description: "utf-8 is Snowflake's default",
            label: "utf-8",
            expected_encoding: Some("UTF8"),
        },
        SnowflakeEncodingTestCase {
            description: "cp1252 is windows-1252",
            label: "cp1252",
            expected_encoding: Some("WINDOWS1252"),
        },
        SnowflakeEncodingTestCase {
            description: "windows-1250",
            label: "windows-1250",
            expected_encoding: Some("WINDOWS1250"),
        },
        SnowflakeEncodingTestCase {
            description: "latin-1 reads byte for byte, as ISO88591 does",
            label: "latin-1",
            expected_encoding: Some("ISO88591"),
        },
        SnowflakeEncodingTestCase {
            description: "ISO-8859-1 is latin-1",
            label: "ISO-8859-1",
            expected_encoding: Some("ISO88591"),
        },
        SnowflakeEncodingTestCase {
            description: "iso88591, Snowflake's own spelling, is latin-1",
            label: "iso88591",
            expected_encoding: Some("ISO88591"),
        },
        SnowflakeEncodingTestCase {
            description: "iso-8859-9 decodes as windows-1254",
            label: "iso-8859-9",
            expected_encoding: Some("WINDOWS1254"),
        },
        SnowflakeEncodingTestCase {
            description: "iso-8859-15",
            label: "iso-8859-15",
            expected_encoding: Some("ISO885915"),
        },
        SnowflakeEncodingTestCase {
            description: "koi8-r",
            label: "koi8-r",
            expected_encoding: Some("KOI8R"),
        },
        SnowflakeEncodingTestCase {
            description: "utf-16le",
            label: "utf-16le",
            expected_encoding: Some("UTF16LE"),
        },
        SnowflakeEncodingTestCase {
            description: "Snowflake has no ASCII",
            label: "ascii",
            expected_encoding: None,
        },
        SnowflakeEncodingTestCase {
            description: "shift_jis is not mapped",
            label: "shift_jis",
            expected_encoding: None,
        },
        SnowflakeEncodingTestCase {
            description: "gb18030 is not mapped",
            label: "gb18030",
            expected_encoding: None,
        },
        SnowflakeEncodingTestCase {
            description: "an unknown label",
            label: "klingon",
            expected_encoding: None,
        },
    ];
    for test_case in test_cases {
        let encoding = text_charset(test_case.label).map(snowflake_encoding);
        assert_eq!(
            encoding.unwrap_or_default(),
            test_case.expected_encoding,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_csv_or_json_column_of_any_type_when_snowflake_copies_it_then_it_calls_only_functions_a_copy_can()
-> Result<(), String> {
    let test_cases = [
        CopyFunctionsTestCase {
            description: "bool",
            column_type: ColumnType::Bool,
            expected_unlisted: &[],
        },
        CopyFunctionsTestCase {
            description: "smallint",
            column_type: ColumnType::SmallInt,
            expected_unlisted: &[],
        },
        CopyFunctionsTestCase {
            description: "int32",
            column_type: ColumnType::Int32,
            expected_unlisted: &[],
        },
        CopyFunctionsTestCase {
            description: "int",
            column_type: ColumnType::Int,
            expected_unlisted: &[],
        },
        CopyFunctionsTestCase {
            description: "float",
            column_type: ColumnType::Float,
            expected_unlisted: &[],
        },
        CopyFunctionsTestCase {
            description: "decimal",
            column_type: ColumnType::Decimal {
                precision: 10,
                scale: 2,
            },
            expected_unlisted: &[],
        },
        CopyFunctionsTestCase {
            description: "date",
            column_type: ColumnType::Date,
            expected_unlisted: &[],
        },
        CopyFunctionsTestCase {
            description: "time",
            column_type: ColumnType::Time,
            expected_unlisted: &[],
        },
        CopyFunctionsTestCase {
            description: "timestamp_ntz",
            column_type: ColumnType::TimestampNtz,
            expected_unlisted: &[],
        },
        CopyFunctionsTestCase {
            description: "timestamp_tz",
            column_type: ColumnType::TimestampTz,
            expected_unlisted: &[],
        },
        CopyFunctionsTestCase {
            description: "text",
            column_type: ColumnType::Text,
            expected_unlisted: &[],
        },
        CopyFunctionsTestCase {
            description: "json",
            column_type: ColumnType::Json,
            expected_unlisted: &[],
        },
        CopyFunctionsTestCase {
            description: "binary",
            column_type: ColumnType::Binary,
            expected_unlisted: &[],
        },
    ];
    assert_eq!(
        called_functions("LOWER(TRIM($1, ' (')) || CAST(x AS NUMBER(38,0)) IN ('a(')")?,
        ["CAST", "LOWER", "TRIM"]
    );
    for test_case in test_cases {
        let column_type = &test_case.column_type;
        let expressions = [
            pinned_csv_value(("paid", "$1"), (column_type, "T")),
            csv_value(("paid", "$1"), (column_type, "T"), true),
            csv_value(("paid", "$1"), (column_type, "T"), false),
            json_value(("paid", "GET($1, 'paid')"), (column_type, "T"), true),
            json_value(("paid", "GET($1, 'paid')"), (column_type, "T"), false),
        ];
        let mut unlisted: Vec<String> = Vec::new();
        for sql in &expressions {
            unlisted.extend(called_functions(sql)?);
        }
        unlisted.retain(|function| !COPY_FUNCTIONS.contains(&function.as_str()));
        assert_eq!(
            unlisted, test_case.expected_unlisted,
            "{}",
            test_case.description
        );
    }
    Ok(())
}

#[test]
fn given_a_csv_timestamp_pinned_as_timestamp_tz_when_snowflake_copies_it_then_it_accepts_the_offsets_sqlloads_reader_parses()
-> Result<(), String> {
    let test_cases = [
        PinnedOffsetTestCase {
            description: "hours and minutes with a colon",
            value: "2026-01-02 03:04:05.123456+00:00",
            expected_parsed: true,
        },
        PinnedOffsetTestCase {
            description: "Z",
            value: "2026-01-02T03:04:05Z",
            expected_parsed: true,
        },
        PinnedOffsetTestCase {
            description: "no offset, read in UTC",
            value: "2026-01-02 03:04:05",
            expected_parsed: true,
        },
        PinnedOffsetTestCase {
            description: "hours only, as Postgres writes a whole-hour offset",
            value: "2026-01-02 03:04:05+00",
            expected_parsed: true,
        },
        PinnedOffsetTestCase {
            description: "hours only after a fraction",
            value: "2026-01-02 03:04:05.123456+00",
            expected_parsed: true,
        },
        PinnedOffsetTestCase {
            description: "hours and minutes without a colon",
            value: "2026-01-02 03:04:05+0000",
            expected_parsed: true,
        },
        PinnedOffsetTestCase {
            description: "a negative hour",
            value: "2026-01-02 03:04:05-05",
            expected_parsed: true,
        },
        PinnedOffsetTestCase {
            description: "a half hour",
            value: "2026-01-02 03:04:05+05:30",
            expected_parsed: true,
        },
        PinnedOffsetTestCase {
            description: "a negative half hour without a colon",
            value: "2026-01-02 03:04:05-0930",
            expected_parsed: true,
        },
        PinnedOffsetTestCase {
            description: "the largest offset under a day",
            value: "2026-01-02 03:04:05+23:59",
            expected_parsed: true,
        },
        PinnedOffsetTestCase {
            description: "minutes past 59, which the reader adds to the hours",
            value: "2026-01-02 03:04:05+05:75",
            expected_parsed: true,
        },
        PinnedOffsetTestCase {
            description: "24 hours, which Snowflake would take",
            value: "2026-01-02 03:04:05+24",
            expected_parsed: false,
        },
        PinnedOffsetTestCase {
            description: "23 hours 60, a whole day",
            value: "2026-01-02 03:04:05+23:60",
            expected_parsed: false,
        },
        PinnedOffsetTestCase {
            description: "a single digit of hours",
            value: "2026-01-02 03:04:05+5",
            expected_parsed: false,
        },
        PinnedOffsetTestCase {
            description: "three digits of offset",
            value: "2026-01-02 03:04:05+053",
            expected_parsed: false,
        },
    ];
    let sql = pinned_csv_value(("ts", "$1"), (&ColumnType::TimestampTz, "T"));
    let start = sql.find("'^").ok_or("no anchored pattern")? + 2;
    let end = start + sql[start..].find("$'").ok_or("no pattern end")?;
    let pattern =
        regex::Regex::new(&format!("^{}$", &sql[start..end])).map_err(|error| error.to_string())?;
    let field = arrow_field("ts", &ColumnType::TimestampTz).ok_or("no arrow field")?;
    for test_case in test_cases {
        let text: arrow_array::ArrayRef =
            std::sync::Arc::new(arrow_array::StringArray::from(vec![test_case.value]));
        let parsed = exact_cast(&text, field.data_type()).is_ok();
        assert_eq!(
            (parsed, pattern.is_match(test_case.value)),
            (test_case.expected_parsed, test_case.expected_parsed),
            "{}: {} (reader, pattern)",
            test_case.description,
            test_case.value
        );
    }
    Ok(())
}

#[test]
fn given_a_copy_error_when_finding_the_row_it_stopped_at_then_only_one_showing_a_metadata_placeholder_names_one()
 {
    let test_cases = [
        FailedRowTestCase {
            description: "Snowflake's error for a COPY reading metadata columns, as seen live",
            message: "unexpected response: 100038 (22018): 01c9662e: Numeric value '$METADATA$kFileRowNumber' is not recognized\n  File 'bad/int/1.csv', line 4, character 1\n  Row 3, column $METADATA$kFileRowNumber\n  If you would like to continue loading when an error is encountered, use other values such as 'SKIP_FILE' or 'CONTINUE' for the ON_ERROR option.",
            expected_row: Some(("bad/int/1.csv", 4, 3)),
        },
        FailedRowTestCase {
            description: "a file name holding a space and a quote, on line 12",
            message: "100040 (22007): Date '$METADATA$kFilename' is not recognized\n  File 'new york/it's.csv', line 12, character 1\n  Row 11, column $METADATA$kFilename",
            expected_row: Some(("new york/it's.csv", 12, 11)),
        },
        FailedRowTestCase {
            description: "an error showing the value itself needs no second read",
            message: "100038 (22018): Numeric value 'sqlload: v: 1.5 does not convert to int' is not recognized\n  File 'bad/int/1.csv', line 4, character 0\n  Row 3, column \"X1\"[\"V\":1]",
            expected_row: None,
        },
        FailedRowTestCase {
            description: "a placeholder without a file and line names no row",
            message: "100038 (22018): Numeric value '$METADATA$kFilename' is not recognized",
            expected_row: None,
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            failed_row(test_case.message).map(|row| (row.file, row.line, row.row)),
            test_case
                .expected_row
                .map(|(file, line, row)| (file.to_owned(), line, row)),
            "{}",
            test_case.description
        );
    }
}
