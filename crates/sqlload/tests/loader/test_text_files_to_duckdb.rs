use sqlload_testkit::seaweedfs::main::create_bucket::create_bucket;
use sqlload_testkit::seaweedfs::main::start_seaweedfs::start_seaweedfs;

use crate::helpers::{
    after_sample, codes_after_sample, duckdb_text, gzip, local_store, plain, run_async,
    run_sqlload, run_text_files_scenario, seaweedfs_store, two_scores_parquet, words, zstd,
};
use crate::merge_helpers::{load_step, run_merge_case, widening_steps};
use crate::test_types::{FilesMergeTestCase, MergeFile, MergeStep};
use crate::test_types::{
    FilesSettingsChangeTestCase, PipedOutputTestCase, TargetSettingsFilesTestCase, TextFile,
    TextFilesRun, TextFilesScenarioTestCase,
};

const NDJSON_MERGE: &str =
    "format = \"ndjson\"\nwrite_strategy = \"merge\"\nunique_key = [\"id\"]\n";

const FLATTENED_MERGE: &str = "format = \"ndjson\"\nwrite_strategy = \"merge\"\nunique_key = [\"id\"]\n[sources.scores.tables.scores]\nflatten = \"all\"\n";

const XML_MERGE: &str = "format = \"xml\"\nxml = { record_path = \"orders/order\" }\nwrite_strategy = \"merge\"\nunique_key = [\"id\"]\n";

/// Every row as `id:v:discount` (`order__discount` when `order` flattens), a NULL as `NULL`.
const DISCOUNT_CHECK: &str = "SELECT string_agg(CAST(id AS VARCHAR) || ':' || v || ':' || COALESCE(CAST(discount AS VARCHAR), 'NULL'), ',' ORDER BY id) FROM raw.scores";

const ORDER_DISCOUNT_CHECK: &str = "SELECT string_agg(CAST(id AS VARCHAR) || ':' || v || ':' || COALESCE(CAST(order__discount AS VARCHAR), 'NULL'), ',' ORDER BY id) FROM raw.scores";

/// January's NDJSON orders: 1001 with an `order` object holding a discount.
const JANUARY_NDJSON: MergeFile = MergeFile {
    key: "jan.ndjson",
    contents: "{\"id\":1001,\"v\":\"new\",\"order\":{\"discount\":5}}\n",
    modified_secs: 1_000,
};

/// January's XML orders: 1001 with a discount.
const JANUARY_XML: MergeFile = MergeFile {
    key: "jan.xml",
    contents: "<orders><order><id>1001</id><v>new</v><discount>5</discount></order></orders>",
    modified_secs: 1_000,
};

const NESTED_NULL: &[MergeStep] = &[
    load_step(&[JANUARY_NDJSON], "", ""),
    load_step(
        &[MergeFile {
            key: "feb.ndjson",
            contents: "{\"id\":1001,\"v\":\"shipped\",\"order\":{\"discount\":null}}\n",
            modified_secs: 2_000,
        }],
        "",
        "",
    ),
];

const NULL_OBJECT: &[MergeStep] = &[
    load_step(&[JANUARY_NDJSON], "", ""),
    load_step(
        &[MergeFile {
            key: "feb.ndjson",
            contents: "{\"id\":1001,\"v\":\"shipped\",\"order\":null}\n",
            modified_secs: 2_000,
        }],
        "",
        "",
    ),
];

const NO_ORDER: &[MergeStep] = &[
    load_step(&[JANUARY_NDJSON], "", ""),
    load_step(
        &[MergeFile {
            key: "feb.ndjson",
            contents: "{\"id\":1001,\"v\":\"shipped\"}\n",
            modified_secs: 2_000,
        }],
        "",
        "",
    ),
];

const EMPTY_ELEMENT: &[MergeStep] = &[
    load_step(&[JANUARY_XML], "", ""),
    load_step(
        &[MergeFile {
            key: "feb.xml",
            contents: "<orders><order><id>1001</id><v>shipped</v><discount/></order></orders>",
            modified_secs: 2_000,
        }],
        "",
        "",
    ),
];

const NO_ELEMENT: &[MergeStep] = &[
    load_step(&[JANUARY_XML], "", ""),
    load_step(
        &[MergeFile {
            key: "feb.xml",
            contents: "<orders><order><id>1001</id><v>shipped</v></order></orders>",
            modified_secs: 2_000,
        }],
        "",
        "",
    ),
];

const EVENTS_NOV_3: TextFile = TextFile {
    key: "day=2026-11-03/part-0.ndjson.gz",
    contents: concat!(
        r#"{"id":1,"amount":1.5,"meta":{"tags":["a"],"n":1}}"#,
        "\n",
        r#"{"id":2,"amount":2,"meta":null}"#,
        "\n"
    ),
    encode: gzip,
};

/// A newer file adds `extra`.
const EVENTS_NOV_4: TextFile = TextFile {
    key: "day=2026-11-04/part-0.ndjson.gz",
    contents: concat!(
        r#"{"id":3,"amount":3.25,"meta":{"tags":["b"]},"extra":"x"}"#,
        "\n"
    ),
    encode: gzip,
};

const NDJSON_SETTINGS: &str = "format = \"ndjson\"\nwrite_strategy = \"append\"\npartition_columns = { day = \"date\" }\n[sources.scores.tables.scores]\ncolumns = { amount = \"decimal(10,2)\" }\n";

const NDJSON_RUNS: &[TextFilesRun] = &[
    TextFilesRun {
        files: &[EVENTS_NOV_3],
        expected_error: "",
        expected_plan: "",
    },
    TextFilesRun {
        files: &[EVENTS_NOV_4],
        expected_error: "",
        expected_plan: "",
    },
];

/// Rows, rows with `extra`, newest partition, the pinned decimal's sum, a value inside the nested JSON, and the JSON column's type.
const NDJSON_CHECK: &str = "SELECT count(*) || ',' || count(extra) || ',' || max(day) || ',' || sum(amount) || ',' || string_agg(json_extract_string(meta, '$.tags[0]'), '|' ORDER BY id) || ',' || (SELECT typeof(meta) FROM raw.scores LIMIT 1) FROM raw.scores";

const SCORES_NOV_3: TextFile = TextFile {
    key: "day=2026-11-03/part-0.csv.zst",
    contents: "id,name,seen_at\n1,a,2026-11-03T10:00:00Z\n2,\"b, c\",2026-11-03T11:00:00Z\n",
    encode: zstd,
};

/// A newer file reorders the columns and adds `score`.
const SCORES_NOV_4: TextFile = TextFile {
    key: "day=2026-11-04/part-0.csv.zst",
    contents: "seen_at,id,name,score\n2026-11-04T09:00:00+01:00,3,d,7\n",
    encode: zstd,
};

const CSV_SETTINGS: &str = "format = \"csv\"\nwrite_strategy = \"append\"\npartition_columns = { day = \"date\" }\n[sources.scores.tables.scores]\ncolumns = { id = \"text\" }\n";

const CSV_RUNS: &[TextFilesRun] = &[
    TextFilesRun {
        files: &[SCORES_NOV_3],
        expected_error: "",
        expected_plan: "",
    },
    TextFilesRun {
        files: &[SCORES_NOV_4],
        expected_error: "",
        expected_plan: "",
    },
];

/// Rows, names in id order (the quoted delimiter kept), the newest timestamp as epoch seconds, the added column's sum, newest partition, and the pinned column's type.
const CSV_CHECK: &str = "SELECT count(*) || ',' || string_agg(name, '|' ORDER BY id) || ',' || CAST(epoch(max(seen_at)) AS BIGINT) || ',' || sum(score) || ',' || max(day) || ',' || (SELECT typeof(id) FROM raw.scores LIMIT 1) FROM raw.scores";

/// Two pipe-delimited exports sharing key 2, and a file the pattern leaves out.
const PATTERN_FILES: &[TextFile] = &[
    TextFile {
        key: "file_1.txt",
        contents: "id|v\n1|a\n2|b\n",
        encode: plain,
    },
    TextFile {
        key: "file_2.txt",
        contents: "id|v\n2|B\n3|c\n",
        encode: plain,
    },
    TextFile {
        key: "other.txt",
        contents: "not|an|export\n",
        encode: plain,
    },
];

pub(crate) const PATTERN_SETTINGS: &str = "format = \"csv\"\ncsv = { delimiter = \"|\" }\npattern = \"file_*.txt\"\nwrite_strategy = \"merge\"\nunique_key = [\"id\"]\norder = \"path\"\n";

pub(crate) const PATTERN_RUNS: &[TextFilesRun] = &[TextFilesRun {
    files: PATTERN_FILES,
    expected_error: "",
    expected_plan: "2 new of 2 matching file_*.txt, 1 other file ignored",
}];

/// Each row's key, value and the name of the file it came from.
pub(crate) const PATTERN_CHECK: &str = "SELECT string_agg(id || v || '@' || regexp_extract(_sqlload_source_file, '[^/]+$'), ',' ORDER BY id) FROM raw.scores";

pub(crate) const PATTERN_RESULT: &str = "1a@file_1.txt,2B@file_2.txt,3c@file_2.txt";

/// `code,amount` rows: 10,000 sampled ones with numeric codes, then an alphanumeric code and one with leading zeros.
const CODES_AFTER_SAMPLE: TextFile = TextFile {
    key: "part-0.csv",
    contents: "16ZN102RSC,2.25\n00123,1.25\n",
    encode: codes_after_sample,
};

/// The table's columns, each record in load order, and the record column's type.
const RECORD_CHECK: &str = "SELECT (SELECT string_agg(column_name, ',' ORDER BY ordinal_position) FROM information_schema.columns WHERE table_name = 'scores') || '|' || string_agg(day || ' ' || CAST(record AS VARCHAR), '|' ORDER BY day, _sqlload_source_row) || '|' || (SELECT typeof(record) FROM raw.scores LIMIT 1) FROM raw.scores";

/// The table's columns and each line in load order.
const LINE_CHECK: &str = "SELECT (SELECT string_agg(column_name, ',' ORDER BY ordinal_position) FROM information_schema.columns WHERE table_name = 'scores') || '|' || string_agg(CAST(line AS VARCHAR), '|' ORDER BY day, _sqlload_source_row) FROM raw.scores";

/// A key the 10,000 sampled lines never have.
const LATE_KEY: TextFile = TextFile {
    key: "part-0.ndjson.gz",
    contents: "{\"id\":10000,\"coupon_code\":\"x\"}\n",
    encode: after_sample,
};

/// One record with an `email` key.
const EMAIL: TextFile = TextFile {
    key: "part-0.ndjson",
    contents: "{\"id\":1,\"email\":\"a@example.com\"}\n",
    encode: plain,
};

/// `0` rows.
const NO_ROWS: &str = "SELECT CAST(count(*) AS VARCHAR) FROM raw.scores";
const PINNED_TIMESTAMPS: &str = "format = \"csv\"\nwrite_strategy = \"append\"\n[sources.scores.tables.scores]\ncolumns = { ts = \"timestamp_tz\" }\n";

/// `0` while the table was never created.
const NO_TABLE: &str =
    "SELECT CAST(count(*) AS VARCHAR) FROM information_schema.tables WHERE table_name = 'scores'";

/// Two NDJSON rows with no `coupon`.
const TWO_ROWS_NDJSON: TextFile = TextFile {
    key: "part-0.ndjson",
    contents: "{\"id\":1}\n{\"id\":2}\n",
    encode: plain,
};

/// The same two rows as Parquet.
const TWO_ROWS_PARQUET: TextFile = TextFile {
    key: "part-0.parquet",
    contents: "",
    encode: two_scores_parquet,
};

/// Rows, rows with a `coupon`, and the `coupon` column's type.
const MISSING_COUPON_CHECK: &str = "SELECT count(*) || ',' || count(coupon) || ',' || (SELECT data_type FROM information_schema.columns WHERE table_name = 'scores' AND column_name = 'coupon') FROM raw.scores";

const MISSING_COUPON_WARNING: &str =
    "declared column coupon is in none of the sampled files, so rows without it load as NULL";

const MISSING_COUPON_FAILURE: &str =
    "declared column coupon is in none of the sampled files and on_schema_change = \"fail\"";

/// One run of two rows without `coupon`, whose plan warns of it.
const NDJSON_WARNED: &[TextFilesRun] = &[TextFilesRun {
    files: &[TWO_ROWS_NDJSON],
    expected_error: "",
    expected_plan: MISSING_COUPON_WARNING,
}];

/// One run of two rows without `coupon`, whose plan and load fail of it.
const NDJSON_FAILED: &[TextFilesRun] = &[TextFilesRun {
    files: &[TWO_ROWS_NDJSON],
    expected_error: MISSING_COUPON_FAILURE,
    expected_plan: MISSING_COUPON_FAILURE,
}];

const PARQUET_WARNED: &[TextFilesRun] = &[TextFilesRun {
    files: &[TWO_ROWS_PARQUET],
    expected_error: "",
    expected_plan: MISSING_COUPON_WARNING,
}];

const PARQUET_FAILED: &[TextFilesRun] = &[TextFilesRun {
    files: &[TWO_ROWS_PARQUET],
    expected_error: MISSING_COUPON_FAILURE,
    expected_plan: MISSING_COUPON_FAILURE,
}];

/// P01 and P02 load, then a file of P00, below the range, arrives.
const LATE_PARTITION: &[MergeStep] = &[
    load_step(
        &[
            MergeFile {
                key: "P01/a.csv",
                contents: "le_version,line,amount\nP01,A,1\n",
                modified_secs: 1_000,
            },
            MergeFile {
                key: "P02/a.csv",
                contents: "le_version,line,amount\nP02,A,10\n",
                modified_secs: 2_000,
            },
        ],
        "",
        "",
    ),
    load_step(
        &[MergeFile {
            key: "P00/a.csv",
            contents: "le_version,line,amount\nP00,Z,9\n",
            modified_secs: 3_000,
        }],
        "",
        "result: new files below this load's range, which starts at P02, were not loaded (1): drop/P00/a.csv. The table holds no rows of them, so they arrived late or their rows were deleted; to load them, run with --start-cursor P00",
    ),
];

#[test]
fn given_json_and_csv_files_when_loading_into_duckdb_then_rows_partitions_and_json_load()
-> Result<(), String> {
    let test_cases = [
        TextFilesScenarioTestCase {
            description: "gzip NDJSON from a directory: partitions, a pinned decimal, nested JSON, and a column added by a newer file",
            store: local_store,
            settings: NDJSON_SETTINGS,
            runs: NDJSON_RUNS,
            check_query: NDJSON_CHECK,
            expected_result: "3,1,2026-11-04,6.75,a|b,JSON",
        },
        TextFilesScenarioTestCase {
            description: "gzip NDJSON from S3 behaves the same",
            store: seaweedfs_store,
            settings: NDJSON_SETTINGS,
            runs: NDJSON_RUNS,
            check_query: NDJSON_CHECK,
            expected_result: "3,1,2026-11-04,6.75,a|b,JSON",
        },
        TextFilesScenarioTestCase {
            description: "zstd CSV from S3: partitions, a pinned text column, timestamps with offsets, and headers that change between files",
            store: seaweedfs_store,
            settings: CSV_SETTINGS,
            runs: CSV_RUNS,
            check_query: CSV_CHECK,
            expected_result: "3,a|b, c|d,1793779200,7,2026-11-04,VARCHAR",
        },
        TextFilesScenarioTestCase {
            description: "zstd CSV from a directory behaves the same",
            store: local_store,
            settings: CSV_SETTINGS,
            runs: CSV_RUNS,
            check_query: CSV_CHECK,
            expected_result: "3,a|b, c|d,1793779200,7,2026-11-04,VARCHAR",
        },
        TextFilesScenarioTestCase {
            description: "pattern picks pipe-delimited .txt files beside another, merged on their key, each row naming its file",
            store: local_store,
            settings: PATTERN_SETTINGS,
            runs: PATTERN_RUNS,
            check_query: PATTERN_CHECK,
            expected_result: PATTERN_RESULT,
        },
        TextFilesScenarioTestCase {
            description: "pattern on S3 behaves the same",
            store: seaweedfs_store,
            settings: PATTERN_SETTINGS,
            runs: PATTERN_RUNS,
            check_query: PATTERN_CHECK,
            expected_result: PATTERN_RESULT,
        },
        TextFilesScenarioTestCase {
            description: "without pattern, .txt files fail the plan with the suffixes it looked for and a hint to set pattern",
            store: local_store,
            settings: "format = \"csv\"\nwrite_strategy = \"append\"\n",
            runs: &[TextFilesRun {
                files: PATTERN_FILES,
                expected_error: "no .csv, .csv.gz, .csv.zst files found; check the source's path and format (an empty source never empties the destination); to read files of other names, set pattern, such as pattern = \"*.txt\"",
                expected_plan: "",
            }],
            check_query: "SELECT '1'",
            expected_result: "1",
        },
        TextFilesScenarioTestCase {
            description: "record shape, gzip NDJSON: each object whole in one JSON column beside its partition, a key added by a newer file kept without a new column",
            store: local_store,
            settings: "format = \"ndjson\"\nshape = \"record\"\nwrite_strategy = \"append\"\npartition_columns = { day = \"date\" }\n",
            runs: NDJSON_RUNS,
            check_query: RECORD_CHECK,
            expected_result: "record,day,_sqlload_source_file,_sqlload_source_version,_sqlload_source_row,_sqlload_load_id,_sqlload_loaded_at|2026-11-03 {\"id\":1,\"amount\":1.5,\"meta\":{\"tags\":[\"a\"],\"n\":1}}|2026-11-03 {\"id\":2,\"amount\":2,\"meta\":null}|2026-11-04 {\"id\":3,\"amount\":3.25,\"meta\":{\"tags\":[\"b\"]},\"extra\":\"x\"}|JSON",
        },
        TextFilesScenarioTestCase {
            description: "record shape, zstd CSV from S3: each line an array of its fields as text, headers skipped unchecked",
            store: seaweedfs_store,
            settings: "format = \"csv\"\nshape = \"record\"\nrecord_column = \"line\"\nwrite_strategy = \"append\"\npartition_columns = { day = \"date\" }\n",
            runs: CSV_RUNS,
            check_query: LINE_CHECK,
            expected_result: "line,day,_sqlload_source_file,_sqlload_source_version,_sqlload_source_row,_sqlload_load_id,_sqlload_loaded_at|[\"1\",\"a\",\"2026-11-03T10:00:00Z\"]|[\"2\",\"b, c\",\"2026-11-03T11:00:00Z\"]|[\"2026-11-04T09:00:00+01:00\",\"3\",\"d\",\"7\"]",
        },
        TextFilesScenarioTestCase {
            description: "a malformed JSON line fails the plan with its file and line",
            store: seaweedfs_store,
            settings: "format = \"ndjson\"\nwrite_strategy = \"append\"\n",
            runs: &[TextFilesRun {
                expected_plan: "",
                files: &[TextFile {
                    key: "part-0.ndjson",
                    contents: "{\"id\":1}\n{\"id\":2,}\n",
                    encode: plain,
                }],
                expected_error: "part-0.ndjson: line 2: trailing comma",
            }],
            check_query: NO_TABLE,
            expected_result: "0",
        },
        TextFilesScenarioTestCase {
            description: "a CSV value that does not fit a pinned type fails the load with its line instead of loading NULL",
            store: local_store,
            settings: "format = \"csv\"\nwrite_strategy = \"append\"\n[sources.scores.tables.scores]\ncolumns = { id = \"int\" }\n",
            runs: &[TextFilesRun {
                expected_plan: "",
                files: &[TextFile {
                    key: "part-0.csv.zst",
                    contents: "id,name\n1,a\nx,b\n",
                    encode: zstd,
                }],
                expected_error: "part-0.csv.zst: line 3: id: cannot convert",
            }],
            check_query: NO_ROWS,
            expected_result: "0",
        },
        TextFilesScenarioTestCase {
            description: "a CSV column pinned as timestamp_tz takes an offset as +HH:MM, +HHMM or +HH, negative and half-hour ones too, or Z, and reads one without an offset in UTC",
            store: local_store,
            settings: PINNED_TIMESTAMPS,
            runs: &[TextFilesRun {
                files: &[TextFile {
                    key: "part-0.csv",
                    contents: "id,ts\n1,2026-01-02 03:04:05.123456+00:00\n2,2026-01-02T03:04:05Z\n3,2026-01-02 03:04:05\n4,2026-01-02 03:04:05+00\n5,2026-01-02 03:04:05.123456+00\n6,2026-01-02 03:04:05+0000\n7,2026-01-02 03:04:05-05\n8,2026-01-02 03:04:05+05:30\n9,2026-01-02 03:04:05-0930\n",
                    encode: plain,
                }],
                expected_error: "",
                expected_plan: "",
            }],
            check_query: "SELECT string_agg(id || '=' || epoch_us(ts), ',' ORDER BY id) FROM raw.scores",
            expected_result: "1=1767323045123456,2=1767323045000000,3=1767323045000000,4=1767323045000000,5=1767323045123456,6=1767323045000000,7=1767341045000000,8=1767303245000000,9=1767357245000000",
        },
        TextFilesScenarioTestCase {
            description: "an offset of 24 hours in a CSV column pinned as timestamp_tz fails the load with its line, as Snowflake's direct COPY refuses it too",
            store: local_store,
            settings: PINNED_TIMESTAMPS,
            runs: &[TextFilesRun {
                files: &[TextFile {
                    key: "part-0.csv",
                    contents: "id,ts\n1,2026-01-02 03:04:05+24\n",
                    encode: plain,
                }],
                expected_error: "part-0.csv: line 2: ts: cannot convert",
                expected_plan: "",
            }],
            check_query: NO_ROWS,
            expected_result: "0",
        },
        TextFilesScenarioTestCase {
            description: "a source with no files of its format is an error, never an empty load",
            store: local_store,
            settings: "format = \"csv\"\nwrite_strategy = \"append\"\n",
            runs: &[TextFilesRun {
                expected_plan: "",
                files: &[EVENTS_NOV_3],
                expected_error: "no .csv, .csv.gz, .csv.zst files found",
            }],
            check_query: NO_TABLE,
            expected_result: "0",
        },
        TextFilesScenarioTestCase {
            description: "a key first seen after the schema sample fails the load with its line",
            store: seaweedfs_store,
            settings: "format = \"ndjson\"\nwrite_strategy = \"append\"\n",
            runs: &[TextFilesRun {
                files: &[LATE_KEY],
                expected_error: "part-0.ndjson.gz: line 10001: key coupon_code is not in the sampled schema; pin it in columns or add it to exclude_columns",
                expected_plan: "",
            }],
            check_query: NO_ROWS,
            expected_result: "0",
        },
        TextFilesScenarioTestCase {
            description: "a key outside the sample that exclude_columns matches is dropped",
            store: local_store,
            settings: "format = \"ndjson\"\nwrite_strategy = \"append\"\nexclude_columns = [\"coupon_code\"]\n",
            runs: &[TextFilesRun {
                files: &[LATE_KEY],
                expected_error: "",
                expected_plan: "",
            }],
            check_query: NO_ROWS,
            expected_result: "10001",
        },
        TextFilesScenarioTestCase {
            description: "a key outside the sample can be pinned",
            store: local_store,
            settings: "format = \"ndjson\"\nwrite_strategy = \"append\"\n[sources.scores.tables.scores]\ncolumns = { coupon_code = \"text\" }\n",
            runs: &[TextFilesRun {
                files: &[LATE_KEY],
                expected_error: "",
                expected_plan: "declared column coupon_code is in none of the sampled files, so rows without it load as NULL",
            }],
            check_query: "SELECT count(*) || ',' || count(coupon_code) || ',' || max(coupon_code) FROM raw.scores",
            expected_result: "10001,1,x",
        },
        TextFilesScenarioTestCase {
            description: "plan notes what the destination's type loses",
            store: local_store,
            settings: "format = \"ndjson\"\nwrite_strategy = \"append\"\n[sources.scores.tables.scores]\ncolumns = { coupon_code = \"varchar(8)\" }\n",
            runs: &[TextFilesRun {
                files: &[LATE_KEY],
                expected_error: "",
                expected_plan: "-> VARCHAR  (the length limit is not enforced)",
            }],
            check_query: "SELECT count(*) || ',' || count(coupon_code) || ',' || max(coupon_code) FROM raw.scores",
            expected_result: "10001,1,x",
        },
        TextFilesScenarioTestCase {
            description: "a key outside the sample that is pinned and masked loads masked",
            store: local_store,
            settings: "format = \"ndjson\"\nwrite_strategy = \"append\"\n[sources.scores.tables.scores]\ncolumns = { coupon_code = \"text\" }\nmask = { coupon_code = \"hash\" }\n",
            runs: &[TextFilesRun {
                files: &[LATE_KEY],
                expected_error: "",
                expected_plan: "declared column coupon_code is in none of the sampled files",
            }],
            check_query: "SELECT count(coupon_code) || ',' || (max(coupon_code) = sha256('x')) FROM raw.scores",
            expected_result: "1,true",
        },
        TextFilesScenarioTestCase {
            description: "a pinned and masked typo of a sampled key fails the plan instead of loading the real key unmasked",
            store: local_store,
            settings: "format = \"ndjson\"\nwrite_strategy = \"append\"\n[sources.scores.tables.scores]\ncolumns = { emial = \"text\" }\nmask = { emial = \"hash\" }\n",
            runs: &[TextFilesRun {
                files: &[EMAIL],
                expected_error: "pinned column emial was not seen in the sampled files; did you mean \"email\"? (pin a name exactly as it appears in the files)",
                expected_plan: "",
            }],
            check_query: NO_TABLE,
            expected_result: "0",
        },
        TextFilesScenarioTestCase {
            description: "a pinned name differing from a sampled key only in case pins that key's column, adding none",
            store: local_store,
            settings: "format = \"ndjson\"\nwrite_strategy = \"append\"\nnaming = \"source\"\n[sources.scores.tables.scores]\ncolumns = { Email = \"text\" }\n",
            runs: &[TextFilesRun {
                files: &[EMAIL],
                expected_error: "",
                expected_plan: "",
            }],
            check_query: "SELECT (SELECT string_agg(column_name, ',' ORDER BY ordinal_position) FROM information_schema.columns WHERE table_name = 'scores' AND column_name ILIKE 'email') || '|' || string_agg(email, ',') FROM raw.scores",
            expected_result: "email|a@example.com",
        },
        TextFilesScenarioTestCase {
            description: "a misspelt mask on a JSON source fails the plan with the nearest name, never adding a column",
            store: local_store,
            settings: "format = \"ndjson\"\nwrite_strategy = \"append\"\n[sources.scores.tables.scores]\nmask = { emial = \"hash\" }\n",
            runs: &[TextFilesRun {
                files: &[TextFile {
                    key: "part-0.ndjson",
                    contents: "{\"id\":1,\"email\":\"a@example.com\"}\n",
                    encode: plain,
                }],
                expected_error: "mask \"emial\" is not a column of the source table; did you mean \"email\"?",
                expected_plan: "",
            }],
            check_query: NO_TABLE,
            expected_result: "0",
        },
        TextFilesScenarioTestCase {
            description: "a value outside the sample that does not fit the inferred type fails with its line",
            store: seaweedfs_store,
            settings: "format = \"ndjson\"\nwrite_strategy = \"append\"\n",
            runs: &[TextFilesRun {
                files: &[TextFile {
                    key: "part-0.ndjson.gz",
                    contents: "{\"id\":\"10000\"}\n",
                    encode: after_sample,
                }],
                expected_error: "part-0.ndjson.gz: line 10001: id: \"10000\" does not fit int, the type inferred from sampled values",
                expected_plan: "",
            }],
            check_query: NO_ROWS,
            expected_result: "0",
        },
        TextFilesScenarioTestCase {
            description: "a CSV quoted field the file never closes fails instead of loading one merged row",
            store: seaweedfs_store,
            settings: "format = \"csv\"\nwrite_strategy = \"append\"\n",
            runs: &[TextFilesRun {
                files: &[TextFile {
                    key: "part-0.csv",
                    contents: "a,b\n1,\"abc\n2,x\n3,y\n",
                    encode: plain,
                }],
                expected_error: "part-0.csv: line 2: unterminated quoted field",
                expected_plan: "",
            }],
            check_query: NO_TABLE,
            expected_result: "0",
        },
        TextFilesScenarioTestCase {
            description: "a file column differing only in case from a partition column is the one the path replaces: one day column, from the path",
            store: local_store,
            settings: "format = \"csv\"\nwrite_strategy = \"append\"\npartition_columns = { day = \"date\" }\n",
            runs: &[TextFilesRun {
                files: &[TextFile {
                    key: "day=2026-11-03/a.csv",
                    contents: "ID,DAY\n1,not a date\n",
                    encode: plain,
                }],
                expected_error: "",
                expected_plan: "",
            }],
            check_query: "SELECT (SELECT string_agg(column_name, '|' ORDER BY column_name) FROM information_schema.columns WHERE table_name = 'scores' AND column_name ILIKE 'day%') || ',' || string_agg(id || ':' || day, ',' ORDER BY id) FROM raw.scores",
            expected_result: "day,1:2026-11-03",
        },
        TextFilesScenarioTestCase {
            description: "append on a partition cursor reads from the newest partition, so a new file in it loads, and plan says from",
            store: local_store,
            settings: "format = \"csv\"\nwrite_strategy = \"append\"\ncursor_column = \"day\"\npartition_columns = { day = \"date\" }\n",
            runs: &[
                TextFilesRun {
                    files: &[TextFile {
                        key: "day=2026-11-03/a.csv",
                        contents: "id\n1\n",
                        encode: plain,
                    }],
                    expected_error: "",
                    expected_plan: "",
                },
                TextFilesRun {
                    files: &[TextFile {
                        key: "day=2026-11-03/b.csv",
                        contents: "id\n2\n",
                        encode: plain,
                    }],
                    expected_error: "",
                    expected_plan: "reads   day >= 2026-11-03 (warehouse maximum)",
                },
            ],
            check_query: "SELECT string_agg(id || ':' || day, ',' ORDER BY id) FROM raw.scores",
            expected_result: "1:2026-11-03,2:2026-11-03",
        },
        TextFilesScenarioTestCase {
            description: "a headerless CSV of one record without a final line break loads it",
            store: local_store,
            settings: "format = \"csv\"\nwrite_strategy = \"append\"\ncsv = { header = false }\n",
            runs: &[TextFilesRun {
                files: &[TextFile {
                    key: "part-0.csv",
                    contents: "1,2",
                    encode: plain,
                }],
                expected_error: "",
                expected_plan: "",
            }],
            check_query: "SELECT string_agg(column_1 || ',' || column_2, ';') FROM raw.scores",
            expected_result: "1,2",
        },
        TextFilesScenarioTestCase {
            description: "int in one file and float in another load as float; the plan counts files of other formats",
            store: seaweedfs_store,
            settings: "format = \"ndjson\"\nwrite_strategy = \"append\"\n",
            runs: &[TextFilesRun {
                files: &[
                    TextFile {
                        key: "a.ndjson",
                        contents: "{\"v\":1}\n",
                        encode: plain,
                    },
                    TextFile {
                        key: "b.ndjson",
                        contents: "{\"v\":1.5}\n",
                        encode: plain,
                    },
                    TextFile {
                        key: "notes.txt",
                        contents: "not data",
                        encode: plain,
                    },
                ],
                expected_error: "",
                expected_plan: "files   2 new of 2 listed, 1 skipped (names that do not fit ndjson",
            }],
            check_query: "SELECT sum(v) || ',' || (SELECT typeof(v) FROM raw.scores LIMIT 1) FROM raw.scores",
            expected_result: "2.5,DOUBLE",
        },
        TextFilesScenarioTestCase {
            description: "codes numeric in the sampled rows and alphanumeric after load as text written as they are under infer_types = false, a pinned decimal stays decimal, and plan says so",
            store: local_store,
            settings: "format = \"csv\"\nwrite_strategy = \"append\"\ninfer_types = false\n[sources.scores.tables.scores]\ncolumns = { amount = \"decimal(18,2)\" }\n",
            runs: &[TextFilesRun {
                files: &[CODES_AFTER_SAMPLE],
                expected_error: "",
                expected_plan: "schema  every column text except columns pinned, objects and lists (infer_types = false)",
            }],
            check_query: "SELECT (SELECT typeof(code) || ',' || typeof(amount) FROM raw.scores LIMIT 1) || ',' || count(*) FILTER (WHERE code IN ('00123', '16ZN102RSC')) || ',' || sum(amount) FROM raw.scores",
            expected_result: "VARCHAR,DECIMAL(18,2),2,10003.50",
        },
        TextFilesScenarioTestCase {
            description: "the same codes without infer_types = false fail on the first alphanumeric one",
            store: local_store,
            settings: "format = \"csv\"\nwrite_strategy = \"append\"\n",
            runs: &[TextFilesRun {
                files: &[CODES_AFTER_SAMPLE],
                expected_error: "code: \"16ZN102RSC\" does not fit int, the type inferred from sampled values",
                expected_plan: "",
            }],
            check_query: NO_ROWS,
            expected_result: "0",
        },
    ];
    run_async(|| async move {
        let server = start_seaweedfs().await?;
        create_bucket(&server, "example-bucket-test").await?;
        for test_case in test_cases {
            let directory =
                std::env::temp_dir().join(format!("sqlload-text-files-{}", uuid::Uuid::new_v4()));
            let result = run_text_files_scenario(&server.endpoint, &directory, &test_case).await;
            let _ = std::fs::remove_dir_all(&directory);
            assert_eq!(
                result?.as_deref(),
                Some(test_case.expected_result),
                "{}",
                test_case.description
            );
        }
        Ok(())
    })
}

#[test]
fn given_a_declared_column_missing_from_the_files_when_loading_then_on_schema_change_decides()
-> Result<(), String> {
    let test_cases = [
        TextFilesScenarioTestCase {
            description: "NDJSON, append_new_columns: the declared column loads as NULL at its declared type, with a warning",
            store: local_store,
            settings: "format = \"ndjson\"\nwrite_strategy = \"append\"\n[sources.scores.tables.scores]\ncolumns = { coupon = \"date\" }\n",
            runs: NDJSON_WARNED,
            check_query: MISSING_COUPON_CHECK,
            expected_result: "2,0,DATE",
        },
        TextFilesScenarioTestCase {
            description: "NDJSON, ignore: the declared column still loads as NULL at its declared type",
            store: local_store,
            settings: "format = \"ndjson\"\nwrite_strategy = \"append\"\non_schema_change = \"ignore\"\n[sources.scores.tables.scores]\ncolumns = { coupon = \"date\" }\n",
            runs: NDJSON_WARNED,
            check_query: MISSING_COUPON_CHECK,
            expected_result: "2,0,DATE",
        },
        TextFilesScenarioTestCase {
            description: "NDJSON, fail: the plan refuses the table and nothing loads",
            store: local_store,
            settings: "format = \"ndjson\"\nwrite_strategy = \"append\"\non_schema_change = \"fail\"\n[sources.scores.tables.scores]\ncolumns = { coupon = \"date\" }\n",
            runs: NDJSON_FAILED,
            check_query: NO_TABLE,
            expected_result: "0",
        },
        TextFilesScenarioTestCase {
            description: "Parquet read by DuckDB, append_new_columns: the declared column loads as NULL at its declared type, with a warning",
            store: local_store,
            settings: "format = \"parquet\"\nwrite_strategy = \"append\"\n[sources.scores.tables.scores]\ncolumns = { coupon = \"date\" }\n",
            runs: PARQUET_WARNED,
            check_query: MISSING_COUPON_CHECK,
            expected_result: "2,0,DATE",
        },
        TextFilesScenarioTestCase {
            description: "Parquet read by SQLLoad, append_new_columns: the same",
            store: local_store,
            settings: "format = \"parquet\"\nwrite_strategy = \"append\"\ntest_loader_route = true\n[sources.scores.tables.scores]\ncolumns = { coupon = \"date\" }\n",
            runs: PARQUET_WARNED,
            check_query: MISSING_COUPON_CHECK,
            expected_result: "2,0,DATE",
        },
        TextFilesScenarioTestCase {
            description: "Parquet, ignore: the declared column still loads as NULL at its declared type",
            store: local_store,
            settings: "format = \"parquet\"\nwrite_strategy = \"append\"\non_schema_change = \"ignore\"\n[sources.scores.tables.scores]\ncolumns = { coupon = \"date\" }\n",
            runs: PARQUET_WARNED,
            check_query: MISSING_COUPON_CHECK,
            expected_result: "2,0,DATE",
        },
        TextFilesScenarioTestCase {
            description: "Parquet, fail: the plan refuses the table and nothing loads",
            store: local_store,
            settings: "format = \"parquet\"\nwrite_strategy = \"append\"\non_schema_change = \"fail\"\n[sources.scores.tables.scores]\ncolumns = { coupon = \"date\" }\n",
            runs: PARQUET_FAILED,
            check_query: NO_TABLE,
            expected_result: "0",
        },
    ];
    run_async(|| async move {
        for test_case in test_cases {
            let directory =
                std::env::temp_dir().join(format!("sqlload-missing-{}", uuid::Uuid::new_v4()));
            let result = run_text_files_scenario("", &directory, &test_case).await;
            let _ = std::fs::remove_dir_all(&directory);
            assert_eq!(
                result?.as_deref(),
                Some(test_case.expected_result),
                "{}",
                test_case.description
            );
        }
        Ok(())
    })
}

#[test]
fn given_plan_and_load_piped_when_colour_is_left_on_then_no_output_has_an_escape_code()
-> Result<(), String> {
    let directory = tempfile::tempdir().map_err(|error| error.to_string())?;
    let root = directory.path();
    std::fs::create_dir_all(root.join("drop/orders")).map_err(|error| error.to_string())?;
    std::fs::write(root.join("drop/orders/a.csv"), "id,qty\n1,2\n2,3\n")
        .map_err(|error| error.to_string())?;
    let config = root.join("sqlload.toml");
    std::fs::write(
        &config,
        format!(
            "[connections.files]\nkind = \"filesystem\"\nroot = \"{root}\"\n\n[connections.local]\nkind = \"duckdb\"\ndatabase = \"{root}/out.duckdb\"\n\n[targets.dev]\nconnection = \"local\"\nloader_schema = \"raw\"\n\n[sources.orders]\nkind = \"files\"\ndescription = \"Orders.\"\nconnection = \"files\"\npath = \"drop/orders/\"\nformat = \"csv\"\nwrite_strategy = \"append\"\nchecks = {{ min_rows = 5 }}\n",
            root = root.display()
        ),
    )
    .map_err(|error| error.to_string())?;
    let test_cases = [
        PipedOutputTestCase {
            description: "plan piped",
            args: &["plan"],
            expected_table: "orders",
        },
        PipedOutputTestCase {
            description: "load piped, with the live block forced on and events on stderr",
            args: &["load", "--progress", "always", "--events", "jsonl"],
            expected_table: "orders",
        },
    ];
    for test_case in test_cases {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_sqlload"))
            .arg("--config")
            .arg(&config)
            .args(test_case.args)
            .env_remove("NO_COLOR")
            .output()
            .map_err(|error| error.to_string())?;
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            !text.contains('\u{1b}') && text.contains(test_case.expected_table),
            "{}: {text:?}",
            test_case.description
        );
    }
    Ok(())
}

#[test]
fn given_a_loaded_csv_table_when_infer_types_turns_off_then_plan_shows_each_type_change_and_new_rows_load_as_written()
-> Result<(), String> {
    let test_cases = [FilesSettingsChangeTestCase {
        description: "int columns widen to text in place, the loaded 123 becomes text, and a new file's 00456 keeps its zeros",
        first: ("a.csv", "code,qty\n123,1\n"),
        second: ("b.csv", "code,qty\n00456,2\n"),
        before: "",
        after: "infer_types = false\n",
        expected_plan: &[
            "widen  code int -> text (VARCHAR)",
            "widen  qty int -> text (VARCHAR)",
        ],
        check_query: "SELECT string_agg(code || ':' || qty, '|' ORDER BY code) || ',' || typeof(any_value(code)) || ',' || typeof(any_value(qty)) FROM raw.products",
        expected_result: "00456:2|123:1,VARCHAR,VARCHAR",
    }];
    for test_case in test_cases {
        let directory = tempfile::tempdir().map_err(|error| error.to_string())?;
        let root = directory.path();
        let folder = root.join("drop/products");
        std::fs::create_dir_all(&folder).map_err(|error| error.to_string())?;
        let config = root.join("sqlload.toml");
        let project = |extra: &str| {
            format!(
                "[connections.files]\nkind = \"filesystem\"\nroot = \"{root}\"\n\n[connections.local]\nkind = \"duckdb\"\ndatabase = \"{root}/out.duckdb\"\n\n[targets.dev]\nconnection = \"local\"\nloader_schema = \"raw\"\n\n[sources.products]\nkind = \"files\"\ndescription = \"Products.\"\nconnection = \"files\"\npath = \"drop/products/\"\nformat = \"csv\"\nwrite_strategy = \"append\"\n{extra}",
                root = root.display()
            )
        };
        std::fs::write(folder.join(test_case.first.0), test_case.first.1)
            .map_err(|error| error.to_string())?;
        std::fs::write(&config, project(test_case.before)).map_err(|error| error.to_string())?;
        let (loaded, first) = run_sqlload(&config, &["load"], ("", ""))?;
        std::fs::write(&config, project(test_case.after)).map_err(|error| error.to_string())?;
        let (planned, plan) = run_sqlload(&config, &["plan"], ("", ""))?;
        std::fs::write(folder.join(test_case.second.0), test_case.second.1)
            .map_err(|error| error.to_string())?;
        let (reloaded, second) = run_sqlload(&config, &["load"], ("", ""))?;
        assert!(
            loaded
                && planned
                && reloaded
                && test_case
                    .expected_plan
                    .iter()
                    .all(|line| words(&plan).contains(&words(line))),
            "{}:\n{first}\n{plan}\n{second}",
            test_case.description
        );
        assert_eq!(
            duckdb_text(&root.join("out.duckdb"), test_case.check_query)?,
            test_case.expected_result,
            "{}",
            test_case.description
        );
    }
    Ok(())
}

#[test]
fn given_json_type_variant_on_a_duckdb_target_when_loading_json_files_then_objects_load_as_variant_objects()
-> Result<(), String> {
    let test_cases = [
        TargetSettingsFilesTestCase {
            description: "an NDJSON file's nested object loads as a VARIANT object",
            target_settings: "json_type = \"variant\"\n",
            source_settings: "format = \"ndjson\"\nwrite_strategy = \"append\"\n",
            file: (
                "a.ndjson",
                "{\"id\":1,\"meta\":{\"user\":{\"id\":42}}}\n{\"id\":2,\"meta\":[1,2]}\n",
            ),
            check_query: "SELECT string_agg(id || ':' || variant_typeof(meta) || ':' || coalesce(CAST(meta.user.id AS VARCHAR), ''), ',' ORDER BY id) || '|' || (SELECT data_type FROM information_schema.columns WHERE table_name = 'events' AND column_name = 'meta') FROM raw.events",
            expected_result: "1:OBJECT(user):42,2:ARRAY(2):|VARIANT",
        },
        TargetSettingsFilesTestCase {
            description: "shape = \"record\" loads each record as a VARIANT object",
            target_settings: "json_type = \"variant\"\n",
            source_settings: "format = \"ndjson\"\nwrite_strategy = \"append\"\nshape = \"record\"\nrecord_column = \"payload\"\n",
            file: ("a.ndjson", "{\"user\":{\"id\":42}}\n"),
            check_query: "SELECT variant_typeof(payload) || ':' || CAST(payload.user.id AS VARCHAR) FROM raw.events",
            expected_result: "OBJECT(user):42",
        },
        TargetSettingsFilesTestCase {
            description: "without json_type the object stays JSON",
            target_settings: "",
            source_settings: "format = \"ndjson\"\nwrite_strategy = \"append\"\n",
            file: ("a.ndjson", "{\"id\":1,\"meta\":{\"user\":{\"id\":42}}}\n"),
            check_query: "SELECT data_type || ':' || (SELECT json_extract_string(meta, '$.user.id') FROM raw.events) FROM information_schema.columns WHERE table_name = 'events' AND column_name = 'meta'",
            expected_result: "JSON:42",
        },
    ];
    for test_case in test_cases {
        let directory = tempfile::tempdir().map_err(|error| error.to_string())?;
        let root = directory.path();
        let folder = root.join("drop/events");
        std::fs::create_dir_all(&folder).map_err(|error| error.to_string())?;
        std::fs::write(folder.join(test_case.file.0), test_case.file.1)
            .map_err(|error| error.to_string())?;
        let config = root.join("sqlload.toml");
        std::fs::write(
            &config,
            format!(
                "[connections.files]\nkind = \"filesystem\"\nroot = \"{root}\"\n\n[connections.local]\nkind = \"duckdb\"\ndatabase = \"{root}/out.duckdb\"\n\n[targets.dev]\nconnection = \"local\"\nloader_schema = \"raw\"\n{}\n[sources.events]\nkind = \"files\"\ndescription = \"Events.\"\nconnection = \"files\"\npath = \"drop/events/\"\n{}",
                test_case.target_settings,
                test_case.source_settings,
                root = root.display()
            ),
        )
        .map_err(|error| error.to_string())?;
        let (loaded, output) = run_sqlload(&config, &["load"], ("", ""))?;
        assert!(loaded, "{}:\n{output}", test_case.description);
        assert_eq!(
            duckdb_text(&root.join("out.duckdb"), test_case.check_query)?,
            test_case.expected_result,
            "{}",
            test_case.description
        );
    }
    Ok(())
}

#[test]
fn given_json_or_xml_files_when_merging_into_duckdb_then_a_field_a_file_has_even_empty_updates_and_one_it_lacks_keeps_its_value()
-> Result<(), String> {
    run_async(|| async move {
        let test_cases = [
            FilesMergeTestCase {
                description: "a NULL inside a flattened object is a key the file has, so it sets the column NULL",
                settings: FLATTENED_MERGE,
                steps: NESTED_NULL,
                check_query: ORDER_DISCOUNT_CHECK,
                expected_result: "1001:shipped:NULL",
            },
            FilesMergeTestCase {
                description: "a flattened object that is NULL holds its keys, empty, so it sets their columns NULL",
                settings: FLATTENED_MERGE,
                steps: NULL_OBJECT,
                check_query: ORDER_DISCOUNT_CHECK,
                expected_result: "1001:shipped:NULL",
            },
            FilesMergeTestCase {
                description: "a file without the object keeps the table's value",
                settings: FLATTENED_MERGE,
                steps: NO_ORDER,
                check_query: ORDER_DISCOUNT_CHECK,
                expected_result: "1001:shipped:5",
            },
            FilesMergeTestCase {
                description: "an empty XML element is a field the file has, so it sets the column NULL",
                settings: XML_MERGE,
                steps: EMPTY_ELEMENT,
                check_query: DISCOUNT_CHECK,
                expected_result: "1001:shipped:NULL",
            },
            FilesMergeTestCase {
                description: "an XML file without the element keeps the table's value",
                settings: XML_MERGE,
                steps: NO_ELEMENT,
                check_query: DISCOUNT_CHECK,
                expected_result: "1001:shipped:5",
            },
            FilesMergeTestCase {
                description: "a file lacking k commits before a file whose later batch has k, so its rows keep k",
                settings: NDJSON_MERGE,
                steps: widening_steps(),
                check_query: "SELECT v || ':' || CAST(k AS VARCHAR) FROM raw.scores WHERE id = 1",
                expected_result: "x:5",
            },
        ];
        for test_case in &test_cases {
            let result = run_merge_case(
                ("kind = \"duckdb\"\ndatabase = \":memory:\"", "raw"),
                test_case,
            )
            .await?;
            assert_eq!(
                result.as_deref(),
                Some(test_case.expected_result),
                "{}",
                test_case.description
            );
        }
        Ok(())
    })
}

#[test]
fn given_a_new_partition_below_a_delete_insert_range_when_loading_then_it_loads_nothing_and_the_plan_and_result_warn_of_it()
-> Result<(), String> {
    run_async(|| async move {
        let test_cases = [FilesMergeTestCase {
            description: "a new partition below the cursor that the table holds nothing of loads nothing, and the plan and the run's result warn of it by name, with how to load it",
            settings: "write_strategy = \"delete_insert\"\npath_columns = \"{file_version}/*.csv\"\ncursor_column = \"file_version\"\n",
            steps: LATE_PARTITION,
            check_query: "SELECT string_agg(le_version || ':' || line, ',' ORDER BY le_version) FROM raw.scores",
            expected_result: "P01:A,P02:A",
        }];
        for test_case in &test_cases {
            let result = run_merge_case(
                ("kind = \"duckdb\"\ndatabase = \":memory:\"", "raw"),
                test_case,
            )
            .await?;
            assert_eq!(
                result.as_deref(),
                Some(test_case.expected_result),
                "{}",
                test_case.description
            );
        }
        Ok(())
    })
}
