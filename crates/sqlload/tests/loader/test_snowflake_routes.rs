use crate::helpers::{
    every_csv_type, every_ndjson_type, every_parquet_storage, every_parquet_type, found,
    half_float_later, int96_in_a_later_batch, int96_newest, integration, json_layouts, long_names,
    long_names_with_text, nanos_in_a_later_batch, nanos_newest, not_found, nothing, run_async,
    run_debug, run_route, two_batches, two_days, unquoted_csv, with_text, words,
};
use crate::names_helpers::{
    case_twin_names, id_table, mixed_case_names, mixed_id_name, twin_id_table, twin_tables,
    upper_case_table,
};
use crate::snowflake_helpers::{
    checks_pass, copy_stops_explained, copy_stops_unexplained, flaky_probes, float_lists_parquet,
    float32_lists_parquet, integration_and_orders, lake_stage, no_stage_or_channel,
    no_stage_or_host, no_user_stage, not_owned, old_leftovers, pinned_misfit_csv,
    pinned_misfit_json_csv, repeated_id, rows_dropped, similar_integration, stage_exists,
    stage_on_other_integration, swap_fails, uploaded_copy_stops_explained,
};
use crate::test_types::{
    DebugStageTestCase, MaskMatrixTestCase, RouteFileSet, RouteFiles, RouteOutcome, RouteTestCase,
};

const MANAGED: &str = "{ type = \"external_stage\", url = \"s3://fake-bucket/\", storage_integration = \"LAKE_INT\", region = \"us-east-1\", endpoint = \"FAKE\" }";
const KEEPS: &str = "{ type = \"external_stage\", url = \"s3://fake-bucket/\", storage_integration = \"LAKE_INT\", region = \"us-east-1\", endpoint = \"FAKE\", keep_staged_files = true }";
const OWN_STAGE: &str = "COPY INTO \"DB\".\"RAW\".\"ORDERS\"";
const MANAGED_REF: &str = "FROM @\"DB\".\"RAW\".\"_SQLLOAD_STAGE\"";
const WRITES_PARQUET: &str = "Parquet -> ";
const FILES_STRATEGIES: [&str; 3] = [
    "write_strategy = \"append\"\n",
    "write_strategy = \"delete_insert\"\ncursor_column = \"day\"\n",
    "write_strategy = \"replace\"\n",
];
const FORMATS: [(&str, &str, (RouteFileSet, &str)); 5] = [
    ("parquet, every type", "", (every_parquet_type, "note")),
    (
        "parquet, every storage",
        "",
        (every_parquet_storage, "names"),
    ),
    ("ndjson", "format = \"ndjson\"\n", (every_ndjson_type, "s")),
    ("json", "format = \"json\"\n", (json_layouts, "v")),
    ("csv", "format = \"csv\"\n", (every_csv_type, "s")),
];
const PULLS_ANY: &str = "COPYs directly from s3://fake-bucket/src/";
const READS: &str = " into Arrow";
const PULLS: &str =
    "Snowflake COPYs directly from s3://fake-bucket/src/ (nothing through the loader)";

const FILE_STAGE: &str = "{ type = \"internal_user_stage\" }\nfile_stage = { name = \"DB.RAW.LAKE_STAGE\", url = \"s3://fake-bucket/\", connection = \"lake\" }";
const FILE_STAGE_ELSEWHERE: &str = "{ type = \"internal_user_stage\" }\nfile_stage = { name = \"DB.RAW.LAKE_STAGE\", url = \"s3://fake-bucket/other/\", connection = \"lake\" }";
const FILE_STAGE_UNCONNECTED: &str = "{ type = \"internal_user_stage\" }\nfile_stage = { name = \"DB.RAW.LAKE_STAGE\", url = \"s3://fake-bucket/\" }";
const FROM_FILE_STAGE: &str = "FROM @DB.RAW.LAKE_STAGE/src/";
const PINNED_CODE: &str = "write_strategy = \"append\"\nformat = \"csv\"\n[sources.orders.tables.orders]\ncolumns = { code = \"int\" }";
const CHECKED_REPLACE: &str = "write_strategy = \"replace\"\nchecks = { unique = [\"id\"], not_null = [\"id\"], min_rows = 1, max_row_drop = \"20%\" }";
const USER: &str = "{ type = \"internal_user_stage\" }";
const TABLE: &str = "{ type = \"internal_table_stage\" }";
const STREAMING: &str = "{ type = \"streaming\" }";
/// The start of the unique-key check on the build table a checked replace copies its files into.
const BUILD_TABLE_CHECKED: &str =
    "SELECT 1 AS repeated FROM \"DB\".\"RAW\".\"ORDERS__SQLLOAD_STAGING_";
const VIA_LOADER: &str = "write_strategy = \"append\"\ntest_loader_route = true";
const DIRECT: &str = "write_strategy = \"append\"";
const REPLACING: &str =
    "write_strategy = \"delete_insert\"\ncursor_column = \"day\"\ntest_loader_route = true";

const BASE: RouteTestCase = RouteTestCase {
    description: "",
    stage: USER,
    settings: VIA_LOADER,
    files: RouteFiles::Directory,
    file_set: two_days,
    prepare: nothing,
    reload: false,
    expected_error: "",
    expected_plan: &[],
    expected_unplanned: &[],
    expected_sent: &[],
    expected_unsent: &[],
    expected_fetches: None,
    expected_staged_left: 0,
};

#[test]
fn given_a_snowflake_target_when_planning_and_loading_then_rows_take_the_route_its_load_method_sets()
-> Result<(), String> {
    let test_cases = [
        RouteTestCase {
            description: "@~: one credentials fetch for the plan's probe and one for each of the two batches",
            file_set: two_batches,
            expected_plan: &["read parquet into Arrow -> Parquet -> PUT to @~ -> COPY"],
            expected_sent: &[
                OWN_STAGE,
                "FROM @~/sqlload/",
                "REMOVE @~/sqlload/",
                "LIST @~/sqlload/",
            ],
            expected_fetches: Some(3),
            ..BASE
        },
        RouteTestCase {
            description: "files in a local folder fail the plan with the fix for local files, never naming a bucket, and never go through SQLLoad",
            settings: DIRECT,
            expected_error: "is a folder on this machine, which Snowflake cannot read itself\n    └── fix     set copy_to_internal_stage = true to upload the files unchanged to its stage",
            expected_unsent: &["COPY INTO"],
            ..BASE
        },
        RouteTestCase {
            description: "in_place_only on files in a local folder: refused as in_place_only, uploading nothing and naming no storage integration",
            settings: "write_strategy = \"append\"\nin_place_only = true",
            expected_error: "is a folder on this machine, which Snowflake cannot read in place\n    └── fix     move the files to a bucket an external stage covers, or drop in_place_only and set copy_to_internal_stage = true",
            expected_unsent: &["COPY INTO", "@~/sqlload/"],
            ..BASE
        },
        RouteTestCase {
            description: "copy_to_internal_stage: the files are uploaded unchanged to @~ and Snowflake loads them there, matching them by their @~/ names, then they are removed",
            settings: "write_strategy = \"append\"\ncopy_to_internal_stage = true",
            expected_plan: &[
                "src/ uploaded unchanged to @~ -> COPY",
                "copy_to_internal_stage: every file is downloaded and uploaded to @~ (much slower than a direct load).",
            ],
            expected_sent: &[
                OWN_STAGE,
                "FROM @~/sqlload/",
                "METADATA$FILENAME = '@~/sqlload/",
                "REMOVE @~/sqlload/",
            ],
            expected_unplanned: &[WRITES_PARQUET],
            ..BASE
        },
        RouteTestCase {
            description: "copy_to_internal_stage, a pinned value the COPY stops at: the load fails naming the person's own file, not the copy uploaded to @~",
            settings: "write_strategy = \"append\"\ncopy_to_internal_stage = true\nformat = \"csv\"\n[sources.orders.tables.orders]\ncolumns = { code = \"int\" }",
            file_set: pinned_misfit_csv,
            prepare: uploaded_copy_stops_explained,
            expected_error: "src/day=2026-11-01/part-0.csv: line 4: code: 1.5 does not convert to int, the type pinned for code in columns",
            expected_sent: &["FROM @~/sqlload/", "METADATA$FILE_ROW_NUMBER = 3"],
            ..BASE
        },
        RouteTestCase {
            description: "copy_to_internal_stage refuses NDJSON at plan, whose later keys it would miss; nothing is uploaded",
            settings: "write_strategy = \"append\"\nformat = \"ndjson\"\ncopy_to_internal_stage = true",
            file_set: every_ndjson_type,
            expected_error: "copy_to_internal_stage cannot load JSON or NDJSON yet",
            expected_unsent: &["COPY INTO", "/00001/"],
            ..BASE
        },
        RouteTestCase {
            description: "@~ refused: the plan fails and never falls back",
            prepare: no_user_stage,
            expected_error: "load_method @~ cannot be used",
            expected_unsent: &["COPY INTO"],
            ..BASE
        },
        RouteTestCase {
            description: "@%table: an append into a table this load creates uses its own table stage",
            stage: TABLE,
            expected_plan: &["Parquet -> PUT to @%table -> COPY"],
            expected_sent: &[
                OWN_STAGE,
                "FROM @\"DB\".\"RAW\".%\"ORDERS\"/sqlload/",
                "REMOVE @\"DB\".\"RAW\".%\"ORDERS\"/sqlload/",
            ],
            ..BASE
        },
        RouteTestCase {
            description: "@%table: a delete_insert uses the staging table's stage, after probing with a temporary table",
            stage: TABLE,
            settings: REPLACING,
            expected_plan: &["the staging table's @%table"],
            expected_sent: &[
                "CREATE TEMPORARY TABLE IF NOT EXISTS",
                ".%\"ORDERS__SQLLOAD_STAGING_",
                "DELETE FROM \"DB\".\"RAW\".\"ORDERS\"",
            ],
            ..BASE
        },
        RouteTestCase {
            description: "@%table: an append into a table this role does not own goes through the staging table's stage",
            stage: TABLE,
            prepare: not_owned,
            expected_plan: &["the staging table's @%table"],
            expected_sent: &[
                ".%\"ORDERS__SQLLOAD_STAGING_",
                "INSERT INTO \"DB\".\"RAW\".\"ORDERS\"",
            ],
            ..BASE
        },
        RouteTestCase {
            description: "streaming: Snowpipe Streaming into a staging table, then the usual write",
            stage: STREAMING,
            settings: REPLACING,
            expected_plan: &["Snowpipe Streaming into a transient staging table"],
            expected_sent: &[
                "CREATE OR REPLACE TRANSIENT TABLE",
                "DELETE FROM \"DB\".\"RAW\".\"ORDERS\"",
            ],
            expected_unsent: &["COPY INTO", "FROM VALUES"],
            ..BASE
        },
        RouteTestCase {
            description: "an append streaming goes through staging too, with rows keyed by stored names and values as text",
            stage: STREAMING,
            expected_plan: &["Snowpipe Streaming into a transient staging table"],
            expected_sent: &[
                "INSERT INTO \"DB\".\"RAW\".\"ORDERS\"",
                "\"ID\":\"1\"",
                "\"_SQLLOAD_SOURCE_ROW\":\"1\"",
            ],
            expected_unsent: &["COPY INTO"],
            ..BASE
        },
        RouteTestCase {
            description: "streaming: its host unreachable fails the plan",
            stage: STREAMING,
            prepare: no_stage_or_host,
            expected_error: "load_method Snowpipe Streaming cannot be used",
            ..BASE
        },
        RouteTestCase {
            description: "streaming: a channel that will not open fails the load, with no INSERT",
            stage: STREAMING,
            prepare: no_stage_or_channel,
            expected_error: "Snowpipe Streaming will not open",
            expected_unsent: &["FROM VALUES"],
            ..BASE
        },
        RouteTestCase {
            description: "insert goes straight to batched INSERT into staging, warned in plan, with no probes",
            stage: "{ type = \"insert\" }",
            expected_plan: &[
                "batched INSERT into a transient staging table",
                "rows load by batched INSERT",
            ],
            expected_sent: &["FROM VALUES", "INSERT INTO \"DB\".\"RAW\".\"ORDERS\""],
            expected_unsent: &["COPY INTO"],
            expected_fetches: Some(0),
            ..BASE
        },
        RouteTestCase {
            description: "a named internal stage",
            stage: "{ type = \"internal_named_stage\", name = \"DB.RAW.LOADS\" }",
            expected_plan: &["internal stage @DB.RAW.LOADS"],
            expected_sent: &[
                "FROM @DB.RAW.LOADS/sqlload/",
                "REMOVE @DB.RAW.LOADS/sqlload/",
            ],
            ..BASE
        },
        RouteTestCase {
            description: "a named internal stage refused fails the plan",
            stage: "{ type = \"internal_named_stage\", name = \"DB.RAW.LOADS\" }",
            prepare: |fake| fake.state.lock().denied_stages.push("LOADS".to_owned()),
            expected_error: "load_method @DB.RAW.LOADS cannot be used",
            ..BASE
        },
        RouteTestCase {
            description: "the managed external stage: listed in plan, created by apply; SQLLoad writes the Parquet and removes it after each batch",
            stage: MANAGED,
            prepare: integration,
            expected_plan: &["create stage on s3://fake-bucket/", WRITES_PARQUET],
            expected_sent: &[
                "CREATE STAGE IF NOT EXISTS \"DB\".\"RAW\".\"_SQLLOAD_STAGE\"",
                MANAGED_REF,
            ],
            expected_unsent: &["REMOVE"],
            expected_fetches: Some(0),
            ..BASE
        },
        RouteTestCase {
            description: "keep_staged_files keeps both batches' files",
            file_set: two_batches,
            stage: KEEPS,
            prepare: integration,
            expected_staged_left: 2,
            ..BASE
        },
        RouteTestCase {
            description: "a load folder failed runs left over a day ago is removed at load start",
            stage: MANAGED,
            prepare: old_leftovers,
            expected_staged_left: 0,
            ..BASE
        },
        RouteTestCase {
            description: "keep_staged_files leaves that stage out of the cleanup",
            stage: KEEPS,
            prepare: old_leftovers,
            expected_staged_left: 2,
            ..BASE
        },
        RouteTestCase {
            description: "a stage on another integration fails the plan with the reason and the fix, not as a check that could not run",
            stage: MANAGED,
            prepare: stage_on_other_integration,
            expected_error: "cannot be used: stage _SQLLOAD_STAGE uses storage integration OTHER_INT, but the connection names LAKE_INT\n    └── fix     drop the stage so SQLLoad recreates it, or correct storage_integration",
            expected_unsent: &["COPY INTO"],
            ..BASE
        },
        RouteTestCase {
            description: "an external stage without its integration fails the plan, never falling back to @~",
            stage: MANAGED,
            expected_error: "storage integration LAKE_INT does not exist",
            expected_unsent: &["@~"],
            ..BASE
        },
        RouteTestCase {
            description: "files under the stage url load directly: nothing passes through SQLLoad",
            stage: MANAGED,
            settings: DIRECT,
            files: RouteFiles::Bucket,
            prepare: integration,
            expected_plan: &[PULLS],
            expected_sent: &[
                OWN_STAGE,
                MANAGED_REF,
                "METADATA$FILE_ROW_NUMBER",
                "METADATA$FILENAME",
            ],
            ..BASE
        },
        RouteTestCase {
            description: "csv escape and quote = false reach the direct COPY's file format",
            stage: MANAGED,
            settings: "write_strategy = \"append\"\nformat = \"csv\"\ncsv = { escape = \"\\\\\" }",
            files: RouteFiles::Bucket,
            file_set: every_csv_type,
            prepare: integration,
            expected_plan: &[PULLS],
            expected_sent: &["FIELD_OPTIONALLY_ENCLOSED_BY = '\"' ESCAPE = '\\\\'"],
            ..BASE
        },
        RouteTestCase {
            description: "csv quote = false copies with no enclosing character",
            stage: MANAGED,
            settings: "write_strategy = \"append\"\nformat = \"csv\"\ncsv = { quote = false }",
            files: RouteFiles::Bucket,
            file_set: unquoted_csv,
            prepare: integration,
            expected_plan: &[PULLS],
            expected_sent: &["FIELD_OPTIONALLY_ENCLOSED_BY = NONE ESCAPE = NONE"],
            ..BASE
        },
        RouteTestCase {
            description: "csv read as latin-1 goes through SQLLoad, whose encoding check reads the bytes",
            stage: MANAGED,
            settings: "write_strategy = \"append\"\nformat = \"csv\"\ncsv = { encoding = \"latin-1\" }",
            files: RouteFiles::Bucket,
            file_set: unquoted_csv,
            prepare: integration,
            expected_plan: &[
                READS,
                "csv.encoding_check reads the bytes of each latin-1 file",
            ],
            expected_unsent: &["FIELD_DELIMITER"],
            ..BASE
        },
        RouteTestCase {
            description: "csv read as latin-1 with encoding_check = false loads directly",
            stage: MANAGED,
            settings: "write_strategy = \"append\"\nformat = \"csv\"\ncsv = { encoding = \"latin-1\", encoding_check = false }",
            files: RouteFiles::Bucket,
            file_set: every_csv_type,
            prepare: integration,
            expected_plan: &[PULLS],
            expected_sent: &["ENCODING = 'ISO88591'"],
            ..BASE
        },
        RouteTestCase {
            description: "path_columns captures and constant_columns load directly, as each file's literals",
            stage: MANAGED,
            settings: "write_strategy = \"append\"\npath_columns = \"day=*/part-{part:int}.parquet\"\nconstant_columns = { shop = \"main\", as_of = 2026-11-08 }",
            files: RouteFiles::Bucket,
            prepare: integration,
            expected_plan: &[PULLS],
            expected_sent: &[
                "METADATA$FILENAME = 'src/day=2026-11-01/part-00001.parquet' THEN CAST('1' AS NUMBER(38,0))",
                "THEN CAST('main' AS VARCHAR)",
                "THEN CAST('2026-11-08' AS DATE)",
            ],
            expected_unsent: &["/_sqlload/"],
            ..BASE
        },
        RouteTestCase {
            description: "a column the newest files hold as nanoseconds loads directly, kept whole",
            stage: MANAGED,
            settings: DIRECT,
            files: RouteFiles::Bucket,
            file_set: nanos_newest,
            prepare: integration,
            expected_plan: &[PULLS],
            expected_unplanned: &["does not load exactly"],
            expected_sent: &["METADATA$FILENAME", "TIMESTAMP_NTZ(9)"],
            ..BASE
        },
        RouteTestCase {
            description: "a later batch of nanoseconds loads directly like the microsecond batches around it",
            stage: MANAGED,
            settings: DIRECT,
            files: RouteFiles::Bucket,
            file_set: nanos_in_a_later_batch,
            prepare: integration,
            expected_plan: &[PULLS],
            expected_sent: &[
                "METADATA$FILENAME = 'src/day=2026-11-01/",
                "METADATA$FILENAME = 'src/day=2026-11-02/",
                "METADATA$FILENAME = 'src/day=2026-11-03/",
            ],
            expected_unsent: &["/_sqlload/"],
            ..BASE
        },
        RouteTestCase {
            description: "an INT96 under an embedded microsecond type fails the plan, naming the column and reason, and nothing loads",
            stage: MANAGED,
            settings: DIRECT,
            files: RouteFiles::Bucket,
            file_set: int96_newest,
            prepare: integration,
            expected_error: "cannot load these files exactly by reading them itself",
            expected_plan: &["at is Timestamp(", "stored as INT96"],
            expected_unsent: &["COPY INTO", "/_sqlload/"],
            ..BASE
        },
        RouteTestCase {
            description: "a later batch of INT96 under embedded microseconds fails the load after the clean batch before it, never going through SQLLoad",
            stage: MANAGED,
            settings: DIRECT,
            files: RouteFiles::Bucket,
            file_set: int96_in_a_later_batch,
            prepare: integration,
            expected_error: "never go through SQLLoad instead",
            expected_plan: &[PULLS],
            expected_sent: &["METADATA$FILENAME = 'src/day=2026-11-01/"],
            expected_unsent: &["/_sqlload/", "METADATA$FILENAME = 'src/day=2026-11-03/"],
            ..BASE
        },
        RouteTestCase {
            description: "a stage goes in the target's loader schema, whatever schema the table loads into, and apply creates only that one for it",
            stage: MANAGED,
            settings: "destination_schema = \"OTHER\"\nwrite_strategy = \"append\"\ntest_loader_route = true",
            prepare: integration,
            expected_plan: &["\"DB\".\"RAW\".\"_SQLLOAD_STAGE\""],
            expected_sent: &[
                "CREATE SCHEMA IF NOT EXISTS \"DB\".\"RAW\"",
                "CREATE STAGE IF NOT EXISTS \"DB\".\"RAW\".\"_SQLLOAD_STAGE\"",
                "COPY INTO \"DB\".\"OTHER\".\"ORDERS\"",
            ],
            expected_unsent: &["\"OTHER\".\"_SQLLOAD_STAGE\""],
            ..BASE
        },
        RouteTestCase {
            description: "plan lists the stage's own folder, never its whole URL",
            stage: MANAGED,
            prepare: stage_exists,
            expected_sent: &["LIST @\"DB\".\"RAW\".\"_SQLLOAD_STAGE\"/_sqlload/"],
            ..BASE
        },
        RouteTestCase {
            description: "an integration only matching through SHOW's wildcard does not count",
            stage: MANAGED,
            prepare: similar_integration,
            expected_error: "storage integration LAKE_INT does not exist",
            ..BASE
        },
        RouteTestCase {
            description: "a probe failing for any other reason fails the plan, never changing the route",
            prepare: flaky_probes,
            expected_error: "cannot check whether load_method @~ can be used",
            expected_unsent: &["COPY INTO", "FROM VALUES"],
            ..BASE
        },
        RouteTestCase {
            description: "a hashed batch past one request's size is split over several requests, each hashing its COPYs into a delta table of hashed values that one last request writes from",
            stage: MANAGED,
            settings: "write_strategy = \"append\"\n[sources.orders.tables.orders]\nmask = { extra = \"hash\" }",
            files: RouteFiles::Bucket,
            file_set: long_names_with_text,
            prepare: integration,
            expected_sent: &[
                "CREATE OR REPLACE TEMPORARY TABLE",
                "SHA2(\"EXTRA\", 256)",
                "_DELTA\"",
                "INSERT INTO \"DB\".\"RAW\".\"ORDERS\" (",
                "DROP TABLE IF EXISTS \"DB\".\"RAW\".\"ORDERS__SQLLOAD_STAGING_",
            ],
            expected_unsent: &["/_sqlload/"],
            ..BASE
        },
        RouteTestCase {
            description: "a direct append past one request's size is split the same way, COPYing into a delta table that one last request writes from",
            stage: MANAGED,
            settings: DIRECT,
            files: RouteFiles::Bucket,
            file_set: long_names_with_text,
            prepare: integration,
            expected_sent: &[
                "CREATE OR REPLACE TEMPORARY TABLE",
                "_DELTA\"",
                "INSERT INTO \"DB\".\"RAW\".\"ORDERS\" (",
            ],
            expected_unsent: &["/_sqlload/", "SHA2("],
            ..BASE
        },
        RouteTestCase {
            description: "hmac masking is the one case files Snowflake reads itself go through SQLLoad, warned in plan",
            stage: MANAGED,
            settings: "write_strategy = \"append\"\nmask_key = \"k\"\n[sources.orders.tables.orders]\nmask = { extra = \"hmac\" }",
            files: RouteFiles::Bucket,
            file_set: with_text,
            prepare: integration,
            expected_plan: &[
                WRITES_PARQUET,
                "SQLLoad reads the files because extra masked with hmac, whose key must never appear in SQL",
                "extra: hmac masking pulls every file through the loader",
            ],
            expected_unsent: &["METADATA$FILENAME"],
            ..BASE
        },
        RouteTestCase {
            description: "a hashed column on the direct route: a temporary table and the hashing insert in one request, so no plain values outlive the session",
            stage: MANAGED,
            settings: "write_strategy = \"append\"\n[sources.orders.tables.orders]\nmask = { extra = \"hash\" }",
            files: RouteFiles::Bucket,
            file_set: with_text,
            prepare: integration,
            expected_plan: &[PULLS, "in a temporary table, gone with its session"],
            expected_sent: &["CREATE OR REPLACE TEMPORARY TABLE", "SHA2(\"EXTRA\", 256)"],
            expected_unsent: &["TRANSIENT"],
            ..BASE
        },
        RouteTestCase {
            description: "a files merge hashing a column is refused by plan, as Snowflake does not merge files yet, so no direct load merges past the commit's key checks (null_keys = \"fail\" here): were it allowed, the hashed rows would go to the staging table the commit checks",
            stage: MANAGED,
            settings: "write_strategy = \"merge\"\nunique_key = [\"id\"]\nnull_keys = \"fail\"\n[sources.orders.tables.orders]\nmask = { extra = \"hash\" }",
            files: RouteFiles::Bucket,
            file_set: with_text,
            prepare: integration,
            expected_error: "merge from a files source loads only into DuckDB, MotherDuck and Postgres targets, not Snowflake",
            expected_unsent: &["SHA2(", "MERGE INTO"],
            ..BASE
        },
        RouteTestCase {
            description: "replace on the direct route: each batch COPYs straight into the build table that is swapped in, rows written once",
            stage: MANAGED,
            settings: "write_strategy = \"replace\"",
            files: RouteFiles::Bucket,
            file_set: two_batches,
            prepare: integration,
            expected_plan: &[PULLS],
            expected_sent: &[
                "COPY INTO \"DB\".\"RAW\".\"ORDERS__SQLLOAD_STAGING_",
                "METADATA$FILENAME",
            ],
            expected_unsent: &["INSERT INTO", "/_sqlload/", "TEMPORARY TABLE"],
            ..BASE
        },
        RouteTestCase {
            description: "--reload on the direct route: each batch COPYs straight into the build table, which is swapped in once",
            stage: MANAGED,
            settings: "write_strategy = \"append\"",
            files: RouteFiles::Bucket,
            file_set: two_batches,
            prepare: integration_and_orders,
            reload: true,
            expected_plan: &[PULLS, "recreate from the whole source (--reload)"],
            expected_sent: &[
                "COPY INTO \"DB\".\"RAW\".\"ORDERS__SQLLOAD_STAGING_",
                "SWAP WITH",
                "METADATA$FILENAME",
            ],
            expected_unsent: &["INSERT INTO", "/_sqlload/", "TEMPORARY TABLE"],
            ..BASE
        },
        RouteTestCase {
            description: "a hashed column under replace: each batch's temporary table is hashed into the table that is swapped in",
            stage: MANAGED,
            settings: "write_strategy = \"replace\"\n[sources.orders.tables.orders]\nmask = { extra = \"hash\" }",
            files: RouteFiles::Bucket,
            file_set: with_text,
            prepare: integration,
            expected_plan: &[PULLS, "in a temporary table, gone with its session"],
            expected_sent: &[
                "CREATE OR REPLACE TEMPORARY TABLE",
                "_HASHED\" (",
                "SHA2(\"EXTRA\", 256)",
                "SWAP WITH",
            ],
            ..BASE
        },
        RouteTestCase {
            description: "JSON the files hold as text: the direct COPY parses it",
            stage: MANAGED,
            settings: "write_strategy = \"append\"\n[sources.orders.tables.orders]\ncolumns = { extra = \"json\" }",
            files: RouteFiles::Bucket,
            file_set: with_text,
            prepare: integration,
            expected_plan: &[PULLS],
            expected_sent: &["PARSE_JSON(CAST(GET($1, 'extra') AS VARCHAR))"],
            ..BASE
        },
        RouteTestCase {
            description: "and so does the staged route's COPY, with no staging table",
            settings: "write_strategy = \"append\"\ntest_loader_route = true\n[sources.orders.tables.orders]\ncolumns = { extra = \"json\" }",
            file_set: with_text,
            expected_sent: &[
                "PARSE_JSON(CAST(GET($1, 'extra') AS VARCHAR))",
                "FROM @~/sqlload/",
            ],
            expected_unsent: &["TRANSIENT"],
            ..BASE
        },
        RouteTestCase {
            description: "per-file names passing the statement limit: several COPYs in one transaction",
            stage: MANAGED,
            settings: DIRECT,
            files: RouteFiles::Bucket,
            file_set: long_names,
            prepare: integration,
            expected_plan: &[PULLS],
            expected_sent: &["BEGIN", "COMMIT", "COPY INTO"],
            ..BASE
        },
        RouteTestCase {
            description: "a later batch the direct checks refuse fails the load; the batch before loaded directly and nothing goes through SQLLoad",
            stage: MANAGED,
            settings: DIRECT,
            files: RouteFiles::Bucket,
            file_set: half_float_later,
            prepare: integration,
            expected_error: "never go through SQLLoad instead: ",
            expected_plan: &[PULLS],
            expected_sent: &["METADATA$FILENAME"],
            expected_unsent: &["/_sqlload/"],
            ..BASE
        },
        RouteTestCase {
            description: "existing names win: a table another tool created loads under its own names, matched ignoring case, where snake_case would store a column apart from them; only a new column is added",
            settings: "write_strategy = \"append\"\ntest_loader_route = true\ntable_name = \"BATCH2F_TOTALS\"",
            stage: MANAGED,
            file_set: mixed_case_names,
            prepare: upper_case_table,
            expected_sent: &[
                "COPY INTO \"DB\".\"RAW\".\"BATCH2F_TOTALS\"",
                "\"X_RETURN_RATE:MEAN\":0.25",
                "\"TO_\":\"warehouse\"",
                "\"refund_share_p\":0.5",
                "ADD COLUMN IF NOT EXISTS \"NEW_COL\"",
                "\"new_col\":7",
            ],
            expected_unsent: &[
                "BATCH2_F_TOTALS",
                "X_RETURN_RATE_MEAN",
                "TOX",
                "refund_share_P",
                "ADD COLUMN \"TO_\"",
                "ADD COLUMN \"LOADED_AT\"",
                "ADD COLUMN IF NOT EXISTS \"REFUND_SHARE_P\"",
            ],
            ..BASE
        },
        RouteTestCase {
            description: "--reload rebuilds a table another tool created under its own names, so its readers keep them",
            settings: "write_strategy = \"append\"\ntest_loader_route = true\ntable_name = \"BATCH2F_TOTALS\"",
            stage: MANAGED,
            file_set: mixed_case_names,
            prepare: upper_case_table,
            reload: true,
            expected_sent: &[
                "LIKE \"DB\".\"RAW\".\"BATCH2F_TOTALS\"",
                "ADD COLUMN \"NEW_COL\"",
                "\"X_RETURN_RATE:MEAN\":0.25",
                "\"TO_\":\"warehouse\"",
            ],
            expected_unsent: &["BATCH2_F_TOTALS", "X_RETURN_RATE_MEAN", "TOX"],
            ..BASE
        },
        RouteTestCase {
            description: "existing names win under naming = \"source\" too, and declared keys match the table's columns ignoring case",
            settings: "write_strategy = \"append\"\ntest_loader_route = true\ntable_name = \"BATCH2F_TOTALS\"\nnaming = \"source\"\n[sources.orders.tables.orders]\ncolumns = { loaded_at = \"text\", refund_share_p = \"double\" }",
            stage: MANAGED,
            file_set: mixed_case_names,
            prepare: upper_case_table,
            expected_sent: &[
                "COPY INTO \"DB\".\"RAW\".\"BATCH2F_TOTALS\"",
                "\"REFUND_SHARE_P\":0.5",
                "\"LOADED_AT\":\"2026-11-01T00:00:00\"",
                "\"New Col\":7",
            ],
            expected_unsent: &[
                "refund_share_P",
                "x_return_rate:mean",
                "ADD COLUMN \"LOADED_AT\"",
            ],
            ..BASE
        },
        RouteTestCase {
            description: "a new table still takes snake_case, for its name and its columns",
            settings: "write_strategy = \"append\"\ntest_loader_route = true\ntable_name = \"BATCH2F_TOTALS\"",
            stage: MANAGED,
            file_set: mixed_case_names,
            expected_sent: &[
                "COPY INTO \"DB\".\"RAW\".\"BATCH2_F_TOTALS\"",
                "CREATE TABLE IF NOT EXISTS \"DB\".\"RAW\".\"BATCH2_F_TOTALS\" (\"X_RETURN_RATE_MEAN\" FLOAT, \"TOX\" VARCHAR",
                "\"x_return_rate_mean\":0.25",
                "\"tox\":\"warehouse\"",
            ],
            prepare: integration,
            expected_unsent: &["\"BATCH2F_TOTALS\""],
            ..BASE
        },
        RouteTestCase {
            description: "two source columns matching one column of the table only ignoring case fail the plan, naming both",
            file_set: case_twin_names,
            prepare: id_table,
            expected_error: "columns \"ID\" and \"Id\" now both load as id, which the table already has, and no earlier load recorded which of them it holds; give all but one a name of its own with rename",
            expected_unsent: &["COPY INTO"],
            ..BASE
        },
        RouteTestCase {
            description: "a source column matching two columns of the table that differ only in case, neither spelled as it, fails the plan naming both rather than guessing one",
            file_set: mixed_id_name,
            prepare: twin_id_table,
            expected_error: "column \"iD\" matches the table's columns Id and ID ignoring case, which differ only in case; give it the name of the one it loads into with rename",
            expected_unsent: &["COPY INTO"],
            ..BASE
        },
        RouteTestCase {
            description: "a table the destination holds twice, in two spellings differing only in case and neither the planned name, fails the plan naming both rather than loading into either",
            settings: "write_strategy = \"append\"\ntest_loader_route = true\ntable_name = \"BATCH2F_TOTALS\"",
            stage: MANAGED,
            file_set: mixed_case_names,
            prepare: twin_tables,
            expected_error: "the destination has tables Batch2_F_Totals and batch2_F_Totals that differ only in case",
            expected_unsent: &["COPY INTO"],
            ..BASE
        },
    ];
    run_async(|| async move {
        for test_case in &test_cases {
            let directory = tempfile::tempdir().map_err(|error| error.to_string())?;
            let outcome = run_route(directory.path(), test_case).await?;
            assert!(
                words(&outcome.error).contains(&words(test_case.expected_error)),
                "{}: {}",
                test_case.description,
                outcome.error
            );
            assert_eq!(
                outcome.error.is_empty(),
                test_case.expected_error.is_empty(),
                "{}: {}",
                test_case.description,
                outcome.error
            );
            assert_eq!(
                not_found(std::slice::from_ref(&outcome.plan), test_case.expected_plan),
                Vec::<&str>::new(),
                "{}: {}",
                test_case.description,
                outcome.plan
            );
            assert_eq!(
                found(
                    std::slice::from_ref(&outcome.plan),
                    test_case.expected_unplanned
                ),
                Vec::<&str>::new(),
                "{}: {}",
                test_case.description,
                outcome.plan
            );
            assert_eq!(
                not_found(&outcome.sent, test_case.expected_sent),
                Vec::<&str>::new(),
                "{}: {:#?}",
                test_case.description,
                outcome.sent
            );
            assert_eq!(
                found(&outcome.sent, test_case.expected_unsent),
                Vec::<&str>::new(),
                "{}: {:#?}",
                test_case.description,
                outcome.sent
            );
            assert_eq!(
                test_case.expected_fetches.unwrap_or(outcome.fetches),
                outcome.fetches,
                "{}",
                test_case.description
            );
            assert_eq!(
                outcome.staged_left, test_case.expected_staged_left,
                "{}",
                test_case.description
            );
            assert!(outcome.sequence_ids_rise, "{}", test_case.description);
        }
        Ok(())
    })
}

/// Every format and type the fixtures hold, under every strategy a files source takes (merge is refused for files sources), each `FORMATS` entry naming a text column to mask, unmasked, hashed and hmac-masked: only hmac reaches SQLLoad's reader.
#[test]
fn given_files_a_warehouse_reads_itself_when_planning_every_format_type_and_strategy_then_only_hmac_reaches_sqlloads_reader()
-> Result<(), String> {
    let test_cases = [
        MaskMatrixTestCase {
            description: "unmasked",
            mask: "",
            expected_plan: &[PULLS_ANY],
            expected_unplanned: &[READS],
        },
        MaskMatrixTestCase {
            description: "hash",
            mask: "[sources.orders.tables.orders]\nmask = { COLUMN = \"hash\" }",
            expected_plan: &[PULLS_ANY],
            expected_unplanned: &[READS],
        },
        MaskMatrixTestCase {
            description: "hmac",
            mask: "mask_key = \"k\"\n[sources.orders.tables.orders]\nmask = { COLUMN = \"hmac\" }",
            expected_plan: &[READS],
            expected_unplanned: &[PULLS_ANY],
        },
        MaskMatrixTestCase {
            description: "a column loading under another name than the files give it",
            mask: "[sources.orders.tables.orders]\nrename = { COLUMN = \"renamed\" }",
            expected_plan: &[PULLS_ANY],
            expected_unplanned: &[READS],
        },
    ];
    run_async(|| async move {
        for test_case in &test_cases {
            for ((format_name, format, (file_set, column)), strategy) in
                FORMATS.iter().flat_map(|format| {
                    FILES_STRATEGIES
                        .iter()
                        .map(move |strategy| (format, strategy))
                })
            {
                let mask = test_case.mask.replace("COLUMN", column);
                let route_case = RouteTestCase {
                    description: format!(
                        "{}, {format_name}: {strategy}{mask}",
                        test_case.description
                    )
                    .leak(),
                    stage: MANAGED,
                    settings: format!("{format}{strategy}{mask}").leak(),
                    files: RouteFiles::Bucket,
                    file_set: *file_set,
                    prepare: integration,
                    ..BASE
                };
                let directory = tempfile::tempdir().map_err(|error| error.to_string())?;
                let outcome = run_route(directory.path(), &route_case).await?;
                assert_eq!(
                    not_found(std::slice::from_ref(&outcome.plan), test_case.expected_plan),
                    Vec::<&str>::new(),
                    "{}: {} {}",
                    route_case.description,
                    outcome.plan,
                    outcome.error
                );
                assert_eq!(
                    found(
                        std::slice::from_ref(&outcome.plan),
                        test_case.expected_unplanned
                    ),
                    Vec::<&str>::new(),
                    "{}: {}",
                    route_case.description,
                    outcome.plan
                );
            }
        }
        Ok(())
    })
}

#[test]
fn given_an_external_stage_when_debugging_then_its_state_is_reported() -> Result<(), String> {
    let test_cases = [
        DebugStageTestCase {
            description: "a stage that exists and lists",
            prepare: stage_exists,
            expected_line: "ok    target dev  LOADER, signed in with a programmatic access token; stage @\"DB\".\"RAW\".\"_SQLLOAD_STAGE\" reads s3://fake-bucket/ and lists",
            expected_sent: "LIST @\"DB\".\"RAW\".\"_SQLLOAD_STAGE\"/_sqlload/",
        },
        DebugStageTestCase {
            description: "a stage apply will create",
            prepare: integration,
            expected_line: "is missing; apply creates it",
            expected_sent: "SHOW STAGES",
        },
        DebugStageTestCase {
            description: "a schema that does not exist yet is tolerated, as plan does",
            prepare: |fake| fake.state.lock().schema_missing = true,
            expected_line: "is missing; apply creates it",
            expected_sent: "SHOW STAGES",
        },
    ];
    run_async(|| async move {
        for test_case in &test_cases {
            let (lines, sent) = run_debug(MANAGED, test_case).await?;
            assert_eq!(
                not_found(&lines, &[test_case.expected_line]),
                Vec::<&str>::new(),
                "{}: {lines:#?}",
                test_case.description
            );
            assert_eq!(
                not_found(&sent, &[test_case.expected_sent]),
                Vec::<&str>::new(),
                "{}: {sent:#?}",
                test_case.description
            );
        }
        Ok(())
    })
}

#[test]
fn given_a_file_stage_beside_an_internal_load_method_when_loading_then_covered_files_copy_in_place_and_nothing_is_written_to_the_bucket()
-> Result<(), String> {
    let base = RouteTestCase {
        stage: FILE_STAGE,
        settings: DIRECT,
        files: RouteFiles::Bucket,
        prepare: lake_stage,
        ..BASE
    };
    let test_cases = [
        RouteTestCase {
            description: "covered files: Snowflake COPYs them from the file stage, and no rows pass through SQLLoad",
            expected_plan: &[PULLS],
            expected_sent: &[OWN_STAGE, FROM_FILE_STAGE],
            expected_unsent: &["FROM @~/sqlload/"],
            ..base
        },
        RouteTestCase {
            description: "Parquet floats inside lists, lists of lists, empty and NULL lists, NaN and infinities: Snowflake COPYs them from the file stage itself, each list as it reads it, never through text, which keeps only 16 digits of a double",
            file_set: float_lists_parquet,
            expected_plan: &[PULLS],
            expected_sent: &[FROM_FILE_STAGE, "GET($1, 'scores'), GET($1, 'matrix')"],
            expected_unsent: &["FROM @~/sqlload/", "CAST(GET($1, 'scores') AS VARCHAR)"],
            ..base
        },
        RouteTestCase {
            description: "on_nonfinite = \"null\" over files whose floats are plain columns: Snowflake still COPYs them itself, as they hold no nested value the setting changes",
            settings: "write_strategy = \"append\"\n[sources.orders.tables.orders]\non_nonfinite = \"null\"",
            expected_plan: &[PULLS],
            expected_sent: &[FROM_FILE_STAGE],
            ..base
        },
        RouteTestCase {
            description: "the float lists file under on_nonfinite = \"null\" fails the plan, naming the setting, rather than the COPY keeping the NaN and infinities it would load as NULL",
            settings: "write_strategy = \"append\"\n[sources.orders.tables.orders]\non_nonfinite = \"null\"",
            file_set: float_lists_parquet,
            expected_error: "cannot load these files exactly by reading them itself",
            expected_plan: &[
                "on_nonfinite = \"null\" loads NaN and infinities inside nested values as NULL, which the direct COPY keeps as doubles; remove on_nonfinite to keep them",
            ],
            expected_unsent: &["COPY INTO"],
            ..base
        },
        RouteTestCase {
            description: "Parquet 32-bit floats inside a list: Snowflake COPYs them from the file stage, each widened to the double a float column holds, never through text",
            file_set: float32_lists_parquet,
            expected_plan: &[PULLS],
            expected_sent: &[FROM_FILE_STAGE, "GET($1, 'scores')"],
            expected_unsent: &["FROM @~/sqlload/", "CAST(GET($1, 'scores') AS VARCHAR)"],
            ..base
        },
        RouteTestCase {
            description: "the same 32-bit floats loaded as whole rows",
            settings: "write_strategy = \"append\"\nshape = \"record\"",
            file_set: float32_lists_parquet,
            expected_plan: &[PULLS],
            expected_sent: &[FROM_FILE_STAGE],
            expected_unsent: &["FROM @~/sqlload/"],
            ..base
        },
        RouteTestCase {
            description: "the same file's rows loaded whole: Snowflake builds each row from its columns itself, floats included",
            settings: "write_strategy = \"append\"\nshape = \"record\"",
            file_set: float_lists_parquet,
            expected_plan: &[PULLS],
            expected_sent: &[FROM_FILE_STAGE],
            expected_unsent: &["FROM @~/sqlload/"],
            ..base
        },
        RouteTestCase {
            description: "a pinned CSV value Snowflake's COPY stops at, its error showing a metadata column's placeholder: that row alone is read again without metadata columns, and the load fails naming the file, line, column and value",
            settings: PINNED_CODE,
            file_set: pinned_misfit_csv,
            prepare: copy_stops_explained,
            expected_error: "src/day=2026-11-01/part-0.csv: line 4: code: 1.5 does not convert to int, the type pinned for code in columns",
            expected_sent: &[
                FROM_FILE_STAGE,
                "CREATE OR REPLACE TEMPORARY FILE FORMAT \"DB\".\"RAW\".\"_SQLLOAD_MISFIT\" TYPE = CSV",
                "FROM @DB.RAW.LAKE_STAGE/src/day=2026-11-01/part-0.csv (FILE_FORMAT => \"DB\".\"RAW\".\"_SQLLOAD_MISFIT\") WHERE METADATA$FILENAME = 'src/day=2026-11-01/part-0.csv' AND METADATA$FILE_ROW_NUMBER = 3",
            ],
            ..base
        },
        RouteTestCase {
            description: "the same stop in a load staged before it writes, which stages a JSON column as text: the second read checks the columns as that COPY read them, so it never parses that column as JSON, which the COPY did not",
            settings: "write_strategy = \"delete_insert\"\ncursor_column = \"day\"\nformat = \"csv\"\n[sources.orders.tables.orders]\ncolumns = { code = \"int\", attrs = \"json\" }",
            file_set: pinned_misfit_json_csv,
            prepare: copy_stops_explained,
            expected_error: "src/day=2026-11-01/part-0.csv: line 4: code: 1.5 does not convert to int, the type pinned for code in columns",
            expected_sent: &[FROM_FILE_STAGE, "METADATA$FILE_ROW_NUMBER = 3"],
            expected_unsent: &["PARSE_JSON"],
            ..base
        },
        RouteTestCase {
            description: "the same stop when the second read finds nothing wrong: Snowflake's own error stands",
            settings: PINNED_CODE,
            file_set: pinned_misfit_csv,
            prepare: copy_stops_unexplained,
            expected_error: "Numeric value '$METADATA$kFileRowNumber' is not recognized",
            expected_sent: &[FROM_FILE_STAGE, "METADATA$FILE_ROW_NUMBER = 3"],
            ..base
        },
        RouteTestCase {
            description: "covered files a replace loads: COPYed from the file stage into the build table",
            settings: "write_strategy = \"replace\"",
            expected_plan: &[PULLS],
            expected_sent: &[FROM_FILE_STAGE],
            expected_unsent: &["FROM @~/sqlload/"],
            ..base
        },
        RouteTestCase {
            description: "covered files a checked replace loads: COPYed from the file stage into the build table, whose checks run in Snowflake before it replaces the table",
            settings: CHECKED_REPLACE,
            prepare: checks_pass,
            expected_plan: &[PULLS],
            expected_unplanned: &[READS, "checks run on rows SQLLoad stages"],
            expected_sent: &[FROM_FILE_STAGE, BUILD_TABLE_CHECKED, "SWAP WITH"],
            expected_unsent: &["FROM @~/sqlload/"],
            ..base
        },
        RouteTestCase {
            description: "a checked replace under an external_stage load_method on the same stage: COPYed from it into the build table, checked in Snowflake, then swapped in",
            stage: "{ type = \"external_stage\", url = \"s3://fake-bucket/\", name = \"DB.RAW.LAKE_STAGE\", connection = \"lake\" }",
            settings: CHECKED_REPLACE,
            prepare: checks_pass,
            expected_plan: &[PULLS],
            expected_unplanned: &[READS],
            expected_sent: &[FROM_FILE_STAGE, "repeated_keys", "SWAP WITH"],
            ..base
        },
        RouteTestCase {
            description: "a checked replace whose build table repeats a key: the check fails in Snowflake, and the build table never replaces the table",
            settings: CHECKED_REPLACE,
            prepare: repeated_id,
            expected_error: "checks.unique failed",
            expected_sent: &[FROM_FILE_STAGE, "repeated_keys"],
            expected_unsent: &["SWAP WITH", "FROM @~/sqlload/"],
            ..base
        },
        RouteTestCase {
            description: "a checked replace whose build table has 4 rows where the live table has 10: max_row_drop fails in Snowflake, and the live table is kept",
            settings: CHECKED_REPLACE,
            prepare: rows_dropped,
            expected_error: "checks.max_row_drop failed: the table would go from 10 to 4 rows",
            expected_sent: &[FROM_FILE_STAGE, BUILD_TABLE_CHECKED],
            expected_unsent: &["SWAP WITH", "FROM @~/sqlload/"],
            ..base
        },
        RouteTestCase {
            description: "a checked replace whose max_row_drop is warn-only: the drop to 4 rows only warns, and the build table still replaces the table",
            settings: "write_strategy = \"replace\"\nchecks = { unique = [\"id\"], not_null = [\"id\"], min_rows = 1, max_row_drop = \"20%\", warn = [\"max_row_drop\"] }",
            prepare: rows_dropped,
            expected_sent: &[FROM_FILE_STAGE, BUILD_TABLE_CHECKED, "SWAP WITH"],
            expected_unsent: &["FROM @~/sqlload/"],
            ..base
        },
        RouteTestCase {
            description: "a checked replace whose checks pass but whose swap fails in Snowflake: the load fails with the warehouse's error, and the build table never replaces the table",
            settings: CHECKED_REPLACE,
            prepare: swap_fails,
            expected_error: "SQL execution internal error at SWAP WITH",
            expected_sent: &[FROM_FILE_STAGE, BUILD_TABLE_CHECKED, "SWAP WITH"],
            expected_unsent: &["FROM @~/sqlload/"],
            ..base
        },
        RouteTestCase {
            description: "covered files a checked append loads: still read by SQLLoad, as only a replace checks a build table; staged on @~",
            settings: "write_strategy = \"append\"\nchecks = { unique = [\"id\"] }",
            prepare: checks_pass,
            expected_plan: &[
                "Parquet -> PUT to @~ -> COPY",
                "checks run on rows SQLLoad stages",
            ],
            expected_unsent: &[FROM_FILE_STAGE],
            ..base
        },
        RouteTestCase {
            description: "covered files SQLLoad must read: their rows are staged on @~ by load_method, never under the file stage",
            settings: VIA_LOADER,
            expected_plan: &["Parquet -> PUT to @~ -> COPY"],
            expected_sent: &[OWN_STAGE, "FROM @~/sqlload/"],
            expected_unsent: &[FROM_FILE_STAGE],
            ..base
        },
        RouteTestCase {
            description: "in_place_only on covered files Snowflake COPYs from the file stage: loads as without it",
            settings: "write_strategy = \"append\"\nin_place_only = true",
            expected_plan: &[PULLS],
            expected_sent: &[OWN_STAGE, FROM_FILE_STAGE],
            ..base
        },
        RouteTestCase {
            description: "in_place_only on covered files a checked append has SQLLoad read: refused at plan, naming why, and nothing loads",
            settings: "write_strategy = \"append\"\nchecks = { unique = [\"id\"] }\nin_place_only = true",
            expected_error: "in_place_only: the destination would not read the files in place: SQLLoad reads the files because the table has checks, which run on the rows SQLLoad stages",
            expected_unsent: &["COPY INTO"],
            ..base
        },
        RouteTestCase {
            description: "in_place_only on files copy_to_internal_stage would upload: refused at plan, naming why",
            stage: FILE_STAGE_ELSEWHERE,
            settings: "write_strategy = \"append\"\ncopy_to_internal_stage = true\nin_place_only = true",
            expected_error: "in_place_only: the destination would not read the files in place: copy_to_internal_stage",
            expected_unsent: &["COPY INTO"],
            ..base
        },
        RouteTestCase {
            description: "the file stage missing: the plan refuses the table, with no fallback",
            prepare: nothing,
            expected_error: "file_stage @DB.RAW.LAKE_STAGE cannot be used",
            expected_unsent: &["COPY INTO"],
            ..base
        },
        RouteTestCase {
            description: "the file stage missing, beside covered files SQLLoad must read: they stage on @~ by load_method, as the stage is never used",
            settings: VIA_LOADER,
            prepare: nothing,
            expected_plan: &["Parquet -> PUT to @~ -> COPY"],
            expected_sent: &[OWN_STAGE, "FROM @~/sqlload/"],
            expected_unsent: &[FROM_FILE_STAGE],
            ..base
        },
        RouteTestCase {
            description: "an old load folder a failed run left under the file stage: left alone, as SQLLoad never removes anything there",
            prepare: |fake| {
                lake_stage(fake);
                old_leftovers(fake);
            },
            expected_plan: &[PULLS],
            expected_sent: &[FROM_FILE_STAGE],
            ..base
        },
        RouteTestCase {
            description: "files outside the file stage's URL: refused with the fix, as without one",
            stage: FILE_STAGE_ELSEWHERE,
            expected_error: "no external stage covers it",
            expected_unsent: &["COPY INTO"],
            ..base
        },
        RouteTestCase {
            description: "in_place_only on files outside the file stage's URL: refused as in_place_only, whose fix is a storage integration, not copy_to_internal_stage",
            stage: FILE_STAGE_ELSEWHERE,
            settings: "write_strategy = \"append\"\nin_place_only = true",
            expected_error: "in_place_only: the destination would not read the files in place: s3://fake-bucket/src/ cannot be read by Snowflake: no external stage covers it\n    └── fix     add a storage integration that allows this bucket (copy_to_internal_stage would download and upload the files, which in_place_only refuses)",
            expected_unsent: &["COPY INTO"],
            ..base
        },
        RouteTestCase {
            description: "files outside the file stage's URL with copy_to_internal_stage: uploaded unchanged to @~, as asked",
            stage: FILE_STAGE_ELSEWHERE,
            settings: "write_strategy = \"append\"\ncopy_to_internal_stage = true",
            expected_plan: &["src/ uploaded unchanged to @~ -> COPY"],
            expected_sent: &[OWN_STAGE, "FROM @~/sqlload/"],
            ..base
        },
        RouteTestCase {
            description: "a file stage on another S3 endpoint than the files' connection: refused at plan, not loaded another way",
            stage: FILE_STAGE_UNCONNECTED,
            expected_error: "on another S3 endpoint",
            expected_unsent: &["COPY INTO"],
            ..base
        },
        RouteTestCase {
            description: "a file stage beside an external_stage load_method: refused, as the two would both read the files",
            stage: "{ type = \"external_stage\", url = \"s3://fake-bucket/\", name = \"DB.RAW.LAKE_STAGE\", connection = \"lake\" }\nfile_stage = { name = \"DB.RAW.LAKE_STAGE\", url = \"s3://fake-bucket/\", connection = \"lake\" }",
            expected_error: "file_stage is for a connection whose load_method is internal",
            ..base
        },
        RouteTestCase {
            description: "a file stage given a storage integration: refused, as SQLLoad creates nothing for one",
            stage: "{ type = \"internal_user_stage\" }\nfile_stage = { name = \"DB.RAW.LAKE_STAGE\", url = \"s3://fake-bucket/\", storage_integration = \"LAKE_INT\" }",
            expected_error: "unknown field `storage_integration`",
            ..base
        },
    ];
    run_async(|| async move {
        for test_case in &test_cases {
            let directory = tempfile::tempdir().map_err(|error| error.to_string())?;
            let outcome = run_route(directory.path(), test_case)
                .await
                .unwrap_or_else(|error| RouteOutcome {
                    error,
                    ..RouteOutcome::default()
                });
            assert_eq!(
                (
                    words(&outcome.error).contains(&words(test_case.expected_error)),
                    outcome.error.is_empty(),
                    not_found(std::slice::from_ref(&outcome.plan), test_case.expected_plan),
                    found(
                        std::slice::from_ref(&outcome.plan),
                        test_case.expected_unplanned
                    ),
                    not_found(&outcome.sent, test_case.expected_sent),
                    found(&outcome.sent, test_case.expected_unsent),
                    found(&outcome.sent, &["put fake-bucket/", "removed fake-bucket/"]),
                ),
                (
                    true,
                    test_case.expected_error.is_empty(),
                    Vec::new(),
                    Vec::new(),
                    Vec::new(),
                    Vec::new(),
                    Vec::<&str>::new(),
                ),
                "{}: {}\n{}\n{:#?}",
                test_case.description,
                outcome.error,
                outcome.plan,
                outcome.sent
            );
        }
        Ok(())
    })
}
