//! What a caller's session cannot do that SQLLoad's own connection to the same warehouse can.

use crate::adapters::session::models::UnsupportedRoute;

/// The route a session on DuckDB, BigQuery or ClickHouse takes for every table, as `UNSUPPORTED_ROUTES` names it.
pub const DEFAULT_ROUTE: &str = "default";
/// The route a MotherDuck session takes, sending rows from this machine.
pub const MOTHERDUCK_ROUTE: &str = "load_method local";
/// The route a Databricks session takes in place of the staging volume and external locations.
pub const DATABRICKS_ROUTE: &str = "volume and external locations";
/// The route a Snowflake session takes with an existing external stage.
pub const SNOWFLAKE_STAGE_ROUTE: &str = "load_method external_stage name";

/// The session stages every batch itself and takes only an existing external stage.
const SESSION_STAGES_ITSELF: &str = "a caller's session stages every batch through the user stage @~ itself and takes no load_method but an existing external stage";

/// Every route SQLLoad's own connection to a warehouse takes that a caller's session on that warehouse does not, with why. The session parity test fails when a route differs and is not listed here, and when a listed one no longer differs, so the list only shrinks.
pub const UNSUPPORTED_ROUTES: &[UnsupportedRoute] = &[
    UnsupportedRoute {
        warehouse: "snowflake",
        route: "load_method external_stage storage_integration",
        reason: "a caller's session takes only an existing stage's name; SQLLoad creates no stage through a caller's connection",
    },
    UnsupportedRoute {
        warehouse: "snowflake",
        route: SNOWFLAKE_STAGE_ROUTE,
        reason: "a caller's session COPYs the files the stage covers, but reads uncovered files itself instead of refusing them, offers no copy_to_internal_stage, and stages other sources' Parquet in @~ instead of the stage",
    },
    UnsupportedRoute {
        warehouse: "snowflake",
        route: "load_method internal_user_stage",
        reason: SESSION_STAGES_ITSELF,
    },
    UnsupportedRoute {
        warehouse: "snowflake",
        route: "load_method internal_table_stage",
        reason: SESSION_STAGES_ITSELF,
    },
    UnsupportedRoute {
        warehouse: "snowflake",
        route: "load_method internal_named_stage",
        reason: SESSION_STAGES_ITSELF,
    },
    UnsupportedRoute {
        warehouse: "snowflake",
        route: "load_method streaming",
        reason: SESSION_STAGES_ITSELF,
    },
    UnsupportedRoute {
        warehouse: "snowflake",
        route: "load_method insert",
        reason: SESSION_STAGES_ITSELF,
    },
    UnsupportedRoute {
        warehouse: "duckdb",
        route: DEFAULT_ROUTE,
        reason: "a caller's session reads no files in place: SQLLoad reads s3://, gs:// and local Parquet itself and sends the rows",
    },
    UnsupportedRoute {
        warehouse: "motherduck",
        route: MOTHERDUCK_ROUTE,
        reason: "a caller's session reads no files in place: SQLLoad reads s3:// and gs:// Parquet itself, and sends rows as local Parquet the caller inserts",
    },
    UnsupportedRoute {
        warehouse: "motherduck",
        route: "load_method external_stage",
        reason: "a caller's MotherDuck session sends rows from this machine and refuses load_method external_stage",
    },
    UnsupportedRoute {
        warehouse: "filesystem",
        route: "files target",
        reason: "a caller's session loads only into a warehouse; files targets write through SQLLoad's own connections",
    },
    UnsupportedRoute {
        warehouse: "databricks",
        route: DATABRICKS_ROUTE,
        reason: "a caller's session has no staging volume or external locations: SQLLoad reads the files itself and the caller loads its Parquet",
    },
    UnsupportedRoute {
        warehouse: "bigquery",
        route: DEFAULT_ROUTE,
        reason: "a caller's session reads no gs:// Parquet in place: SQLLoad reads it itself and the caller loads its Parquet",
    },
    UnsupportedRoute {
        warehouse: "clickhouse",
        route: DEFAULT_ROUTE,
        reason: "a caller's session reads no s3:// Parquet with s3(): SQLLoad reads it itself and the caller loads its Parquet",
    },
];
