//! What a caller's session cannot do that SQLLoad's own connection to the same warehouse can.

use crate::adapters::session::models::UnsupportedRoute;

/// The session stages every batch itself and takes only an existing external stage.
const SESSION_STAGES_ITSELF: &str = "a caller's session stages every batch through the user stage @~ itself and takes no load_method but an existing external stage";

/// Every route SQLLoad's own connection to a warehouse takes that a caller's session on that
/// warehouse does not, with why. The session parity test fails when a route differs and is not
/// listed here, and when a listed one no longer differs, so the list only shrinks.
pub const UNSUPPORTED_ROUTES: &[UnsupportedRoute] = &[
    UnsupportedRoute {
        warehouse: "snowflake",
        route: "load_method external_stage storage_integration",
        reason: "a caller's session takes only an existing stage's name; SQLLoad creates no stage through a caller's connection",
    },
    UnsupportedRoute {
        warehouse: "snowflake",
        route: "load_method external_stage name",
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
        route: "default",
        reason: "a caller's session reads no files in place: SQLLoad reads s3://, gs:// and local Parquet itself and sends the rows",
    },
    UnsupportedRoute {
        warehouse: "motherduck",
        route: "load_method local",
        reason: "a caller's session reads no files in place: SQLLoad reads s3:// and gs:// Parquet itself, and sends rows as local Parquet the caller inserts",
    },
    UnsupportedRoute {
        warehouse: "motherduck",
        route: "load_method external_stage",
        reason: "a caller's session takes only Snowflake's load_method, which has no MotherDuck stage",
    },
    UnsupportedRoute {
        warehouse: "filesystem",
        route: "files target",
        reason: "a caller's session loads only into a warehouse; files targets write through SQLLoad's own connections",
    },
    UnsupportedRoute {
        warehouse: "databricks",
        route: "volume and external locations",
        reason: "a caller's session has no staging volume or external locations: SQLLoad reads the files itself and the caller loads its Parquet",
    },
    UnsupportedRoute {
        warehouse: "bigquery",
        route: "default",
        reason: "a caller's session reads no gs:// Parquet in place: SQLLoad reads it itself and the caller loads its Parquet",
    },
    UnsupportedRoute {
        warehouse: "clickhouse",
        route: "default",
        reason: "a caller's session reads no s3:// Parquet with s3(): SQLLoad reads it itself and the caller loads its Parquet",
    },
];
