//! What a caller's session cannot do that SQLLoad's own connection to the same warehouse can.

use crate::adapters::session::models::UnsupportedRoute;

/// The route a session on BigQuery takes for every table, as `UNSUPPORTED_ROUTES` names it.
pub const DEFAULT_ROUTE: &str = "default";
/// The route a MotherDuck session takes, sending rows from this machine.
pub const MOTHERDUCK_ROUTE: &str = "load_method local";
/// The route a Databricks session takes in place of the staging volume and external locations.
pub const DATABRICKS_ROUTE: &str = "volume and external locations";
/// The route a Snowflake session takes with an existing external stage.
pub const SNOWFLAKE_STAGE_ROUTE: &str = "load_method external_stage name";

/// Every route SQLLoad's own connection to a warehouse takes that a caller's session on that warehouse does not, with why. The session parity test fails when a route differs and is not listed here, and when a listed one no longer differs, so the list only shrinks.
pub const UNSUPPORTED_ROUTES: &[UnsupportedRoute] = &[
    UnsupportedRoute {
        warehouse: "snowflake",
        route: "load_method streaming",
        reason: "Snowpipe Streaming signs in with SQLLoad's own credentials, which a caller's session does not give",
    },
    UnsupportedRoute {
        warehouse: "motherduck",
        route: "load_method external_stage",
        reason: "a caller's MotherDuck session sends rows from this machine: its options cannot name the s3 or gcs connection SQLLoad writes the stage's chunks with",
    },
    UnsupportedRoute {
        warehouse: "filesystem",
        route: "files target",
        reason: "a caller's session loads only into a warehouse; files targets write through SQLLoad's own connections",
    },
];
