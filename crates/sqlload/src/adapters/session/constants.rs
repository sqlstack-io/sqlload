//! What a caller's session cannot do that SQLLoad's own connection to the same warehouse can.

use crate::adapters::session::models::{Primitive, SessionCalls, UnsupportedRoute};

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

/// The connection kinds, as [`SessionConnection::kind`](crate::adapters::session::models::SessionConnection::kind) spells them, whose caller's sessions a `session` source reads: DuckDB and MotherDuck unload a query to Parquet files on this machine with `COPY ... TO`; Snowflake unloads it to the user stage with `COPY INTO @~/...`, and the session downloads the files here (`stage_files`); BigQuery and Databricks sessions read it with their client's bulk Arrow read and write it here as Arrow files (`query_arrow`).
pub const SOURCE_SESSION_KINDS: &[&str] = &[
    "duckdb",
    "motherduck",
    "snowflake",
    "bigquery",
    "databricks",
];

/// The route a Snowflake, BigQuery or Databricks session takes when a `session` source reads through it.
pub const SESSION_SOURCE_ROUTE: &str = "sources read through the session";

/// The route a ClickHouse or DuckDB session takes when its destination reads a files source's files from S3 itself.
pub const IN_PLACE_ROUTE: &str = "files read in place";

/// What a Databricks session's `remove_volume_directory` enables: the folders each load stages its files in are removed once emptied, rather than left in the volume for every later run's stale-folder cleanup to list again.
pub const VOLUME_FOLDERS_ROUTE: &str = "emptied staging folders removed";

/// The calls a caller's session on each warehouse needs, by connection kind; the session test fails when a warehouse asks for a call not listed here, or a listed one stops mattering.
pub const SESSION_CALLS: &[SessionCalls] = &[
    SessionCalls {
        warehouse: "duckdb",
        required: &[],
        optional: &[(Primitive::ExecuteBound, IN_PLACE_ROUTE)],
    },
    SessionCalls {
        warehouse: "motherduck",
        required: &[],
        optional: &[(Primitive::ExecuteBound, IN_PLACE_ROUTE)],
    },
    SessionCalls {
        warehouse: "snowflake",
        required: &[Primitive::NamedRows],
        optional: &[(Primitive::StageFiles, SESSION_SOURCE_ROUTE)],
    },
    SessionCalls {
        warehouse: "databricks",
        required: &[Primitive::NamedRows, Primitive::VolumeFiles],
        optional: &[
            (Primitive::QueryArrow, SESSION_SOURCE_ROUTE),
            (Primitive::RemoveVolumeDirectory, VOLUME_FOLDERS_ROUTE),
        ],
    },
    SessionCalls {
        warehouse: "bigquery",
        required: &[Primitive::LoadParquet, Primitive::BigQueryApi],
        optional: &[(Primitive::QueryArrow, SESSION_SOURCE_ROUTE)],
    },
    SessionCalls {
        warehouse: "clickhouse",
        required: &[Primitive::CopyIn],
        optional: &[(Primitive::WriteRows, IN_PLACE_ROUTE)],
    },
    SessionCalls {
        warehouse: "postgres",
        required: &[Primitive::CopyIn],
        optional: &[],
    },
];
