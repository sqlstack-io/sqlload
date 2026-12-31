/// Keys every table setting may use, at source level or per table.
pub const TABLE_SETTING_KEYS: &[&str] = &[
    "write_strategy",
    "unique_key",
    "cursor_column",
    "cursor_start",
    "lookback",
    "lookahead",
    "lookback_from",
    "append_cursor_inclusive",
    "cursor_bounds",
    "null_cursor",
    "on_cursor_out_of_range",
    "contract",
    "on_schema_change",
    "auto_widen",
    "infer_types",
    "on_nonfinite",
    "on_sub_millisecond",
    "type_change_rebuild",
    "batch_size",
    "batch_concurrency",
    "checks",
    "engine",
    "order_by",
    "partition_by",
    "cluster_by",
    "primary_key",
    "table_settings",
    "header",
    "header_row",
    "column_names",
    "constant_columns",
    "on_duplicate_keys",
    "null_keys",
    "replace_key",
    "on_overlapping_files",
    "on_changed_files",
    "on_missing_partitions",
    "newest_by",
    "naming",
    "compat",
    "send",
    "rename",
    "on_duplicate_names",
    "timezone",
    "where",
    "row_id",
    "transform",
    "deletes",
    #[cfg(feature = "container-tests")]
    "test_loader_route",
];

/// The connection kinds whose keys SQLBuild shares, listed under the exported schema's `x-connection-keys`.
pub const SHARED_CONNECTION_KINDS: &[&str] = &[
    "snowflake",
    "databricks",
    "bigquery",
    "clickhouse",
    "postgres",
    "duckdb",
    "motherduck",
];
/// The exported tag of a key SQLBuild hands to SQLLoad.
pub const CONNECTION_OWNER: &str = "connection";
/// The exported tag of a key only SQLBuild reads.
pub const SQLBUILD_OWNER: &str = "sqlbuild";
/// The exported tag of a driver's key SQLBuild's models use and SQLLoad can't use yet.
pub const NOT_YET_IN_SQLLOAD_OWNER: &str = "not_in_sqlload_yet";
/// The exported tag of a key SQLLoad uses and SQLBuild's models can't use yet.
pub const NOT_YET_IN_SQLBUILD_OWNER: &str = "not_in_sqlbuild_yet";

/// Connection keys that were renamed, by connection kind: `(kind, old key, new key)`. A connection setting an old key is refused, naming the new one.
pub const RENAMED_CONNECTION_KEYS: &[(&str, &str, &str)] = &[
    ("databricks", "host", "server_hostname"),
    ("databricks", "warehouse_id", "http_path"),
];

/// Connection keys replaced by several others, by connection kind: `(kind, old key, what replaces it)`.
pub const REPLACED_CONNECTION_KEYS: &[(&str, &str, &str)] = &[(
    "snowflake",
    "auth",
    "the Snowflake connector's keys: private_key_file for a key pair, authenticator = \"programmatic_access_token\" with token, or authenticator = \"oauth_authorization_code\" with oauth_client_id, oauth_client_secret and oauth_redirect_uri",
)];

/// The Snowflake connector's `authenticator` for a password, which is also its default.
pub const SNOWFLAKE_PASSWORD_AUTHENTICATOR: &str = "snowflake";
/// The Snowflake connector's `authenticator` for a password with Duo MFA, whose token it can cache.
pub const SNOWFLAKE_PASSWORD_MFA_AUTHENTICATOR: &str = "username_password_mfa";
/// The Snowflake connector's `authenticator` for a key pair.
pub const SNOWFLAKE_KEY_PAIR_AUTHENTICATOR: &str = "snowflake_jwt";
/// The Snowflake connector's `authenticator` for a programmatic access token.
pub const SNOWFLAKE_PAT_AUTHENTICATOR: &str = "programmatic_access_token";
/// The Snowflake connector's `authenticator` for an OAuth access token obtained elsewhere, in `token`.
pub const SNOWFLAKE_OAUTH_TOKEN_AUTHENTICATOR: &str = "oauth";
/// The Snowflake connector's `authenticator` for OAuth client credentials.
pub const SNOWFLAKE_CLIENT_CREDENTIALS_AUTHENTICATOR: &str = "oauth_client_credentials";
/// The Snowflake connector's `authenticator` for OAuth in the browser.
pub const SNOWFLAKE_OAUTH_AUTHENTICATOR: &str = "oauth_authorization_code";
/// The Snowflake connector's `authenticator` for workload identity federation.
pub const SNOWFLAKE_WORKLOAD_IDENTITY_AUTHENTICATOR: &str = "workload_identity";

/// Every Snowflake `authenticator` SQLLoad signs in with, listed under the exported schema's `x-connection-values`; it refuses any other by name. Values are compared lowercased, as the connector ignores case, and a `private_key_file` or `private_key` signs in with the key pair whatever `authenticator` says.
pub const SNOWFLAKE_AUTHENTICATORS: &[&str] = &[
    SNOWFLAKE_PASSWORD_AUTHENTICATOR,
    SNOWFLAKE_PASSWORD_MFA_AUTHENTICATOR,
    SNOWFLAKE_KEY_PAIR_AUTHENTICATOR,
    SNOWFLAKE_PAT_AUTHENTICATOR,
    SNOWFLAKE_OAUTH_TOKEN_AUTHENTICATOR,
    SNOWFLAKE_CLIENT_CREDENTIALS_AUTHENTICATOR,
    SNOWFLAKE_OAUTH_AUTHENTICATOR,
    SNOWFLAKE_WORKLOAD_IDENTITY_AUTHENTICATOR,
];

/// The `http_path` prefixes of a Databricks SQL warehouse, before its ID.
pub const DATABRICKS_WAREHOUSE_PATHS: &[&str] = &["sql/1.0/warehouses/", "sql/1.0/endpoints/"];

/// The source key `destination_schema` replaced; `plan` refuses it, naming the new key.
pub const RENAMED_SCHEMA_KEY: &str = "schema";

/// Keys only a source may use.
pub const SOURCE_ONLY_KEYS: &[&str] = &[
    "kind",
    "connection",
    "description",
    "destination",
    "destination_schema",
    "include",
    "exclude",
    "new_tables",
    "table_name",
    "path",
    "format",
    "compression",
    "csv",
    "xlsx",
    "xml",
    "members",
    "pattern",
    "after_load",
    "order",
    "on_empty",
    "shape",
    "record_column",
    "destination_path",
    "partition_columns",
    "path_columns",
    "unmatched_paths",
    "relative_path_column",
    "copy_to_internal_stage",
    "in_place_only",
    "exclude_columns",
    "skip_tables_with_columns",
    "allow_columns",
    "mask_key",
    "tables",
    "publication",
    "slot",
    "cdc_mode",
    "batch_interval",
    "warehouse",
    "stage",
    "max_text_size",
    "max_binary_size",
    "long_column_threshold",
    "max_batch_memory",
    "project",
    "spreadsheet_id",
    "ranges",
];

/// Keys a Python source may set (`kind` is added by discovery), besides the table settings.
pub const PYTHON_SOURCE_KEYS: &[&str] = &[
    "kind",
    "connection",
    "description",
    "destination",
    "destination_schema",
    "table_name",
    "destination_path",
    "exclude_columns",
    "allow_columns",
    "mask_key",
    "shared_client",
    "parallel_tables",
    "tables",
];

/// Table settings only Python sources and tables take.
pub const PYTHON_SETTING_KEYS: &[&str] = &["allow_empty", "state"];

/// Table settings only `session` sources and their tables take.
pub const SESSION_SETTING_KEYS: &[&str] = &["allow_empty"];

/// The `kind` of a source that reads through a caller's session.
pub const SESSION_SOURCE_KIND: &str = "session";

/// Keys only a table may use.
pub const TABLE_ONLY_KEYS: &[&str] = &[
    "description",
    "name",
    "destination_path",
    "sql",
    "columns",
    "mask",
    "exclude_columns",
    "allow_columns",
    "flatten",
    "unnest",
    "max_depth",
    "parse",
    "deletes_from",
];

/// Top-level keys that mark a file as a loader project rather than an exporter configuration.
pub const PROJECT_MARKER_KEYS: &[&str] = &["connections", "targets", "sources"];

/// The placeholder every destination table name template must contain.
pub const TABLE_PLACEHOLDER: &str = "{table}";

/// The warehouse connection kinds a target may load into.
pub const WAREHOUSE_CONNECTION_KINDS: &[&str] = &[
    "snowflake",
    "databricks",
    "bigquery",
    "clickhouse",
    "duckdb",
    "motherduck",
    "postgres",
];

/// The connection kind of a ClickHouse server, whose targets name no database above their loader schema.
pub const CLICKHOUSE_CONNECTION_KIND: &str = "clickhouse";

/// The connection kinds a target writes files into.
pub const FILES_CONNECTION_KINDS: &[&str] = &["s3", "gcs", "filesystem"];

/// The files connection kinds a Python source may share with a files target, as they hold no credentials (a gcs connection holds the bucket's keys).
pub const SHAREABLE_CONNECTION_KINDS: &[&str] = &["s3", "filesystem"];

/// The table folder template of a files target that sets no `path`.
pub const DEFAULT_DESTINATION_PATH: &str = "{source}/{table}/";

/// The most Parquet footers `plan` reads for one files table unless the target sets `max_footer_reads`.
pub const DEFAULT_MAX_FOOTER_READS: usize = 100;

/// The Postgres port used when a connection sets none.
pub const DEFAULT_POSTGRES_PORT: u16 = 5432;

/// The ClickHouse user a connection that sets none signs in as.
pub const DEFAULT_CLICKHOUSE_USER: &str = "default";

/// The destination table name template used when a source sets none.
pub const DEFAULT_TABLE_NAME: &str = "{source}__{table}";

/// The destination table name template for a files source, which has one table.
pub const DEFAULT_FILES_TABLE_NAME: &str = "{source}";

/// The `batch_size` value that opts a table out of windows and ordered reads.
pub const WHOLE_BATCH: &str = "none";

/// The parts of an existing stage's name in a Snowflake connection's `load_method`: `DATABASE.SCHEMA.STAGE`.
pub const STAGE_NAME_PARTS: usize = 3;

/// The longest Postgres identifier, in bytes: a `postgres_cdc` slot or publication name.
pub const MAX_POSTGRES_NAME_BYTES: usize = 63;

/// The shortest `batch_interval` a `postgres_cdc` source takes.
pub const MIN_BATCH_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

/// The largest percentage a setting such as `max_row_drop` takes.
pub const MAX_PERCENT: u8 = 100;

/// The start of a MotherDuck database's path.
pub const MOTHERDUCK_PREFIX: &str = "md:";

/// The starts of a DuckDB path that opens MotherDuck: `md:` and its alias, matched in any case as DuckDB does.
pub const MOTHERDUCK_PREFIXES: &[&str] = &["md:", "motherduck:"];

/// The `flatten` word that flattens every object.
pub const FLATTEN_ALL: &str = "all";

/// How many levels down `unnest` makes child tables and `flatten` flattens objects when `max_depth` is not set: dlt's own default nesting limit (1.32.0).
pub const DEFAULT_MAX_DEPTH: u32 = 1000;

/// The most `batch_size` windows a table may read at once (`batch_concurrency`), each over its own source connection.
pub const MAX_BATCH_CONCURRENCY: usize = 16;

/// The connection kind of a Postgres connection.
pub const POSTGRES_KIND: &str = "postgres";
/// The environment variables libpq fills a connection's unset keys from, after its service: `(variable, key)`.
pub const POSTGRES_ENVIRONMENT_KEYS: &[(&str, &str)] = &[
    ("PGHOST", "host"),
    ("PGHOSTADDR", "hostaddr"),
    ("PGPORT", "port"),
    ("PGDATABASE", "dbname"),
    ("PGUSER", "user"),
    ("PGPASSWORD", "password"),
    ("PGOPTIONS", "options"),
    ("PGAPPNAME", "application_name"),
    ("PGSSLMODE", "sslmode"),
    ("PGSSLROOTCERT", "sslrootcert"),
    ("PGSSLCERT", "sslcert"),
    ("PGSSLKEY", "sslkey"),
    ("PGCONNECT_TIMEOUT", "connect_timeout"),
    ("PGTARGETSESSIONATTRS", "target_session_attrs"),
    ("PGLOADBALANCEHOSTS", "load_balance_hosts"),
];
/// The key naming each host's numeric address, which a bastion connection doesn't take from `PGHOSTADDR`.
pub const POSTGRES_HOSTADDR_KEY: &str = "hostaddr";
/// The port key, which takes text when it lists one port per host.
pub const POSTGRES_PORT_KEY: &str = "port";
/// The key naming a role every session acts as, which libpq doesn't take, so a service file can't set it.
pub const POSTGRES_ROLE_KEY: &str = "role";
/// The environment variable naming a service when the connection names none.
pub const PG_SERVICE_VARIABLE: &str = "PGSERVICE";
/// The host when neither the connection, its service nor `PGHOST` names one: the Unix socket folder SQLBuild's Postgres driver defaults to (the distribution packages' folder on Linux, libpq's own `/tmp` elsewhere), or `localhost` on Windows, which has no socket.
pub const PG_DEFAULT_HOST: &str = if cfg!(windows) {
    "localhost"
} else if cfg!(target_os = "linux") {
    "/var/run/postgresql"
} else {
    "/tmp"
};
/// The environment variable holding the signed-in account's name on Windows, libpq's user when none is named.
pub const WINDOWS_USER_VARIABLE: &str = "USERNAME";

/// libpq's numeric connection keys, which a service file gives as text.
pub const POSTGRES_INTEGER_KEYS: &[&str] = &[
    "port",
    "connect_timeout",
    "keepalives",
    "keepalives_idle",
    "keepalives_interval",
    "keepalives_count",
    "tcp_user_timeout",
];
/// A person's libpq service file, in their home folder.
pub const PG_SERVICE_FILE_NAME: &str = ".pg_service.conf";
/// The system's libpq service file, in `PGSYSCONFDIR`.
pub const PG_SYSTEM_SERVICE_FILE_NAME: &str = "pg_service.conf";
/// A person's libpq password file: `.pgpass` in the home folder, `pgpass.conf` on Windows.
pub const PG_PASSFILE_NAME: &str = if cfg!(windows) {
    "pgpass.conf"
} else {
    ".pgpass"
};
/// The folder libpq keeps a person's certificates in, under the folder [`PG_PASSFILE_NAME`] is in: `~/.postgresql`, or `%APPDATA%\\postgresql` itself on Windows.
pub const PG_TLS_FOLDER: &str = if cfg!(windows) { "" } else { ".postgresql" };
/// libpq's default CA certificates, in [`PG_TLS_FOLDER`].
pub const PG_ROOT_CERT_NAME: &str = "root.crt";
/// libpq's default client certificate, in [`PG_TLS_FOLDER`].
pub const PG_CLIENT_CERT_NAME: &str = "postgresql.crt";
/// libpq's default client key, in [`PG_TLS_FOLDER`].
pub const PG_CLIENT_KEY_NAME: &str = "postgresql.key";
/// The `sslmode` `sslrootcert = "system"` defaults to and requires, as in libpq.
pub const SYSTEM_ROOTS_MODE: &str = "verify-full";
/// The folder under `%APPDATA%` libpq keeps a person's files in on Windows.
pub const WINDOWS_PG_FOLDER: &str = "postgresql";
/// A password file field that matches any value.
pub const PASSFILE_ANY: &str = "*";
/// The host a password file names for a Unix socket connection.
pub const PASSFILE_LOCAL_HOST: &str = "localhost";

/// The fields of a password file line matched before its password: host, port, database and user.
pub const PASSFILE_MATCHED_FIELDS: usize = 4;

/// Snowflake session parameters SQLLoad sets itself, or that change how its statements behave: the form results come back in, which SQLLoad reads; how loaded text becomes values, and how names resolve; and whether its statements commit.
pub const SQLLOAD_SNOWFLAKE_PARAMETERS: &[&str] = &[
    "TIMEZONE",
    "MULTI_STATEMENT_COUNT",
    "STATEMENT_TIMEOUT_IN_SECONDS",
    "PYTHON_CONNECTOR_QUERY_RESULT_FORMAT",
    "AUTOCOMMIT",
    "DATE_INPUT_FORMAT",
    "TIME_INPUT_FORMAT",
    "TIMESTAMP_INPUT_FORMAT",
    "BINARY_INPUT_FORMAT",
    "TIMESTAMP_TYPE_MAPPING",
    "QUOTED_IDENTIFIERS_IGNORE_CASE",
    "GEOGRAPHY_OUTPUT_FORMAT",
    "GEOMETRY_OUTPUT_FORMAT",
    "ROWS_PER_RESULTSET",
    "DATE_OUTPUT_FORMAT",
    "TIME_OUTPUT_FORMAT",
    "TIMESTAMP_OUTPUT_FORMAT",
    "TIMESTAMP_LTZ_OUTPUT_FORMAT",
    "TIMESTAMP_NTZ_OUTPUT_FORMAT",
    "TIMESTAMP_TZ_OUTPUT_FORMAT",
    "BINARY_OUTPUT_FORMAT",
];
/// The session parameters Snowflake's SQL API takes that leave results in SQLLoad's form; it refuses others with error 391917.
pub const SQL_API_SESSION_PARAMETERS: &[&str] =
    &["QUERY_TAG", "USE_CACHED_RESULT", "CLIENT_RESULT_CHUNK_SIZE"];
