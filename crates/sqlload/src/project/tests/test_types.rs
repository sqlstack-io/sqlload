use crate::project::models::ProjectConfig;

pub(crate) struct ParseProjectTestCase {
    pub(crate) description: &'static str,
    /// Reads the value under test from the parsed project, as debug text.
    pub(crate) read: fn(&ProjectConfig) -> String,
    pub(crate) expected_value: &'static str,
}

pub(crate) struct ParseProjectErrorTestCase {
    pub(crate) description: &'static str,
    pub(crate) text: &'static str,
    /// Text the error message must contain.
    pub(crate) expected_message: &'static str,
}

pub(crate) struct IsProjectTestCase {
    pub(crate) description: &'static str,
    pub(crate) text: &'static str,
    pub(crate) expected_is_project: bool,
}

pub(crate) struct ParsePythonProjectTestCase {
    pub(crate) description: &'static str,
    /// TOML after the shared connections and target.
    pub(crate) toml: &'static str,
    /// The discovered Python sources, as the host's JSON.
    pub(crate) sources: &'static str,
    /// Reads the value under test from the parsed project, as debug text.
    pub(crate) read: fn(&crate::project::models::ProjectConfig) -> String,
    /// The value read, or text the error message must contain.
    pub(crate) expected_value: Result<&'static str, &'static str>,
}

/// A setting's path in the project file, and the `file:line` it is written at.
pub(crate) struct ConfigAtTestCase {
    pub(crate) description: &'static str,
    pub(crate) path: &'static [&'static str],
    pub(crate) expected_at: Option<&'static str>,
}

/// A connection, and the `${ENV:NAME}` variables its settings read.
pub(crate) struct ConnectionVariablesTestCase {
    pub(crate) description: &'static str,
    pub(crate) connection: &'static str,
    pub(crate) expected_variables: &'static [&'static str],
}

/// A Snowflake connection's `load_method` and the bucket connection its stage takes keys from.
pub(crate) struct SnowflakeStageTestCase {
    pub(crate) description: &'static str,
    pub(crate) text: String,
    /// The stage URL in the named connection's bucket (`Some(None)` when it names none); `None` when the project is refused.
    pub(crate) expected_location: Option<Option<crate::store_paths::models::Location>>,
    /// Text the error message must contain; empty when there is none.
    pub(crate) expected_error: &'static str,
}

/// A MotherDuck connection's `load_method` and where it stages.
pub(crate) struct MotherDuckStageTestCase {
    pub(crate) description: &'static str,
    pub(crate) text: String,
    /// The stage and whether it keeps its files (`Some(None)` for a `local` load); `None` when the project is refused.
    pub(crate) expected_stage: Option<Option<(crate::store_paths::models::Location, bool)>>,
    /// Text the error message must contain; empty when there is none.
    pub(crate) expected_error: &'static str,
}

/// One check of the exported schema: text it must or must not contain.
pub(crate) struct ConfigSchemaTestCase {
    pub(crate) description: &'static str,
    pub(crate) text: &'static str,
    pub(crate) expected_present: bool,
}

/// Snowflake `authenticator` values, and whether SQLLoad's sign-in refuses each as one it doesn't sign in with.
pub(crate) struct ExportedAuthenticatorTestCase {
    pub(crate) description: &'static str,
    pub(crate) authenticators: Vec<String>,
    pub(crate) expected_refused: bool,
}

pub(crate) struct PostgresAddressTestCase {
    pub(crate) description: &'static str,
    pub(crate) connection: &'static str,
    pub(crate) expected_database: &'static str,
}

pub(crate) struct PostgresServersTestCase {
    pub(crate) description: &'static str,
    pub(crate) connection: &'static str,
    /// libpq's `PG*` variables set.
    pub(crate) environment: &'static [(&'static str, &'static str)],
    /// Each server as `host[@hostaddr]:port`, comma-separated (`{default}` for libpq's default host), or text the problem contains.
    pub(crate) expected_servers: &'static str,
}

pub(crate) struct DatabricksWarehouseIdTestCase {
    pub(crate) description: &'static str,
    pub(crate) http_path: &'static str,
    /// The warehouse ID, or text the problem contains.
    pub(crate) expected_outcome: &'static str,
}

pub(crate) struct BigQueryKeyTestCase {
    pub(crate) description: &'static str,
    pub(crate) service_account_key: Option<&'static str>,
    pub(crate) credentials_file: Option<&'static str>,
    /// The key's text, `<none>` when there is no key, or text the problem contains.
    pub(crate) expected_outcome: &'static str,
}

pub(crate) struct SnowflakeAuthTestCase {
    pub(crate) description: &'static str,
    /// The connection's sign-in keys, after `kind`, `account` and `user`.
    pub(crate) keys: &'static str,
    /// The sign-in it reads as, in its debug form with secrets redacted, or text the refusal contains.
    pub(crate) expected_outcome: &'static str,
}

/// A connection kind whose keys the shared registry lists.
pub(crate) struct ConnectionKeyDriftTestCase {
    pub(crate) description: &'static str,
    pub(crate) kind: &'static str,
    /// Keys the registry tags as keys SQLLoad uses that the connection type's schema doesn't name, such as a serde alias.
    pub(crate) expected_unlisted: &'static [&'static str],
}

/// A Postgres connection's libpq session settings and what SQLLoad's sessions use.
pub(crate) struct PostgresSessionTestCase {
    pub(crate) description: &'static str,
    pub(crate) connection: &'static str,
    pub(crate) expected_application_name: &'static str,
    pub(crate) expected_connect_timeout_secs: Option<u64>,
    pub(crate) expected_options: &'static str,
    pub(crate) expected_tunes_tcp: bool,
    /// Keepalive idle and interval seconds and count, as the socket gets them.
    pub(crate) expected_keepalive_tuning: (Option<u64>, Option<u64>, Option<u32>),
}

/// A Postgres connection read with libpq's service and password files beside it.
#[cfg(unix)]
pub(crate) struct LibpqFilesTestCase {
    pub(crate) description: &'static str,
    pub(crate) connection: &'static str,
    pub(crate) service_file: &'static str,
    pub(crate) passfile: &'static str,
    /// The password file's permissions (Unix).
    pub(crate) passfile_mode: u32,
    /// `PGPASSFILE`, with `{folder}` for the case's folder; unset when `None`.
    pub(crate) pgpassfile: Option<&'static str>,
    /// The database a target connects to instead of the connection's, when it names one.
    pub(crate) target_database: Option<&'static str>,
    /// Environment variables beyond the case's files, such as `PGHOST`; every other one is unset.
    pub(crate) environment: &'static [(&'static str, &'static str)],
    /// The address as `host port user database password`, or text the problem contains; `{default_host}` and `{default_user}` stand for the host and user used when none is named.
    pub(crate) expected_outcome: &'static str,
}

/// A Snowflake connection's session settings and what its sessions use.
pub(crate) struct ClickHouseDsnTestCase {
    pub(crate) description: &'static str,
    pub(crate) connection: &'static str,
    /// The connection as `host port user password database secure verify`, `-` for unset, or text the problem contains.
    pub(crate) expected_outcome: &'static str,
}

pub(crate) struct SnowflakeSettingsTestCase {
    pub(crate) description: &'static str,
    pub(crate) connection: &'static str,
    /// The parameters as `NAME=value` joined with `,` and the two timeouts in seconds (`-` for unset), or text the problem contains.
    pub(crate) expected_outcome: &'static str,
}

pub(crate) struct TlsDefaultsTestCase {
    pub(crate) description: &'static str,
    pub(crate) connection: &'static str,
    /// Files made in the case's `~/.postgresql`.
    pub(crate) files: &'static [&'static str],
    /// libpq's `PG*` variables set.
    pub(crate) environment: &'static [(&'static str, &'static str)],
    /// The TLS settings as `mode root cert key`, `~` for the case's home folder and `-` for unset, or text the problem contains.
    pub(crate) expected_outcome: &'static str,
}

pub(crate) struct DatabricksSignInTestCase {
    pub(crate) description: &'static str,
    /// A project's `[connections.db]`.
    pub(crate) connection: &'static str,
    /// Text the sign-in's debug form contains (secrets show redacted), or text the problem contains.
    pub(crate) expected_outcome: &'static str,
}

pub(crate) struct UnbuiltDestinationTestCase {
    pub(crate) description: &'static str,
    /// A project whose target `out` loads into the connection under test.
    pub(crate) project: &'static str,
    /// Whether this build of SQLLoad has its `duckdb` feature.
    pub(crate) duckdb_built: bool,
    /// The target's problems, one per line; empty when the target is writable.
    pub(crate) expected_outcome: &'static str,
}
