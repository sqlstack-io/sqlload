use crate::project::main::snowflake_auth::snowflake_auth;
use crate::project::models::ConnectionConfig;

/// A project using every section, with `${...}` references.
pub(crate) const PROJECT: &str = r#"
default_target = "dev"

[connections.warehouse]
kind = "snowflake"
account = "acct"
user = "LOADER"
private_key_file = "${ENV:KEY_FILE}"
database = "ANALYTICS"
load_method = { type = "internal_user_stage" }

[connections.app_pg]
kind = "postgres"
host = "localhost"
user = "reader"
password = "${ENV:PG_PASSWORD}"
dbname = "app"

[connections.bq]
kind = "bigquery"
location = "europe-west2"
service_account_key = "${ENV:SA_KEY}"

[targets.dev]
connection = "warehouse"
loader_schema = "DEV_SQLLOAD"

[sources.app]
kind = "postgres"
connection = "app_pg"
include = ["public.*"]
exclude = ["public.audit_*"]
new_tables = "skip"
exclude_columns = ["*email*"]
write_strategy = "merge"
unique_key = "id"
lookback = "1h"

[sources.app.tables."public.accounts"]
write_strategy = "replace"
columns = { balance = "decimal(18,2)" }
type_change_rebuild = "allow"
checks = { unique = ["id"], not_null = ["id"], max_row_drop = "20%", warn = ["max_row_drop"] }

[sources.app.tables."public.events"]
write_strategy = "delete_insert"
cursor_column = "updated_at"
unique_key = ["event_id", "line_no"]
"#;

/// A project writing Postgres tables as Parquet files to a directory.
pub(crate) const FILES_PROJECT: &str = r#"
[connections.app_pg]
kind = "postgres"
host = "localhost"
user = "reader"
dbname = "app"

[connections.lake]
kind = "filesystem"
root = "/data/lake"

[targets.lake]
connection = "lake"

[sources.app]
kind = "postgres"
connection = "app_pg"
include = ["public.*"]
destination_path = "shop/{table}/"

[sources.app.tables."public.events"]
destination_path = "shop/{table}/day={cursor:date}/"
cursor_column = "created_at"

[sources.events]
kind = "files"
connection = "lake"
path = "events/"
format = "csv"
compression = "zstd"
csv = { delimiter = ";", null_values = ["NA", ""] }
"#;

/// Connections and a target that the error cases' sources can refer to.
pub(crate) const CONNECTIONS: &str = "[connections.wh]\nkind = \"duckdb\"\ndatabase = \":memory:\"\n[connections.pg]\nkind = \"postgres\"\nhost = \"h\"\nuser = \"u\"\ndbname = \"d\"\n[targets.dev]\nconnection = \"wh\"\nloader_schema = \"RAW\"\n";

/// A Snowflake connection no target uses, and a source on it with one query table read in a window around now.
pub(crate) const SNOWFLAKE_SOURCE: &str = r#"
[connections.sf]
kind = "snowflake"
account = "a"
user = "u"
authenticator = "programmatic_access_token"
token = "t"
database = "D"

[sources.marts]
kind = "snowflake"
connection = "sf"
warehouse = "EXPORT_WH"

[sources.marts.tables.current]
description = "d"
sql = "SELECT * FROM MARTS.EVENTS"
cursor_column = "event_date"
lookback = "7d"
lookahead = "7d"
lookback_from = "now"
"#;

/// Every `${ENV:NAME}` resolves to `<NAME>`; libpq's own variables are empty, as [`no_libpq_environment`] gives them.
pub(crate) fn environment(name: &str) -> Option<String> {
    no_libpq_environment(name).or_else(|| Some(format!("<{name}>")))
}

/// Empty for libpq's variables that fill in a Postgres connection, such as `PGHOST` and `PGSERVICE`, which counts as unset, so neither a test nor the shell running it gives a connection more than it sets; `None`, the process environment, for every other name.
pub(crate) fn no_libpq_environment(name: &str) -> Option<String> {
    let libpq = crate::project::constants::POSTGRES_ENVIRONMENT_KEYS
        .iter()
        .any(|(variable, _)| *variable == name)
        || name == crate::project::constants::PG_SERVICE_VARIABLE;
    Some(String::new()).filter(|_| libpq)
}

/// `toml` after [`CONNECTIONS`] parsed with the Python `sources` (the host's JSON), and the value `read` takes from it.
pub(crate) fn parse_with_python(
    toml: &str,
    sources: &str,
    read: fn(&crate::project::models::ProjectConfig) -> String,
) -> Result<String, String> {
    let python: Vec<crate::python_sources::models::PythonSource> =
        serde_json::from_str(sources).map_err(|error| error.to_string())?;
    crate::project::main::parse_python_project::parse_python_project(
        &format!("{CONNECTIONS}{toml}"),
        &environment,
        (&python, std::collections::BTreeMap::new()),
    )
    .map(|project| read(&project))
    .map_err(|error| error.to_string())
}

/// An `s3` connection to the bucket `lake`, in `eu-west-1`.
pub(crate) const LAKE: &str =
    "[connections.lake]\nkind = \"s3\"\nbucket = \"lake\"\nregion = \"eu-west-1\"\n";

/// A project loading into Snowflake connection `wh` with `load_method`, and the connections in `more`.
pub(crate) fn sf_stage(load_method: &str, more: &str) -> String {
    format!(
        "[connections.wh]\nkind = \"snowflake\"\naccount = \"a\"\nuser = \"u\"\nauthenticator = \"programmatic_access_token\"\ntoken = \"t\"\ndatabase = \"D\"\nload_method = {load_method}\n{more}[targets.dev]\nconnection = \"wh\"\nloader_schema = \"RAW\"\n"
    )
}

/// A project loading into MotherDuck connection `md` with `load_method`, and the connections in `more`.
pub(crate) fn md_stage(load_method: &str, more: &str) -> String {
    format!(
        "[connections.md]\nkind = \"motherduck\"\ndatabase = \"shop\"\nload_method = {load_method}\n{more}[targets.dev]\nconnection = \"md\"\nloader_schema = \"raw\"\n"
    )
}

/// The stage URL in the bucket of the connection Snowflake connection `wh`'s `load_method` names, if any.
pub(crate) fn sf_stage_location(
    project: &crate::project::models::ProjectConfig,
) -> Result<Option<crate::store_paths::models::Location>, String> {
    let Some(crate::project::models::ConnectionConfig::Snowflake {
        load_method: Some(load_method),
        ..
    }) = project.connections.get("wh")
    else {
        return Err("no Snowflake load_method".to_owned());
    };
    crate::project::main::snowflake_stage_location::snowflake_stage_location(
        project,
        "",
        load_method,
    )
}

/// The sign-in a Snowflake connection with sign-in `keys` reads as, in its debug form (secrets redacted), or why it is refused.
pub(crate) fn snowflake_auth_outcome(keys: &str) -> String {
    snowflake_auth_outcome_without_user(&format!("user = \"u\"\n{keys}"))
}

/// As [`snowflake_auth_outcome`], for a connection whose `keys` set its user or not.
pub(crate) fn snowflake_auth_outcome_without_user(keys: &str) -> String {
    let text = format!("kind = \"snowflake\"\naccount = \"a\"\n{keys}\n");
    toml::from_str::<ConnectionConfig>(&text)
        .map_err(|error| error.to_string())
        .and_then(|connection| snowflake_auth(&connection))
        .map_or_else(|problem| problem, |auth| format!("{auth:?}"))
}

/// For a `kind` connection: the keys its schema names that the shared registry doesn't tag as keys SQLLoad uses, and the registry's keys SQLLoad uses that its schema doesn't name.
pub(crate) fn connection_key_drift(kind: &str) -> (Vec<String>, Vec<String>) {
    let schema = crate::project::main::config_schema::config_schema();
    let variants = schema["$defs"]["ConnectionConfig"]["oneOf"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let properties: Vec<String> = variants
        .iter()
        .filter(|variant| variant["properties"]["kind"]["const"] == kind)
        .flat_map(|variant| {
            variant["properties"]
                .as_object()
                .cloned()
                .unwrap_or_default()
                .into_iter()
        })
        .map(|(key, _)| key)
        .filter(|key| key != "kind")
        .collect();
    let tagged: Vec<String> =
        sqlload_auth::connection_keys::main::connection_keys::connection_keys(kind)
            .into_iter()
            .filter(|key| {
                [
                    sqlload_auth::connection_keys::models::KeyOwner::Connection,
                    sqlload_auth::connection_keys::models::KeyOwner::NotYetInSqlBuild,
                ]
                .contains(&key.owner)
            })
            .map(|key| key.key.to_owned())
            .collect();
    let untagged = properties
        .iter()
        .filter(|key| !tagged.contains(key))
        .cloned()
        .collect();
    let unlisted = tagged
        .iter()
        .filter(|key| !properties.contains(key))
        .cloned()
        .collect();
    (untagged, unlisted)
}

/// `test_case`'s connection `app` parsed with its service file at `PGSERVICEFILE` and its password file as `.pgpass` in `HOME`, and no other environment variable than its `environment` (`PGSYSCONFDIR` names an empty folder, an empty `PGPASSFILE` is unset): its address as `host port user database password`, or the problem. Unix only, as it sets the password file's permissions; run as a user other than root, who can open a file of mode 000.
#[cfg(unix)]
pub(crate) fn libpq_files_outcome(
    test_case: &crate::project::tests::test_types::LibpqFilesTestCase,
) -> String {
    use std::os::unix::fs::PermissionsExt;
    let folder = tempfile::tempdir().expect("temporary folder");
    let service_file = folder.path().join("services.conf");
    std::fs::write(&service_file, test_case.service_file).expect("service file");
    let passfile = folder.path().join(".pgpass");
    std::fs::write(&passfile, test_case.passfile).expect("password file");
    std::fs::set_permissions(
        &passfile,
        std::fs::Permissions::from_mode(test_case.passfile_mode),
    )
    .expect("password file permissions");
    let home = folder.path().display().to_string();
    let services = service_file.display().to_string();
    let mut variables = vec![
        ("HOME", home.clone()),
        ("PGSERVICEFILE", services),
        (
            "PGSYSCONFDIR",
            folder.path().join("system").display().to_string(),
        ),
        (
            "PGPASSFILE",
            test_case
                .pgpassfile
                .map_or_else(String::new, |path| path.replace("{folder}", &home)),
        ),
    ];
    variables.extend(
        test_case
            .environment
            .iter()
            .map(|(name, value)| (*name, (*value).to_owned())),
    );
    let lookup = |name: &str| {
        variables
            .iter()
            .find(|(variable, _)| *variable == name)
            .map(|(_, value)| value.clone())
            .or_else(|| no_libpq_environment(name))
    };
    let text = test_case.connection.replace("{folder}", &home);
    crate::project::main::parse_project::parse_project(&text, &lookup)
        .map_err(|error| error.to_string())
        .and_then(|project| {
            crate::project::main::postgres_address::postgres_address(&project, "app").map(
                |mut address| {
                    address.database = test_case.target_database.unwrap_or(address.database);
                    format!(
                        "{} {} {} {} {}",
                        address.host,
                        address.port,
                        address.user,
                        address.database,
                        crate::project::main::postgres_password::postgres_password(&address)
                            .unwrap_or_else(|| "-".to_owned())
                    )
                },
            )
        })
        .unwrap_or_else(|problem| problem)
}

/// Snowflake connection `sf` of `connection`'s session settings as `NAME=value,... login network`, or the problem parsing reports.
pub(crate) fn snowflake_settings_outcome(connection: &str) -> String {
    let parsed = crate::project::main::parse_project::parse_project(connection, &|_| None)
        .map_err(|error| error.to_string());
    let settings = parsed.and_then(|project| {
        project
            .connections
            .get("sf")
            .map(crate::project::main::snowflake_settings::snowflake_settings)
            .unwrap_or_else(|| Err("no connection sf".to_owned()))
    });
    let seconds = |limit: Option<std::time::Duration>| {
        limit.map_or_else(|| "-".to_owned(), |limit| limit.as_secs().to_string())
    };
    settings
        .map(|settings| {
            let parameters: Vec<String> = settings
                .session_parameters
                .iter()
                .map(|(name, value)| format!("{name}={value}"))
                .collect();
            format!(
                "{} {} {}",
                parameters.join(","),
                seconds(settings.login_timeout),
                seconds(settings.network_timeout)
            )
        })
        .unwrap_or_else(|problem| problem)
}

/// The folder libpq's personal files are in, from this process's environment: `APPDATA`'s `postgresql` folder.
#[cfg(windows)]
fn personal_folder() -> Option<std::path::PathBuf> {
    std::env::var_os("APPDATA").map(|folder| {
        std::path::Path::new(&folder).join(crate::project::constants::WINDOWS_PG_FOLDER)
    })
}

/// The folder libpq's personal files are in, from this process's environment: `HOME`.
#[cfg(not(windows))]
fn personal_folder() -> Option<std::path::PathBuf> {
    std::env::var_os("HOME").map(std::path::PathBuf::from)
}

/// The personal service file libpq reads in this process's environment, as text an error listing it contains: `PGSERVICEFILE`, else `.pg_service.conf` in [`personal_folder`]; empty when neither is set.
pub(crate) fn process_service_file() -> String {
    std::env::var_os("PGSERVICEFILE")
        .map(std::path::PathBuf::from)
        .or_else(|| {
            personal_folder()
                .map(|folder| folder.join(crate::project::constants::PG_SERVICE_FILE_NAME))
        })
        .map(|file| file.display().to_string())
        .unwrap_or_default()
}

/// The project holding `test_case`'s Postgres connection `app`, read with its environment.
pub(crate) fn listed_project(
    test_case: &crate::project::tests::test_types::PostgresServersTestCase,
) -> crate::project::models::ProjectConfig {
    let text = format!(
        "[connections.app]\nkind = \"postgres\"\nuser = \"u\"\n{}",
        test_case.connection
    );
    let lookup = |name: &str| {
        test_case
            .environment
            .iter()
            .find(|(variable, _)| *variable == name)
            .map(|(_, value)| (*value).to_owned())
    };
    crate::project::main::parse_project::parse_project(&text, &lookup)
        .unwrap_or_else(|error| panic!("{}: {error}", test_case.description))
}

/// `address`'s servers as `host[@hostaddr]:port`, comma-separated.
pub(crate) fn shown_servers(
    address: &crate::postgres_source::models::PostgresAddress<'_>,
) -> String {
    let shown: Vec<String> = address
        .servers
        .iter()
        .map(|server| {
            let hostaddr = server
                .hostaddr
                .map(|ip| format!("@{ip}"))
                .unwrap_or_default();
            format!("{}{hostaddr}:{}", server.host, server.port)
        })
        .collect();
    shown.join(",")
}

/// Postgres connection `app` of `test_case`'s TLS settings as `mode root cert key`, with `~` for the case's home folder and `-` for unset, or the problem reading it.
pub(crate) fn tls_defaults_outcome(
    test_case: &crate::project::tests::test_types::TlsDefaultsTestCase,
) -> String {
    let home = tempfile::tempdir().expect("temporary folder");
    let folder = home.path().join(".postgresql");
    std::fs::create_dir(&folder).expect("certificate folder");
    for name in test_case.files {
        std::fs::write(folder.join(name), "").expect("certificate file");
    }
    let home_text = home.path().display().to_string();
    let lookup = |name: &str| {
        test_case
            .environment
            .iter()
            .find(|(variable, _)| *variable == name)
            .map(|(_, value)| (*value).to_owned())
            .or_else(|| (name == "HOME").then(|| home_text.clone()))
            .or_else(|| no_libpq_environment(name))
    };
    let shown = |path: Option<&std::path::Path>| {
        path.map_or_else(
            || "-".to_owned(),
            |path| path.display().to_string().replace(&home_text, "~"),
        )
    };
    crate::project::main::parse_project::parse_project(test_case.connection, &lookup)
        .map_err(|error| error.to_string())
        .and_then(|project| {
            crate::project::main::postgres_address::postgres_address(&project, "app").map(
                |address| {
                    let tls = address.tls;
                    format!(
                        "{:?} {} {} {}",
                        tls.mode,
                        shown(tls.root_cert),
                        shown(tls.cert),
                        shown(tls.key)
                    )
                },
            )
        })
        .unwrap_or_else(|problem| problem)
}

/// ClickHouse connection `ch` of `connection` as `host port user password database secure verify`, with `-` for unset, or the problem parsing reports.
pub(crate) fn clickhouse_dsn_outcome(connection: &str) -> String {
    let parsed = crate::project::main::parse_project::parse_project(connection, &|_| None)
        .map_err(|error| error.to_string());
    let shown = |text: Option<&str>| text.unwrap_or("-").to_owned();
    parsed
        .map(|project| {
            let Some(crate::project::models::ConnectionConfig::ClickHouse {
                host,
                port,
                user,
                password,
                database,
                secure,
                verify,
                ..
            }) = project.connections.get("ch")
            else {
                return "no ClickHouse connection ch".to_owned();
            };
            format!(
                "{host} {} {user} {} {} {secure} {verify}",
                shown(port.map(|port| port.to_string()).as_deref()),
                shown(
                    password
                        .as_ref()
                        .map(sqlload_auth::auth::models::Secret::expose)
                ),
                shown(database.as_deref()),
            )
        })
        .unwrap_or_else(|problem| problem)
}

/// How Databricks connection `db` of `connection` signs in, in debug form, or the problem parsing reports.
pub(crate) fn databricks_sign_in_outcome(connection: &str) -> String {
    crate::project::main::parse_project::parse_project(connection, &|_| None)
        .map_err(|error| error.to_string())
        .and_then(|project| {
            project
                .connections
                .get("db")
                .map(crate::project::main::databricks_sign_in::databricks_sign_in)
                .unwrap_or_else(|| Err("no connection db".to_owned()))
        })
        .map_or_else(|problem| problem, |sign_in| format!("{sign_in:?}"))
}
