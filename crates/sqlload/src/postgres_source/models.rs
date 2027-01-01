use crate::column_types::models::ColumnType;
use sqlload_auth::postgres_tls::models::PostgresTls;

/// One column of a source table, as the catalog describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceColumn {
    pub name: String,
    /// The type as Postgres prints it, for example `numeric(18,2)` or `timestamp with time zone`.
    pub postgres_type: String,
    /// The Postgres type family, which decides how it can be read.
    pub pg_type: PgType,
    /// The portable type it maps to, or why it has none (then a type must be pinned).
    pub column_type: Result<ColumnType, String>,
    pub nullable: bool,
    /// The name as the source's own SQL spells it, when it differs from `name` (a Snowflake upper-case name loads in lower case).
    pub source_spelling: Option<String>,
    /// The header a file or sheet repeats, when this column is a repeat of it; its `name` is then numbered (`Qty_1`) so every column's is unique.
    pub repeat_of: Option<String>,
}

/// One source table or view, as the catalog describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceTable {
    pub schema: String,
    pub name: String,
    pub columns: Vec<SourceColumn>,
    pub primary_key: Vec<String>,
    /// Columns that lead a btree index, so reading the table in their order is cheap.
    pub indexed_columns: Vec<String>,
    /// The planner's row estimate (`pg_class.reltuples`); negative when never analysed.
    pub estimated_rows: i64,
    pub estimated_bytes: i64,
    /// The table's pages when a read can split it over connections by `ctid` (a plain table on Postgres 14+); `None` otherwise.
    pub split_pages: Option<i64>,
    /// The table's own comment in the source (`COMMENT ON TABLE`), the description of a discovered table.
    pub comment: Option<String>,
    /// The primary key and unique constraints the database lists for a table whose driver reported no primary key (ODBC, from `INFORMATION_SCHEMA`), which point at the driver's key lookup; empty otherwise.
    pub listed_keys: Vec<ListedKey>,
    /// A BigQuery table's location when query jobs on its connection run in another: the Storage Read API reads it from anywhere, but a query job can't; `None` otherwise.
    pub other_location: Option<String>,
}

/// A key constraint the database lists: `PRIMARY KEY` or `UNIQUE`, and its columns in order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedKey {
    pub constraint_type: String,
    pub columns: Vec<String>,
}

impl SourceTable {
    /// A table of `columns` without a schema, key, indexes, estimates or comment, as a files source's.
    pub fn of_columns(name: String, columns: Vec<SourceColumn>) -> Self {
        Self {
            split_pages: None,
            schema: String::new(),
            name,
            columns,
            primary_key: Vec::new(),
            indexed_columns: Vec::new(),
            estimated_rows: -1,
            estimated_bytes: -1,
            comment: None,
            listed_keys: Vec::new(),
            other_location: None,
        }
    }

    /// `schema.name`.
    pub fn qualified_name(&self) -> String {
        match self.schema.is_empty() {
            true => self.name.clone(),
            false => format!("{}.{}", self.schema, self.name),
        }
    }

    /// The column named `name`, ignoring case.
    pub fn column(&self, name: &str) -> Option<&SourceColumn> {
        self.columns
            .iter()
            .find(|column| column.name.eq_ignore_ascii_case(name))
    }

    /// How the source spells column `name`: its source spelling when the load renames it, else `name`.
    pub fn spelling<'a>(&'a self, name: &'a str) -> &'a str {
        self.columns
            .iter()
            .find(|column| column.name == name)
            .and_then(|column| column.source_spelling.as_deref())
            .unwrap_or(name)
    }

    /// The name the source's column `spelling` loads as: the column the source spells so, else `spelling` itself.
    pub fn loaded_as<'a>(&'a self, spelling: &'a str) -> &'a str {
        self.columns
            .iter()
            .find(|column| column.source_spelling.as_deref() == Some(spelling))
            .map_or(spelling, |column| column.name.as_str())
    }
}

/// The Postgres types SQLLoad reads natively; everything else is read as text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PgType {
    Bool,
    Int2,
    Int4,
    Int8,
    Oid,
    Float4,
    Float8,
    Numeric,
    Text,
    Varchar,
    Date,
    Time,
    Timestamp,
    TimestampTz,
    Json,
    Uuid,
    Bytea,
    Array,
    /// Enums, intervals, network types, `timetz`, extension types and so on.
    Other,
}

/// How a column travels in the binary `COPY` stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireType {
    Bool,
    Int2,
    Int4,
    Int8,
    Float4,
    Float8,
    Numeric,
    /// UTF-8 text: `text`, `varchar`, and anything cast to text in the `COPY` query.
    Text,
    Uuid,
    Bytea,
    Date,
    Time,
    /// `timestamp` and `timestamptz`, both microseconds since 2000-01-01 UTC.
    Timestamp,
}

/// One column to read: what to select, how it arrives, and the type to produce.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadColumn {
    pub name: String,
    /// The select-list expression, already quoted (for example `"total"` or `"tags"::text`).
    pub expression: String,
    pub wire: WireType,
    pub output: ColumnType,
}

/// A Postgres connection's session settings, under libpq's names and in its units.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PostgresSession {
    /// Seconds to wait for the connection to open, through a bastion too; 0 or less waits for ever, and 1 counts as 2, as in libpq.
    pub connect_timeout: Option<i64>,
    /// The name the server shows for SQLLoad's sessions; `sqlload` when unset.
    pub application_name: Option<String>,
    /// Command-line options for the server, such as `-c statement_timeout=0`; SQLLoad's own settings (`TimeZone=UTC` and `standard_conforming_strings=on`) come after them and win.
    pub options: Option<String>,
    /// A role every session acts as once signed in, as `SET ROLE` would.
    pub role: Option<String>,
    /// 1 (the default) sends TCP keepalives; 0 doesn't.
    pub keepalives: Option<u8>,
    /// Idle seconds before a keepalive is sent.
    pub keepalives_idle: Option<u64>,
    /// Seconds between unanswered keepalives.
    pub keepalives_interval: Option<u64>,
    /// Unanswered keepalives after which the connection counts as dropped.
    pub keepalives_count: Option<u32>,
    /// Milliseconds sent data may stay unacknowledged before the connection is dropped (Linux).
    pub tcp_user_timeout: Option<u64>,
    /// Keeps the server's `TimeZone` instead of setting UTC, so a query's zoned values read as `psql` shows them; loads leave it unset.
    pub keeps_time_zone: bool,
}

impl PostgresSession {
    /// The name the server shows: the connection's `application_name`, else `sqlload`.
    pub fn application_name(&self) -> &str {
        self.application_name
            .as_deref()
            .unwrap_or(crate::session_relay::constants::APPLICATION_NAME)
    }

    /// How long to wait for the connection to open, as libpq reads `connect_timeout`: none for 0 or less, at least 2 seconds, and 30 seconds when unset, as SQLBuild waits.
    pub fn connect_timeout(&self) -> Option<std::time::Duration> {
        Some(
            self.connect_timeout
                .unwrap_or(crate::postgres_source::constants::DEFAULT_CONNECT_TIMEOUT_SECS),
        )
        .filter(|seconds| *seconds > 0)
        .map(i64::unsigned_abs)
        .map(|seconds| {
            std::time::Duration::from_secs(
                seconds.max(crate::postgres_source::constants::MIN_CONNECT_TIMEOUT_SECS),
            )
        })
    }

    /// The keepalive tuning a socket gets, as libpq reads it: idle and interval seconds and the count, each `None` when unset or 0, which leave the system's default.
    pub fn keepalive_tuning(&self) -> (Option<u64>, Option<u64>, Option<u32>) {
        (
            self.keepalives_idle.filter(|seconds| *seconds > 0),
            self.keepalives_interval.filter(|seconds| *seconds > 0),
            self.keepalives_count.filter(|count| *count > 0),
        )
    }

    /// The options the server gets: the connection's own, then its `role` as `-c role=...`, then `own`, which wins.
    pub fn options_before(&self, own: &str) -> String {
        let role = self
            .role
            .as_deref()
            .filter(|role| !role.is_empty())
            .map(|role| format!("-c role={}", Self::options_word(role)));
        [
            self.options
                .as_deref()
                .map(str::trim)
                .filter(|options| !options.is_empty()),
            role.as_deref(),
            Some(own),
        ]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
        .join(" ")
    }

    /// `value` as one libpq option word: each backslash and whitespace character escaped with a backslash, as the server splits options on whitespace.
    fn options_word(value: &str) -> String {
        value
            .chars()
            .flat_map(|character| match character {
                '\\' | ' ' | '\t' | '\n' | '\u{b}' | '\u{c}' | '\r' => vec!['\\', character],
                _ => vec![character],
            })
            .collect()
    }

    /// Whether any setting tunes the TCP connection itself, which only a socket SQLLoad opens can carry.
    pub fn tunes_tcp(&self) -> bool {
        self.connect_timeout.is_some()
            || self.keepalives.is_some()
            || self.keepalives_idle.is_some()
            || self.keepalives_interval.is_some()
            || self.keepalives_count.is_some()
            || self.tcp_user_timeout.is_some()
    }
}

/// libpq's `port`: one port for every listed host, or text listing one per host, comma-separated, where an empty entry is 5432.
#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize, schemars::JsonSchema)]
#[serde(
    untagged,
    expecting = "a port number, or text listing one port per host such as \"5432,5433\""
)]
pub enum PostgresPort {
    Number(u16),
    List(String),
}

/// One server a connection lists: its host name or socket folder, the numeric address to reach it at instead of looking the name up, and its port.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PostgresServer<'a> {
    pub host: &'a str,
    pub hostaddr: Option<&'a str>,
    pub port: u16,
}

/// libpq's `target_session_attrs`: which kind of server among the listed ones a session must reach.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub enum TargetSessionAttrs {
    /// The first server that accepts the session.
    #[default]
    Any,
    /// One that allows writes (`transaction_read_only` is off).
    ReadWrite,
    /// One that allows no writes (`transaction_read_only` is on).
    ReadOnly,
    /// One that is not in recovery.
    Primary,
    /// One in recovery, a hot standby.
    Standby,
    /// A standby when one is reachable, else any server.
    PreferStandby,
}

/// libpq's `load_balance_hosts`: the order the listed servers are tried in.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub enum LoadBalanceHosts {
    /// The order they are listed in.
    #[default]
    Disable,
    /// A random order, drawn again for each load.
    Random,
}

/// The server each multi-server Postgres connection settled on in one load, by connection name, so every session of the load (sources, targets, the replication session and its relay) reaches the same server.
#[derive(Debug, Default)]
pub struct ServerPins(
    std::sync::Mutex<
        std::collections::HashMap<String, std::sync::Arc<tokio::sync::OnceCell<usize>>>,
    >,
);

impl ServerPins {
    /// Connection `name`'s pin, empty until its first session picks a server.
    pub fn cell(&self, name: &str) -> std::sync::Arc<tokio::sync::OnceCell<usize>> {
        let mut pins = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        pins.entry(name.to_owned()).or_default().clone()
    }
}

/// Where and as whom to connect.
#[derive(Debug, Clone)]
pub struct PostgresAddress<'a> {
    /// The server a session connects to: the only one listed, or the one its load settled on.
    pub host: &'a str,
    /// The numeric address to reach `host` at instead of looking its name up.
    pub hostaddr: Option<&'a str>,
    pub port: u16,
    /// Every server the connection lists, in its order; a session picks one as libpq does when there are several or `target_session_attrs` asks for a kind. Empty for just `host`.
    pub servers: Vec<PostgresServer<'a>>,
    pub target_session_attrs: TargetSessionAttrs,
    pub load_balance_hosts: LoadBalanceHosts,
    /// The run's pins and the connection's name, so all of a load's sessions reach the server its first one picked; `None` picks again each time.
    pub pins: Option<(&'a ServerPins, &'a str)>,
    pub user: &'a str,
    /// The password the connection sets; without one, the password `passfile` gives for `database`.
    pub password: Option<&'a str>,
    /// libpq's password file, matched against the database a session connects to when the connection sets no password.
    pub passfile: Option<&'a std::path::Path>,
    pub database: &'a str,
    pub tls: PostgresTls<'a>,
    /// The bastion `host` is reached through; `host` and `port` are then as the bastion sees them.
    pub ssh: Option<&'a crate::ssh_tunnel::models::SshTunnel>,
    pub session: PostgresSession,
}

impl<'a> PostgresAddress<'a> {
    /// The address as errors show it: `host:port/database`, and the bastion it goes through.
    pub fn shown(&self) -> String {
        let route = self
            .ssh
            .map(|tunnel| format!(" via {}", tunnel.route()))
            .unwrap_or_default();
        format!(
            "{}:{}/{}{route}",
            self.server_name(),
            self.port,
            self.database
        )
    }

    /// Client settings naming the server, which TLS checks the certificate against, and the numeric address it is reached at, when `hostaddr` gives one.
    pub fn addressed_config(&self) -> tokio_postgres::Config {
        let mut config = tokio_postgres::Config::new();
        config.host(self.server_name());
        if let Some(Ok(ip)) = self.hostaddr.map(str::parse::<std::net::IpAddr>) {
            config.hostaddr(ip);
        }
        config
    }

    /// Every server the connection lists, as errors show them.
    pub fn listed(&self) -> String {
        let servers: Vec<String> = self
            .servers
            .iter()
            .map(|server| self.at(*server).shown())
            .collect();
        servers.join(", ")
    }

    /// Whether the session goes over a Unix socket: a socket folder `host` with no `hostaddr`, which libpq reaches over TCP instead.
    pub fn socket(&self) -> bool {
        self.host.starts_with('/') && self.hostaddr.is_none()
    }

    /// The name TLS checks the server's certificate against and errors show: `host`, else `hostaddr` when only it is set, as in libpq.
    pub fn server_name(&self) -> &'a str {
        match (self.host, self.hostaddr) {
            ("", Some(hostaddr)) => hostaddr,
            (host, _) => host,
        }
    }

    /// The address narrowed to `server`, which a session then reaches without picking again.
    pub fn at(&self, server: PostgresServer<'a>) -> PostgresAddress<'a> {
        PostgresAddress {
            host: server.host,
            hostaddr: server.hostaddr,
            port: server.port,
            servers: Vec::new(),
            target_session_attrs: TargetSessionAttrs::Any,
            pins: None,
            ..self.clone()
        }
    }

    /// Whether a session must pick among servers, or check the kind of the one it reaches, before it is used.
    pub fn picks(&self) -> bool {
        self.servers.len() > 1 || self.target_session_attrs != TargetSessionAttrs::Any
    }
}

/// What to read from one table.
#[derive(Debug)]
pub struct CopyRequest<'a> {
    pub table: &'a SourceTable,
    pub columns: Vec<ReadColumn>,
    /// A condition such as `"updated_at" >= '2026-11-04 09:12:03+00'`, already rendered and quoted.
    pub filter: Option<String>,
    /// `ORDER BY` this column (a quoted name), for reads that commit along the way in cursor order.
    pub order_by: Option<String>,
    pub batch_rows: usize,
    /// A batch ends once its rows hold about this many bytes, even with fewer than `batch_rows` rows.
    pub batch_bytes: usize,
    /// More connections to the same database, idle and outside any transaction, to read a large table in parallel; empty reads in one pass.
    pub helpers: &'a [tokio_postgres::Client],
}

/// What cancels the statement one Postgres session runs: the session's own cancel key, the server it reached (as its bastion sees it, when it goes through one), and whether it is still open.
#[derive(Clone)]
pub(crate) struct SessionCancel {
    pub(crate) key: tokio_postgres::CancelToken,
    pub(crate) host: String,
    pub(crate) hostaddr: Option<String>,
    pub(crate) port: u16,
    /// Gone once the session closed.
    pub(crate) open: std::sync::Weak<()>,
}

impl std::fmt::Debug for SessionCancel {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "SessionCancel({}:{})", self.host, self.port)
    }
}
