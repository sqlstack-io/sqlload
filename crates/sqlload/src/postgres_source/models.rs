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

    /// The server options a session starts with: the connection's own `options`, then SQLLoad's `own`, which win.
    pub fn options_before(&self, own: &str) -> String {
        match self
            .options
            .as_deref()
            .map(str::trim)
            .filter(|options| !options.is_empty())
        {
            Some(options) => format!("{options} {own}"),
            None => own.to_owned(),
        }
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

/// Where and as whom to connect.
#[derive(Debug, Clone)]
pub struct PostgresAddress<'a> {
    pub host: &'a str,
    pub port: u16,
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

impl PostgresAddress<'_> {
    /// How long to wait for the connection to open: the session's `connect_timeout`, except that through a bastion an unset one sets no limit, since opening the SSH session has limits of its own.
    pub fn connect_timeout(&self) -> Option<std::time::Duration> {
        self.session
            .connect_timeout()
            .filter(|_| self.ssh.is_none() || self.session.connect_timeout.is_some())
    }

    /// The address as errors show it: `host:port/database`, and the bastion it goes through.
    pub fn shown(&self) -> String {
        let route = self
            .ssh
            .map(|tunnel| format!(" via {}", tunnel.route()))
            .unwrap_or_default();
        format!("{}:{}/{}{route}", self.host, self.port, self.database)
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
