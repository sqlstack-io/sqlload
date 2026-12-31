/// ClickHouse's SQL dialect.
#[derive(Debug, Clone, Copy, Default)]
pub struct ClickHouseSql;

/// A ClickHouse server, reached over SQLLoad's own HTTP connection or a caller's session.
#[derive(Debug, Clone)]
pub struct ClickHouseDestination {
    pub link: ClickHouseLink,
    /// Held while a load's tables change the schema, one at a time.
    pub ddl: std::sync::Arc<tokio::sync::Mutex<()>>,
}

/// How SQLLoad reaches a ClickHouse server: every statement, query and insert goes through this alone.
#[derive(Debug, Clone)]
pub enum ClickHouseLink {
    /// SQLLoad's own HTTP connection, sharing one connection pool.
    Http(ClickHouseHttp),
    /// A caller's session, which runs SQLLoad's statements as written.
    Caller(Box<crate::adapters::session::models::SessionDestination>),
}

/// SQLLoad's own connection to ClickHouse's HTTP interface.
#[derive(Debug, Clone)]
pub struct ClickHouseHttp {
    pub http: reqwest::Client,
    /// The server's root, such as `http://localhost:8123/`.
    pub url: String,
    pub user: String,
    pub password: Option<sqlload_auth::auth::models::Secret>,
    /// How long one request may take, from sending it to the end of its answer: the connection's `send_receive_timeout`, else [`REQUEST_TIMEOUT`](crate::adapters::clickhouse::constants::REQUEST_TIMEOUT).
    pub request_timeout: std::time::Duration,
    /// The database unqualified names resolve in; the user's default when `None`.
    pub database: Option<String>,
    /// The connection's own settings, sent with every request before SQLLoad's.
    pub settings: Vec<(String, String)>,
}

/// A table's ClickHouse write session: Arrow rows gathered into inserts of a few dozen megabytes, each sent while the next fills.
#[derive(Debug)]
pub struct ClickHouseWriter {
    pub destination: ClickHouseDestination,
    /// The rows waiting for the next insert, and the statement they go in with.
    pub pending: PendingInsert,
    /// The insert being sent.
    pub sending: Option<tokio::task::JoinHandle<Result<(), sqlload_auth::http::errors::ApiError>>>,
    /// The build table whose first rows have been sent, after [`stage_build`](crate::adapters::clickhouse::_helpers::session::steps::stage_build) chose how it takes them.
    pub staged_build: Option<String>,
}

/// Rows gathered for one insert request.
#[derive(Debug, Default)]
pub struct PendingInsert {
    /// `INSERT INTO ... (...) FORMAT ArrowStream` for the rows' columns.
    pub statement: String,
    pub batches: Vec<arrow_array::RecordBatch>,
    pub bytes: usize,
}

/// A step of a write that the statement runner carries out itself, as it needs what the server answers or a fallback (sent among the statements as [`PUBLISH_PREFIX`](crate::adapters::clickhouse::constants::PUBLISH_PREFIX) and JSON).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum PublishStep {
    /// Swap `build` in for `target` with `EXCHANGE TABLES`, or by renames through `aside` where the database cannot exchange tables; `build` then holds the old table.
    Exchange {
        target: String,
        build: String,
        aside: String,
    },
    /// Replace `target`'s partition `partition` (its ID) with `copy`'s, or drop it when `copy` holds none of its rows: ClickHouse 26.6 and later refuse to replace a partition from a table with no parts in it.
    ReplacePartition {
        target: String,
        copy: String,
        partition: String,
    },
    /// Delete `table`'s rows matching `condition` with a lightweight `DELETE`, or with `ALTER TABLE ... DELETE` where the server or table refuses one (lightweight deletes turned off, or a table with projections that is set to refuse them).
    DeleteRows { table: String, condition: String },
    /// Publish the rows of `delta` (a table in `target`'s shape) into `target`, partition by partition. With `displaced`, a condition on `target`'s rows, the rows it holds are replaced: each partition the delta or those rows touch is hard-linked into `copy`, the displaced rows are deleted there and the delta's attached, then it is swapped in. Without it the delta's partitions are added. `aside` is where a rename swap of `copy` moves the old table.
    Partitions {
        target: String,
        delta: String,
        copy: String,
        aside: String,
        displaced: Option<String>,
    },
    /// Run `insert` (an `INSERT INTO` `database`.`table` `... SELECT` of `columns`), ordered by the table's partition key when it has one and every column the key reads is inserted, so each insert block fills few partitions and makes few parts.
    SortedInsert {
        database: String,
        table: String,
        columns: Vec<String>,
        insert: String,
    },
    /// Before `build` is swapped in for `target` (each a database and a table): when the rows went into `build` as an unpartitioned table sorted by `target`'s partition key (see [`stage_build`](crate::adapters::clickhouse::_helpers::session::steps::stage_build)), move them into `swap`, laid out as `target` with `build`'s columns, by one insert ordered by that key, and exchange the two, so `build` holds them partitioned; nothing otherwise.
    FillBuild {
        target: (String, String),
        build: (String, String),
        swap: String,
    },
}

/// What a table's columns may be used by, read when a full `replace` leaves a column the model no longer has out of the table it builds.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct TableObjects {
    pub(crate) columns: Vec<ObjectFacts>,
    /// Each skip index's name and expression.
    pub(crate) indexes: Vec<(String, String)>,
    /// Each projection's name, query, and first sort or group column.
    pub(crate) projections: Vec<(String, String, String)>,
    pub(crate) sort_key: String,
    pub(crate) primary_key: String,
    pub(crate) partition_key: String,
    pub(crate) sampling_key: String,
}

impl TableObjects {
    /// `key`'s expressions, as `system.tables` writes them.
    pub(crate) fn key_text(&self, key: crate::schema_plan::models::TableKey) -> &str {
        match key {
            crate::schema_plan::models::TableKey::Sort => &self.sort_key,
            crate::schema_plan::models::TableKey::Primary => &self.primary_key,
            crate::schema_plan::models::TableKey::Partition => &self.partition_key,
        }
    }
}

/// One column, as a removal reads it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ObjectFacts {
    pub(crate) name: String,
    /// How ClickHouse computes it (`DEFAULT`, `MATERIALIZED`, `ALIAS`, `EPHEMERAL`), empty for a column loaded as it is.
    pub(crate) computed: String,
    /// The expression it is computed by.
    pub(crate) expression: String,
    /// The table's keys that use it.
    pub(crate) keys: Vec<crate::schema_plan::models::TableKey>,
    /// The sampling key uses it.
    pub(crate) sampled: bool,
}
