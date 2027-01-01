use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};

use arrow_array::RecordBatch;
use serde_json::Value;

/// One fake table: its declared columns (name, DDL type), its rows (each value as text or null), and its layout as its `CREATE TABLE` wrote it after the columns (`PARTITION BY …`, `CLUSTER BY …`, `OPTIONS (…)`).
#[derive(Debug, Clone, Default)]
pub struct FakeTable {
    pub columns: Vec<(String, String)>,
    pub rows: Vec<Value>,
    pub layout: String,
}

/// One pending write stream: the table it writes (`dataset.table`), its writer schema, the rows appended, and whether it is finalized.
#[derive(Debug, Clone, Default)]
pub struct FakeStream {
    pub table: String,
    pub schema: Vec<u8>,
    pub rows: Vec<Value>,
    pub finalized: bool,
}

/// One read session asked for: the table (`dataset.table`), the columns, the row restriction, and whether it reads as of an instant.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FakeReadSession {
    pub table: String,
    pub fields: Vec<String>,
    pub restriction: String,
    pub snapshot: bool,
}

/// One read stream's rows, in the schema its session sends.
#[derive(Debug, Clone)]
pub struct FakeStreamRows {
    pub schema: arrow_schema::SchemaRef,
    pub rows: Vec<Value>,
}

/// A query's answer a test placed: the statement type and schema fields a dry run reports, and the Arrow batches its result table reads as, one Storage Read message each.
#[derive(Debug, Clone, Default)]
pub struct FakeAnswer {
    pub statement_type: String,
    pub fields: Value,
    pub batches: Vec<RecordBatch>,
}

/// One query job started: its statement, and whether it finished or was cancelled while running.
#[derive(Debug, Clone, Default)]
pub struct FakeJob {
    pub statement: String,
    pub done: bool,
    pub cancelled: bool,
}

/// Everything the fake project remembers.
#[derive(Debug, Default)]
pub struct FakeState {
    /// Tables by lower-cased `dataset.table`.
    pub tables: BTreeMap<String, FakeTable>,
    /// Every query run, in order.
    pub statements: Vec<String>,
    /// The `location` each query asked to run in, in order; `None` when it named none.
    pub query_locations: Vec<Option<String>>,
    /// Open and finalized streams by name; a committed stream is removed.
    pub streams: BTreeMap<String, FakeStream>,
    /// Streams created so far.
    pub stream_ids: u64,
    /// Each commit: the table and how many streams it committed.
    pub commits: Vec<(String, usize)>,
    /// Messages the next appends are refused with, one refused row each.
    pub refused_appends: VecDeque<String>,
    /// Messages the next commits are refused with, as a stream error on every stream.
    pub refused_commits: VecDeque<String>,
    /// Tokens handed out.
    pub tokens: u64,
    /// How many of the next authorized REST requests are refused with 401, as an expired token is; the token each was sent with stays refused.
    pub refuse_requests: usize,
    /// Tokens refused so far; a request sending one again is refused too.
    pub refused_tokens: Vec<String>,
    /// Storage Write and Read API calls that came without a routing header.
    pub unrouted_calls: usize,
    /// Every read session asked for, in order.
    pub read_sessions: Vec<FakeReadSession>,
    /// Read sessions created so far.
    pub read_session_ids: u64,
    /// Read streams by name.
    pub read_streams: BTreeMap<String, FakeStreamRows>,
    /// Every `ReadRows` call: the stream and the offset it starts at.
    pub read_calls: Vec<(String, i64)>,
    /// How many of the next read streams break after their first row, with `UNAVAILABLE`.
    pub broken_reads: usize,
    /// How long the tokens the fake hands out last, in seconds; an hour when `None`.
    pub token_lifetime_secs: Option<u64>,
    /// Refresh tokens the token endpoint refuses with `invalid_grant`.
    pub refused_refresh_tokens: Vec<String>,
    /// Service accounts IAM Credentials refuses to impersonate, with `PERMISSION_DENIED`.
    pub denied_accounts: Vec<String>,
    /// Every sign-in request, in order: `key`, `refresh ...`, `metadata ...`, `sts ...`, `impersonate ...` or `azure ...`.
    pub sign_ins: Vec<String>,
    /// Table IAM policies by lower-cased `dataset.table`, each with its `etag`. A rename takes the table's policy with it, and a table created anew starts without one, as BigQuery's do; `CREATE OR REPLACE` keeps it.
    pub policies: BTreeMap<String, Value>,
    /// Policies set so far, which number their etags.
    pub policy_versions: u64,
    /// Each `getIamPolicy`, `testIamPermissions` or `setIamPolicy` call with its `dataset.table`, after how many queries had run.
    pub iam_calls: Vec<(usize, String)>,
    /// Whether the signed-in identity lacks `bigquery.tables.setIamPolicy`: `testIamPermissions` leaves it out and `setIamPolicy` is refused with 403.
    pub denies_set_iam_policy: bool,
    /// Answers placed for query jobs, by their exact statement.
    pub answers: BTreeMap<String, FakeAnswer>,
    /// Query jobs started, by job id.
    pub jobs: BTreeMap<String, FakeJob>,
    /// Jobs started without a job id of their own, which number theirs.
    pub job_ids: u64,
    /// Every `jobs.insert` request as sent, dry runs included, in order.
    pub job_requests: Vec<Value>,
    /// Placed statements whose jobs keep running until cancelled.
    pub held_jobs: BTreeSet<String>,
    /// Every job id `jobs.cancel` was called for, in order.
    pub cancelled_jobs: Vec<String>,
    /// Whether a placed answer's read stream repeats its first batch until the client drops it.
    pub endless_reads: bool,
    /// The batches of read streams over a placed answer's result table, by stream name.
    pub read_batches: BTreeMap<String, Vec<RecordBatch>>,
}

/// Shared fake state.
#[derive(Debug, Clone, Default)]
pub struct SharedState(pub Arc<Mutex<FakeState>>);

impl SharedState {
    /// The state, recovering it if a handler panicked while holding the lock.
    pub fn lock(&self) -> MutexGuard<'_, FakeState> {
        match self.0.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }
}

/// A running fake BigQuery project.
#[derive(Debug, Clone)]
pub struct FakeBigQuery {
    /// The REST API's root, as a connection's `base_url`.
    pub base_url: String,
    /// The Storage Write API's root, as a connection's `storage_url`.
    pub storage_url: String,
    /// A service-account key file for the fake, its token endpoint the fake's own.
    pub key_json: String,
    pub state: SharedState,
}

impl FakeBigQuery {
    /// Rows of `dataset.table`.
    pub fn rows(&self, table: &str) -> Vec<Value> {
        self.state
            .lock()
            .tables
            .get(&table.to_ascii_lowercase())
            .map(|found| found.rows.clone())
            .unwrap_or_default()
    }

    /// Names of the tables in `dataset`.
    pub fn tables_in(&self, dataset: &str) -> Vec<String> {
        let prefix = format!("{}.", dataset.to_ascii_lowercase());
        self.state
            .lock()
            .tables
            .keys()
            .filter_map(|key| key.strip_prefix(&prefix).map(str::to_owned))
            .collect()
    }

    /// Append `rows` (objects of column name to text or null) to the table `dataset.table`.
    pub fn place_rows(&self, table: &str, rows: &[Value]) {
        if let Some(found) = self
            .state
            .lock()
            .tables
            .get_mut(&table.to_ascii_lowercase())
        {
            found.rows.extend(rows.iter().cloned());
        }
    }

    /// Answer query jobs running `statement` with `answer`.
    pub fn place_answer(&self, statement: &str, answer: FakeAnswer) {
        self.state
            .lock()
            .answers
            .insert(statement.to_owned(), answer);
    }

    /// Give the table `dataset.table` `bindings` as its IAM policy.
    pub fn grant(&self, table: &str, bindings: Value) {
        let mut state = self.state.lock();
        state.policy_versions += 1;
        let etag = format!("BwFake{}", state.policy_versions);
        state.policies.insert(
            table.to_ascii_lowercase(),
            serde_json::json!({"version": 1, "etag": etag, "bindings": bindings}),
        );
    }

    /// The bindings of `dataset.table`'s IAM policy; `Null` when it has none.
    pub fn bindings(&self, table: &str) -> Value {
        self.state
            .lock()
            .policies
            .get(&table.to_ascii_lowercase())
            .map_or(Value::Null, |policy| policy["bindings"].clone())
    }

    /// Put an empty table `dataset.table` of `columns` (name, DDL type) in the project.
    pub fn place_table(&self, table: &str, columns: &[(&str, &str)]) {
        self.state.lock().tables.insert(
            table.to_ascii_lowercase(),
            FakeTable {
                columns: columns
                    .iter()
                    .map(|(name, sql_type)| ((*name).to_owned(), (*sql_type).to_owned()))
                    .collect(),
                rows: Vec::new(),
                layout: String::new(),
            },
        );
    }

    /// Lay out `table` (`dataset.table`) as `layout`, the clauses after a `CREATE TABLE`'s columns, as though it was created so; nothing for a missing table.
    pub fn lay_out(&self, table: &str, layout: &str) {
        if let Some(found) = self
            .state
            .lock()
            .tables
            .get_mut(&table.to_ascii_lowercase())
        {
            layout.clone_into(&mut found.layout);
        }
    }
}
