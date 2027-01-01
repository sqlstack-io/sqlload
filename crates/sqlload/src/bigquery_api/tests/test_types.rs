use crate::bigquery_api::_helpers::jobs::JobState;

pub(crate) struct JobAnswerTestCase {
    pub(crate) description: &'static str,
    pub(crate) response: serde_json::Value,
    pub(crate) expected_state: JobState,
    pub(crate) expected_columns: &'static [&'static str],
    pub(crate) expected_rows: Vec<Vec<Option<&'static str>>>,
}

pub(crate) struct GoogleErrorTestCase {
    pub(crate) description: &'static str,
    pub(crate) body: &'static str,
    pub(crate) expected_reason: &'static str,
    pub(crate) expected_message: &'static str,
}

pub(crate) struct JobLocationTestCase {
    pub(crate) description: &'static str,
    /// The connection's location; `None` when it names none.
    pub(crate) client_location: Option<&'static str>,
    pub(crate) response: serde_json::Value,
    pub(crate) expected_location: Option<&'static str>,
}

pub(crate) struct DuplicateJobTestCase {
    pub(crate) description: &'static str,
    /// The message of BigQuery's 409 refusing the job `sqlload_insert_1`.
    pub(crate) message: &'static str,
    pub(crate) expected_location: Option<&'static str>,
}

pub(crate) struct DryRunTestCase {
    pub(crate) description: &'static str,
    pub(crate) statement: &'static str,
    pub(crate) expected_statement_type: &'static str,
    /// The first schema field's name; `Null` when the statement returns no columns.
    pub(crate) expected_first_field: serde_json::Value,
}

pub(crate) struct JobReadTestCase {
    pub(crate) description: &'static str,
    pub(crate) timeout_ms: Option<u64>,
    /// The `jobTimeoutMs` the job was started with; `Null` for none.
    pub(crate) expected_timeout: serde_json::Value,
    pub(crate) expected_table: &'static str,
    pub(crate) expected_ids: Vec<i64>,
}

pub(crate) struct StartJobTestCase {
    pub(crate) description: &'static str,
    /// How many times the job `q1` is started.
    pub(crate) starts: usize,
    pub(crate) expected_locations: Vec<Option<String>>,
    pub(crate) expected_jobs: usize,
}

pub(crate) struct CancelJobTestCase {
    pub(crate) description: &'static str,
    /// Statements whose jobs never finish.
    pub(crate) held: &'static [&'static str],
    pub(crate) expected_first_poll: Result<bool, String>,
    pub(crate) expected_cancelled: Vec<String>,
    pub(crate) expected_last_poll: Result<bool, String>,
}
