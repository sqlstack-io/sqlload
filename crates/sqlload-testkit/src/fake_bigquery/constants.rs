/// The project the fake's key belongs to, and so the one tables load into.
pub const FAKE_PROJECT: &str = "fake-project";
/// The IMDSv2 session token the fake's AWS instance metadata service hands out, and requires.
pub const AWS_SESSION: &str = "fake-imds-session";
/// The instance role the fake's AWS instance metadata service names.
pub const AWS_ROLE: &str = "sqlload-role";
/// The subject token the fake's STS refuses.
pub const REFUSED_SUBJECT: &str = "refused";
/// Where the fake hands out OAuth tokens.
pub const TOKEN_PATH: &str = "/token";
/// How every request the fake accepts is authorized; the token's own text follows.
pub const TOKEN_PREFIX: &str = "Bearer fake-token-";
/// The Storage Write API's gRPC service.
pub const WRITE_SERVICE: &str = "google.cloud.bigquery.storage.v1.BigQueryWrite";
/// What a stream committed before it was finalized is refused with: `INVALID_STREAM_STATE`.
pub const INVALID_STREAM_STATE: i32 = 5;
/// What an append at the wrong offset is refused with: `OUT_OF_RANGE`.
pub const OUT_OF_RANGE: i32 = 11;
/// What a commit naming a stream the fake does not hold is refused with: `STREAM_NOT_FOUND`.
pub const STREAM_NOT_FOUND: i32 = 3;
/// The Storage Read API's gRPC service.
pub const READ_SERVICE: &str = "google.cloud.bigquery.storage.v1.BigQueryRead";
/// How many streams a read session with rows is split into.
pub const READ_STREAMS: usize = 2;
/// How many days before today the Storage Write API streams rows into a date partition.
pub const STREAMED_DAYS_PAST: i64 = 3650;
/// How many days after today the Storage Write API streams rows into a date partition.
pub const STREAMED_DAYS_AHEAD: i64 = 366;
/// How a destination's cursor probe starts: its row check, then its maximum, as one text.
pub const CURSOR_PROBE: &str =
    "SELECT `__sqlload_rows` || COALESCE(',' || `__sqlload_maximum`, '') FROM (";
/// How a probe for whether a table holds rows starts, alone or in a [`CURSOR_PROBE`].
pub const ROWS_PROBE: &str = "SELECT CAST(COUNT(*) AS STRING) AS `__sqlload_rows` FROM ";
/// How a probe's read of the table's first row starts, before the table's name.
pub const FIRST_ROW: &str = "(SELECT 1 AS `__sqlload_one` FROM ";
/// The permission the fake denies when `denies_set_iam_policy` is set.
pub const SET_IAM_POLICY: &str = "bigquery.tables.setIamPolicy";
/// The location the fake's query jobs run in.
pub const FAKE_LOCATION: &str = "EU";
/// The dataset of the anonymous tables query jobs write their results to.
pub const ANON_DATASET: &str = "_anon";
/// The message of a cancelled job's `stopped` error.
pub const CANCELLED_JOB: &str = "Job execution was cancelled: User requested cancellation";
/// How long a `getQueryResults` call on a running job waits before answering, in milliseconds.
pub const RUNNING_JOB_WAIT_MS: u64 = 20;
