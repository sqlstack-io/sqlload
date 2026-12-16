use sqlload_auth::auth::models::Authenticator;
use sqlload_auth::auth::models::Secret;
use std::collections::BTreeMap;

/// Snowflake's driver session moved to sqlload-auth; kept here so existing imports still work.
pub use sqlload_auth::snowflake_session::models::{DriverSession, SequenceIds};

/// Temporary or static AWS credentials.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AwsCredentials {
    pub key_id: String,
    pub secret: Secret,
    pub session_token: Option<Secret>,
}

/// The key Snowflake hands out for client-side encryption of one stage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncryptionMaterial {
    pub query_stage_master_key: Secret,
    pub query_id: String,
    pub smk_id: i64,
}

/// The per-file encryption metadata sent as S3 user metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncryptionMetadata {
    pub key: String,
    pub iv: String,
    pub matdesc: String,
}

/// An S3 bucket location and how to reach it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectTarget {
    pub endpoint: String,
    pub bucket: String,
    pub path_style: bool,
    pub prefix: String,
    pub region: String,
    pub credentials: AwsCredentials,
}

impl ObjectTarget {
    /// The host the request is signed for and the request URL path for `key`.
    pub fn host_and_path(&self, key: &str) -> (String, String) {
        let host = self
            .endpoint
            .trim_start_matches("https://")
            .trim_start_matches("http://")
            .trim_end_matches('/')
            .to_owned();
        let object = format!("{}{}", self.prefix, key.trim_start_matches('/'));
        match self.path_style {
            true => (host, format!("/{}/{object}", self.bucket)),
            false => (format!("{}.{host}", self.bucket), format!("/{object}")),
        }
    }

    /// `http` or `https`.
    pub fn scheme(&self) -> &'static str {
        match self.endpoint.starts_with("http://") {
            true => "http",
            false => "https",
        }
    }
}

/// An internal stage's S3 location, temporary credentials and encryption key, from a `PUT` response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StageInfo {
    pub target: ObjectTarget,
    pub credentials_expire_ms: Option<i64>,
    pub encryption: EncryptionMaterial,
}

/// The files a `GET` names in an internal stage folder, and where they are.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StageDownloads {
    pub target: ObjectTarget,
    /// When the target's temporary credentials expire, in milliseconds since the epoch.
    pub credentials_expire_ms: Option<i64>,
    pub files: Vec<StageFile>,
}

/// One internal-stage file: its key under the target's bucket and the material its file key is wrapped with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StageFile {
    pub key: String,
    pub encryption: EncryptionMaterial,
}

/// What an object upload did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PutOutcome {
    Uploaded,
    CredentialsExpired,
}

/// What an object existence check found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObjectPresence {
    Found,
    Missing,
    CredentialsExpired,
}

/// A Snowpipe load report: `insertReport` events or a `loadHistoryScan` page.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LoadReport {
    pub files: Vec<FileLoad>,
    pub next_begin_mark: Option<String>,
    /// False when events were missed or, for a history scan, more pages follow.
    pub complete: bool,
    /// The newest entry of a history scan page, where the next page starts.
    pub range_end: Option<String>,
}

/// One file's load, by its path relative to the pipe's location.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileLoad {
    pub path: String,
    pub status: LoadStatus,
    pub rows_inserted: u64,
    pub rows_parsed: u64,
    pub first_error: Option<String>,
}

/// A file's load status; unknown statuses count as in progress.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoadStatus {
    InProgress,
    Loaded,
    Failed,
    PartiallyLoaded,
}

/// A Snowpipe and how to reach it.
#[derive(Debug, Clone, Copy)]
pub struct PipeTarget<'a> {
    pub http: &'a reqwest::Client,
    pub account_url: &'a str,
    pub auth: &'a Authenticator,
    pub pipe: &'a str,
}

/// One object upload or lookup: where, under which key, and the extra signed headers.
#[derive(Debug, Clone, Copy)]
pub struct ObjectUpload<'a> {
    pub target: &'a ObjectTarget,
    pub key: &'a str,
    pub headers: &'a BTreeMap<String, String>,
}
