use std::sync::Arc;

use sqlload_auth::auth::models::Secret;
use sqlload_auth::databricks_token::models::{DatabricksOauth, DatabricksSignIn};

/// What the Databricks REST APIs need: the shared HTTP pool, the workspace, the SQL warehouse, and how to sign in, with the token an OAuth client last got.
#[derive(Debug, Clone)]
pub struct DatabricksClient {
    pub(crate) http: reqwest::Client,
    /// The workspace URL, with its scheme and no trailing `/`.
    pub(crate) host: String,
    pub(crate) warehouse_id: String,
    pub(crate) sign_in: DatabricksSignIn,
    /// The current access token and when it expires, in milliseconds since the epoch.
    pub(crate) token: Arc<tokio::sync::Mutex<Option<(Secret, i64)>>>,
}

impl DatabricksClient {
    /// A client for `host` signing in as OAuth client `client_id`; see [`DatabricksClient::with_sign_in`].
    pub fn new(
        http: reqwest::Client,
        host: &str,
        warehouse_id: &str,
        (client_id, client_secret): (&str, Secret),
    ) -> Self {
        Self::with_sign_in(
            http,
            host,
            warehouse_id,
            DatabricksSignIn::Oauth(DatabricksOauth {
                client_id: client_id.to_owned(),
                client_secret,
            }),
        )
    }

    /// A client for `host` (a scheme is added when it has none) signing in with `sign_in`; nothing is sent until the first request.
    pub fn with_sign_in(
        http: reqwest::Client,
        host: &str,
        warehouse_id: &str,
        sign_in: DatabricksSignIn,
    ) -> Self {
        let host = host.trim().trim_end_matches('/');
        let host = match host.contains("://") {
            true => host.to_owned(),
            false => format!("https://{host}"),
        };
        Self {
            http,
            host,
            warehouse_id: warehouse_id.to_owned(),
            sign_in,
            token: Arc::default(),
        }
    }
}

/// One entry of a volume directory listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirectoryEntry {
    /// The full path, `/Volumes/...`.
    pub path: String,
    pub is_directory: bool,
    /// When the file last changed, in milliseconds since the epoch; `None` for directories.
    pub last_modified_ms: Option<i64>,
}

/// One chunk of a statement's result as a short-lived link to its file: the chunk, the URL, and the headers the download must send (on Azure); never sent with the Databricks token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResultLink {
    pub chunk_index: usize,
    pub url: String,
    pub headers: Vec<(String, String)>,
}

/// A finished statement whose result waits as Arrow stream files behind links: its id, its columns' names and SQL types (`type_text`), how many chunks it has, and the links that came with it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArrowResult {
    pub statement_id: String,
    pub columns: Vec<(String, String)>,
    pub chunk_count: usize,
    pub links: Vec<ResultLink>,
}
