use crate::postgres_source::models::{ReadColumn, SourceTable};
use crate::project::models::UnloadStage;
use crate::sql_api::models::SqlClient;
use sqlload_auth::snowflake_session::models::DriverSession;

/// A connected Snowflake source: SQL API statements, a driver session for `GET`, and where it unloads.
#[derive(Debug)]
pub struct SnowflakeReader {
    pub(crate) sql: SqlClient,
    pub(crate) driver: std::sync::Arc<DriverSession>,
    pub(crate) http: reqwest::Client,
    pub(crate) stage: Option<UnloadStage>,
}

/// What one unload reads: a table or a query, its columns, and the rows' filter.
#[derive(Debug, Clone, Copy)]
pub struct UnloadRequest<'a> {
    /// The database the table is named in, a quoted identifier; the session's current one when `None`.
    pub database: Option<&'a str>,
    pub table: &'a SourceTable,
    /// The query whose rows are the table; `None` reads the table itself.
    pub sql: Option<&'a str>,
    pub columns: &'a [ReadColumn],
    /// A condition on the source's columns, already rendered.
    pub filter: Option<&'a str>,
    pub batch_rows: usize,
}

/// A `session` source read's stage folder `target` (`@~/sqlload_unload/<run>/`), removed with `REMOVE` on `session` when its last handle drops still holding the session: a read dropped or cancelled before it removed the folder itself. The read shares it with each blocking `COPY INTO` and `GET` it starts, so the last handle drops, and the `REMOVE` is sent, only once no call the read started is still running on the session; the read takes the session out (`None`) once it removes the folder itself.
#[derive(Debug)]
pub(crate) struct UnloadedStageFolder {
    pub(crate) session:
        std::sync::Mutex<Option<crate::adapters::session::models::SessionDestination>>,
    pub(crate) target: String,
}

/// Where one unload's files go, and how SQLLoad reads them back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum UnloadFolder {
    /// An internal stage folder such as `@~/sqlload_unload/<run>/`, fetched with `GET`.
    Internal { stage_path: String },
    /// An S3 folder: `COPY INTO` this target (with `options` after its `FROM`), then read the files from `folder`.
    External {
        copy_target: String,
        options: String,
        folder: crate::store_paths::models::Location,
    },
}

/// One unload's files in S3, which the destination reads itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnloadedFiles {
    /// The unload's own folder.
    pub folder: crate::store_paths::models::Location,
    /// Each file's key below `folder`; none when the unload wrote no rows.
    pub keys: Vec<String>,
    /// The rows `COPY INTO` reports unloading.
    pub rows: u64,
}
