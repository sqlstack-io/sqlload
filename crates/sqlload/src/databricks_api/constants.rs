use std::time::Duration;

/// The Statement Execution API.
pub const STATEMENTS_PATH: &str = "/api/2.0/sql/statements";

/// The Files API for files, and for directories, in volumes.
pub const FILES_PATH: &str = "/api/2.0/fs/files";
pub const DIRECTORIES_PATH: &str = "/api/2.0/fs/directories";

/// How long a statement request waits for its result before it is polled instead.
pub const WAIT_TIMEOUT: &str = "30s";

/// Between polls of a running statement.
pub const POLL_INTERVAL: Duration = Duration::from_millis(500);

/// The HTTP status a request with an expired token gets.
pub const UNAUTHORIZED: u16 = 401;

/// The HTTP status Databricks refuses a token it doesn't know with, as a revoked or mistyped personal access token.
pub const FORBIDDEN: u16 = 403;

/// What Databricks says when it refuses a token with [`FORBIDDEN`], as opposed to a missing permission.
pub const INVALID_TOKEN_MESSAGE: &str = "Invalid access token";

/// The HTTP status of a missing file or directory.
pub const NOT_FOUND: u16 = 404;

/// The HTTP status of a directory that still holds entries.
pub const CONFLICT: u16 = 409;
