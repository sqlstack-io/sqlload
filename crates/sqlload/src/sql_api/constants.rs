use std::time::Duration;

pub const STATEMENT_TIMEOUT_SECS: u64 = 600;
pub const ASYNC_ACCEPTED: u16 = 202;
pub const POLL_INTERVAL: Duration = Duration::from_millis(300);
/// The result format statements in a driver session ask for: rows as JSON text, as the SQL API sends them.
pub const DRIVER_RESULT_FORMAT: &str = "JSON";

/// How the driver protocol writes a true boolean in a JSON result.
pub const DRIVER_TRUE: &str = "1";

/// How long a request to the SQL API may take unless the connection sets `network_timeout`: the HTTP client's own limit.
pub const SQL_API_REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(300);
