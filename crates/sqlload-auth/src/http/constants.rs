pub const UNAUTHORIZED: u16 = 401;
pub const TOO_MANY_REQUESTS: u16 = 429;
pub const FIRST_SERVER_ERROR: u16 = 500;
/// How long opening a connection may take unless a connection sets its own.
pub const DEFAULT_CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);
