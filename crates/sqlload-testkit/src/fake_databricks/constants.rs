/// The staging volume every fake workspace has, as a connection names it.
pub const FAKE_VOLUME: &str = "main.raw.stage";
/// The same volume as the Files API addresses it.
pub const FAKE_VOLUME_PATH: &str = "/Volumes/main/raw/stage";
/// The catalog the fake's tables live in.
pub const FAKE_CATALOG: &str = "main";
/// Where the fake hands out OAuth tokens.
pub const TOKEN_PATH: &str = "/oidc/v1/token";
/// How every request the fake accepts is authorized; the token's own text follows.
pub const TOKEN_PREFIX: &str = "Bearer fake-token-";
/// The disposition and format of a statement whose result a source downloads as Arrow files.
pub const LINKS_DISPOSITION: &str = "EXTERNAL_LINKS";
pub const ARROW_FORMAT: &str = "ARROW_STREAM";
/// The statement a query connection opens with, to learn the session's time zone.
pub const CURRENT_TIMEZONE: &str = "SELECT current_timezone()";
/// The zone the fake answers `CURRENT_TIMEZONE` with when a test set none.
pub const UTC_ZONE: &str = "Etc/UTC";
/// The prefix that asks for a query's columns rather than its rows.
pub const DESCRIBE_QUERY: &str = "DESCRIBE QUERY ";

/// The wait and timeout action Databricks refuses together: a statement that does not wait cannot be cancelled when its wait ends.
pub const NO_WAIT: &str = "0s";
pub const CANCEL_ON_WAIT_TIMEOUT: &str = "CANCEL";
