//! BigQuery as a source: tables and views that `include` finds, and query tables, read as Arrow through the Storage Read API; and the same through a caller's BigQuery session, whose client reads each query through that API and writes it here as Arrow files.

pub(crate) mod _helpers;
pub mod constants;
pub mod errors;
pub mod main;
pub mod models;

#[cfg(test)]
pub(crate) mod tests;
