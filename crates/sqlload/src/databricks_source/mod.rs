//! Databricks as a source: tables and views that `include` finds in a Unity Catalog catalog, and query tables, read as Arrow through the Statement Execution API's result links; and the same through a caller's Databricks session, whose connector reads each query with Arrow results and cloud fetch and writes it here as Arrow files.

pub(crate) mod _helpers;
pub mod constants;
pub mod errors;
pub mod main;
pub mod models;

#[cfg(test)]
pub(crate) mod tests;
