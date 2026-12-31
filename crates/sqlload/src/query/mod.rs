//! Read-only queries and catalog listings on a warehouse connection, with the source's own types as Arrow; a stable module, whose API CI checks for breaking changes.

pub(crate) mod _helpers;
pub mod constants;
pub mod errors;
pub mod main;
pub mod models;
#[cfg(test)]
mod tests;
pub(crate) mod types;
