//! Read-only queries and catalog listings on a warehouse connection, with the source's own types as Arrow. This module is stable: its public names and behaviour change only with a minor release's notice, and CI checks its API for breaking changes.
//!
//! Open a [`Connection`](models::Connection) from a project's [`ConnectionConfig`](crate::project::models::ConnectionConfig) with [`open_connection`](main::open_connection::open_connection), then run [`query`](main::query::query) or list the catalog. A statement's parameters are `$1`, `$2` and so on. Each column comes back with its exact Arrow type; a type Arrow has none for comes back as the warehouse's exact text, its field's metadata naming the type ([`SOURCE_TYPE_KEY`](constants::SOURCE_TYPE_KEY)) and marking it text ([`AS_TEXT_KEY`](constants::AS_TEXT_KEY)).

pub(crate) mod _helpers;
pub mod constants;
pub mod errors;
pub mod main;
pub mod models;
pub(crate) mod types;
