//! Tables a load keeps as they are: an existing table SQLLoad didn't create, under the target's `keep_existing_tables = true` (as Postgres keeps every such table), and the writes refused into them.

pub(crate) mod _helpers;
pub mod constants;
pub mod main;
