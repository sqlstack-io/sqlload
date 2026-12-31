//! The stable query module's contract, run on each warehouse: Postgres 17 in a container, and DuckDB.

#[path = "query/helpers.rs"]
mod helpers;
#[path = "query/test_contract.rs"]
mod test_contract;
#[path = "query/test_types.rs"]
mod test_types;
