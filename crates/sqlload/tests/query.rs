//! The stable query module's contract, run on each warehouse: Postgres 17 in a container, DuckDB, BigQuery on the fake BigQuery and Databricks on the fake Databricks, with live cases run by hand.

#[path = "query/helpers.rs"]
mod helpers;
#[path = "query/test_bigquery_fake.rs"]
mod test_bigquery_fake;
#[path = "query/test_contract.rs"]
mod test_contract;
#[path = "query/test_databricks_fake.rs"]
mod test_databricks_fake;
#[path = "query/test_live.rs"]
mod test_live;
#[path = "query/test_types.rs"]
mod test_types;
