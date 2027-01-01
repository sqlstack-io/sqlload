//! The stable query module's contract, run on Postgres 17 in a container and DuckDB, and by hand on live BigQuery and Databricks; the BigQuery and Databricks backends' own tests on their fakes.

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
