//! Drop the staging tables crashed loads left.

use crate::adapters::contract::constants::STALE_STAGING_HOURS;
use crate::adapters::contract::models::TableName;
use crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter;
use crate::adapters::dispatch::main::session::execute::execute;
use crate::adapters::dispatch::main::session::text_values::text_values;
use crate::adapters::dispatch::models::Destination;
use crate::column_types::models::Warehouse;
use crate::loader::errors::LoaderError;

/// Drop the staging tables in `name`'s schema that crashed loads left: untouched for a day on Snowflake, every one in a local DuckDB file (see [`only_writer`]), named over a day old elsewhere, and none on Postgres, whose staging tables are temporary and went with their session (any table in the schema is someone's own); returns how many.
pub async fn drop_stale_staging(
    destination: &Destination,
    name: &TableName,
    warehouse: Warehouse,
) -> Result<usize, LoaderError> {
    if warehouse == Warehouse::Postgres {
        return Ok(0);
    }
    let database = match destination {
        Destination::Snowflake(snowflake) => Some(snowflake.database.as_str()),
        Destination::Databricks(databricks) => Some(databricks.catalog.as_str()),
        Destination::BigQuery(bigquery) => Some(bigquery.project.as_str()),
        _ => None,
    };
    let adapter = sql_adapter(warehouse);
    let found = text_values(
        destination,
        adapter.list_staging_relations_sql(&listed_name(destination, name), database),
    )
    .await?;
    let before = match only_writer(destination) {
        true => chrono::NaiveDateTime::MAX,
        false => (chrono::Utc::now() - chrono::Duration::hours(STALE_STAGING_HOURS)).naive_utc(),
    };
    let drops = adapter.render_stale_staging(name, &found, before);
    let dropped = drops.len();
    execute(destination, drops).await?;
    Ok(dropped)
}

/// The name whose schema DuckDB lists staging tables in: without its database, as DuckDB has no `<catalog>.information_schema` and lists only the current database's (where MotherDuck's tables are); `name` elsewhere.
fn listed_name(destination: &Destination, name: &TableName) -> TableName {
    match destination {
        Destination::DuckDb(_) => TableName {
            database: None,
            ..name.clone()
        },
        _ => name.clone(),
    }
}

/// Whether this load is the only one writing `destination`: a local DuckDB file, which DuckDB locks to the one process that opens it to write, and which no other load of this process writes now (DuckDB lets a second instance in the same process open it; see [`WrittenFile`](crate::adapters::duckdb::models::WrittenFile)), so a staging or build table found in it before the load's tables start was left by a load that ended without dropping it (killed), however recently. MotherDuck and a caller's session are shared.
fn only_writer(destination: &Destination) -> bool {
    match destination {
        Destination::DuckDb(duckdb) => (duckdb.written.as_ref()).is_some_and(|file| file.alone()),
        _ => false,
    }
}
