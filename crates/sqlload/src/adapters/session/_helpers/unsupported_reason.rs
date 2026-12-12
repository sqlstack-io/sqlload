//! Why a caller's session takes a route SQLLoad's own connection would not.

use crate::adapters::session::constants::{
    DATABRICKS_ROUTE, DEFAULT_ROUTE, MOTHERDUCK_ROUTE, SNOWFLAKE_STAGE_ROUTE, UNSUPPORTED_ROUTES,
};
use crate::adapters::session::models::SessionDestination;
use crate::column_types::models::Warehouse;

/// The reason `UNSUPPORTED_ROUTES` declares for the route `destination` takes, or `None` when it takes the route SQLLoad's own connection would.
pub(crate) fn unsupported_reason(destination: &SessionDestination) -> Option<&'static str> {
    let connection = &destination.connection;
    let route = match (connection.warehouse, connection.motherduck) {
        (Warehouse::Snowflake, _) => destination.stage.as_ref().map(|_| SNOWFLAKE_STAGE_ROUTE)?,
        (Warehouse::DuckDb, true) => MOTHERDUCK_ROUTE,
        (Warehouse::Databricks, _) => DATABRICKS_ROUTE,
        (Warehouse::DuckDb | Warehouse::BigQuery | Warehouse::ClickHouse, _) => DEFAULT_ROUTE,
        (Warehouse::Postgres | Warehouse::Parquet, _) => return None,
    };
    UNSUPPORTED_ROUTES
        .iter()
        .find(|declared| declared.warehouse == connection.kind() && declared.route == route)
        .map(|declared| declared.reason)
}
