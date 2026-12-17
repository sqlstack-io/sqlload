//! The SQL warehouse a Databricks connection's `http_path` names.

use crate::project::constants::DATABRICKS_WAREHOUSE_PATHS;

/// The ID of the SQL warehouse `http_path` names, such as `abc123` for `/sql/1.0/warehouses/abc123`, or why it names none.
pub fn databricks_warehouse_id(http_path: &str) -> Result<&str, String> {
    let path = http_path.trim().trim_start_matches('/');
    DATABRICKS_WAREHOUSE_PATHS
        .iter()
        .find_map(|prefix| path.strip_prefix(prefix))
        .map(|id| id.trim_end_matches('/'))
        .filter(|id| !id.is_empty() && !id.contains('/'))
        .ok_or_else(|| {
            format!(
                "http_path {http_path:?} is not a SQL warehouse's; SQLLoad runs statements on a SQL warehouse, such as /sql/1.0/warehouses/abc123"
            )
        })
}
