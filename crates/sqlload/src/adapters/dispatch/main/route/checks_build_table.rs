//! Whether a destination runs a `replace`'s checks on the table it builds from files it reads itself.

use crate::column_types::models::Warehouse;

/// Whether a `replace` into `warehouse` that copies a files source's files in place runs its checks on the build table before it replaces the table, so the files keep the direct route: Snowflake's.
pub fn checks_build_table(warehouse: Warehouse) -> bool {
    warehouse == Warehouse::Snowflake
}
