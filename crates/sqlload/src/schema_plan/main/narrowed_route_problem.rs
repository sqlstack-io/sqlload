//! Keep a table whose integers SQLLoad checks off the route where the destination reads its files itself.

use crate::schema_plan::models::LiveColumn;

/// Why the destination must not read the table's files itself: the first of `narrowed` (as [`SchemaPlan::narrowed`](crate::schema_plan::models::SchemaPlan::narrowed) lists them), whose 64-bit integers SQLLoad checks against the narrower live column they load into; `None` without one.
pub fn narrowed_route_problem(narrowed: &[(String, LiveColumn, bool)]) -> Option<String> {
    narrowed.first().map(|(name, live, _)| {
        format!(
            "column {name} loads 64-bit integers into the table's {} column, whose range SQLLoad checks",
            live.column_type
        )
    })
}
