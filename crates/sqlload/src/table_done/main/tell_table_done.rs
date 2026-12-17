//! Tell the running load's caller a table finished.

use crate::loader::models::TableOutcome;
use crate::table_done::_helpers::scope::TABLE_DONE;

/// Call the running load's table-done callback with `outcome`; nothing outside a load that has one.
pub fn tell_table_done(outcome: &TableOutcome) {
    let _ = TABLE_DONE.try_with(|heard| heard(outcome));
}
