//! Whether a failure is a cancel's interrupt.

use crate::load_cancel::constants::INTERRUPTED_STATEMENT;

/// Whether `error` is what DuckDB, MotherDuck or Postgres report for a statement a cancel interrupted, rather than a failure of its own.
pub(crate) fn interrupt_error(error: &str) -> bool {
    INTERRUPTED_STATEMENT
        .iter()
        .any(|interrupted| error.contains(interrupted))
}
