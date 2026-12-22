//! The handle that cancels a load.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};

use crate::load_cancel::types::Interrupt;

/// Cancels a load from outside it, given as [`PlanOptions::cancel`](crate::loader::models::PlanOptions::cancel). Once cancelled, no table starts, and each one loading stops before its next batch write or commit, so a batch it has not committed never commits and a `replace` or `--reload` table never swaps in: its destination stays as it was. Batches an `append`, `merge` or `delete_insert` table committed before stay. A statement running on a table's own DuckDB, MotherDuck or Postgres connection, or reading a Postgres source, is interrupted (rolling back); on any other connection it finishes first. Each table it stopped or kept from starting fails with [`LOAD_CANCELLED`](crate::load_cancel::constants::LOAD_CANCELLED), and once it is cancelled, a planning step that fails or a plan with problems is that error (see [`plan_project`](crate::loader::main::plan_project::plan_project)). Clones cancel the same load.
#[derive(Debug, Clone, Default)]
pub struct LoadCancel(Arc<CancelState>);

/// What a [`LoadCancel`]'s clones share.
#[derive(Debug, Default)]
struct CancelState {
    cancelled: AtomicBool,
    /// The tables loading under it, each held only by its own load.
    tables: Mutex<Vec<Weak<TableCancel>>>,
}

/// One table's part of a cancel: the interrupts of the statements its connections run, each sent at most once, and dropped once the table closes.
#[derive(Default)]
pub(crate) struct TableCancel {
    interrupts: Mutex<Vec<Interrupt>>,
}

impl std::fmt::Debug for TableCancel {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("TableCancel")
    }
}

impl LoadCancel {
    /// Cancel the load and interrupt the statements its tables' own connections are running; calling it again changes nothing.
    pub fn cancel(&self) {
        if self.0.cancelled.swap(true, Ordering::SeqCst) {
            return;
        }
        let tables: Vec<Arc<TableCancel>> = (self.0.tables.lock())
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter_map(Weak::upgrade)
            .collect();
        for table in tables {
            table.interrupt();
        }
    }

    /// Whether the load was cancelled.
    pub fn is_cancelled(&self) -> bool {
        self.0.cancelled.load(Ordering::SeqCst)
    }

    /// A new table's part of this cancel, interrupted with the load's other tables while the table holds it.
    pub(crate) fn table(&self) -> Arc<TableCancel> {
        let table = Arc::new(TableCancel::default());
        let mut tables = (self.0.tables.lock()).unwrap_or_else(PoisonError::into_inner);
        tables.retain(|held| held.strong_count() > 0);
        tables.push(Arc::downgrade(&table));
        table
    }
}

impl TableCancel {
    /// Call `interrupt` when `cancel`, the table's load's, is cancelled while the table loads; at once when it already was. It is kept before the cancel is read, so a cancel arriving meanwhile sends it either way, and only once. A `kept` interrupt outlasts [`quiet`](Self::quiet).
    pub(crate) fn on_cancel(
        &self,
        interrupt: Box<dyn FnOnce() + Send>,
        kept: bool,
        cancel: &LoadCancel,
    ) {
        (self.interrupts.lock())
            .unwrap_or_else(PoisonError::into_inner)
            .push((interrupt, kept));
        if cancel.is_cancelled() {
            self.interrupt();
        }
    }

    /// Send, once, every interrupt the table's connections registered.
    fn interrupt(&self) {
        let interrupts =
            std::mem::take(&mut *(self.interrupts.lock()).unwrap_or_else(PoisonError::into_inner));
        for (interrupt, _) in interrupts {
            interrupt();
        }
    }

    /// Drop the interrupts registered so far, except the kept ones, so no cancel sends them: a closing table's clean-up statements finish, while a source session the table reads from again stays interruptible.
    pub(crate) fn quiet(&self) {
        (self.interrupts.lock())
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|(_, kept)| *kept);
    }
}

impl PartialEq for LoadCancel {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for LoadCancel {}
