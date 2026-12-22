//! Let a cancel stop the statement a Postgres source's client runs.

use crate::load_cancel::main::interrupt_reads_on_cancel::interrupt_reads_on_cancel;
use crate::load_cancel::main::load_cancellable::load_cancellable;
use crate::postgres_source::main::cancel_session::cancel_session;
use crate::postgres_source::models::SessionCancel;
use crate::project::main::postgres_address::postgres_address;
use crate::project::models::ProjectConfig;

/// `opened`, a session on `connection`, a cancel of the running load now stopping the statement it runs (see [`cancel_session`]), also after its table closed (see [`interrupt_reads_on_cancel`]); a session closed by then is skipped. Nothing outside a load that can be cancelled.
pub(crate) fn interrupt_source_on_cancel<T>(
    project: &ProjectConfig,
    connection: &str,
    (opened, session): (T, SessionCancel),
) -> T {
    if !load_cancellable() {
        return opened;
    }
    let (project, connection) = (project.clone(), connection.to_owned());
    let runtime = tokio::runtime::Handle::current();
    interrupt_reads_on_cancel(move || {
        if session.open.strong_count() == 0 {
            return;
        }
        runtime.spawn(async move {
            let cancelled = async {
                let address = postgres_address(&project, &connection)?;
                cancel_session(address, &session)
                    .await
                    .map_err(|error| error.to_string())
            };
            if let Err(error) = cancelled.await {
                tracing::warn!(%error, "the cancel couldn't stop the statement the Postgres source runs, so it finishes first");
            }
        });
    });
    opened
}
