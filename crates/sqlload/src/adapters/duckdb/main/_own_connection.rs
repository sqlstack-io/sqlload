//! Give one table's load its own connection.

#[cfg(feature = "duckdb")]
use crate::adapters::duckdb::_helpers::blocking::own_local;
use crate::adapters::duckdb::errors::DuckDbError;
use crate::adapters::duckdb::models::{DuckDbConnection, DuckDbDestination};
use crate::adapters::motherduck_bridge::main::fork_connection::fork_connection;
use crate::load_cancel::main::interrupt_on_cancel::interrupt_on_cancel;
use crate::memory_budget::main::table_memory::table_memory;

/// A new connection to the same database, so one table's transaction never mixes with another table's loading at the same time. Under the memory watchdog, the table it loads can have the connection's running statement interrupted; on a MotherDuck bridge, the thread that interrupts it holds the bridge weakly, so the connection keeps its last handle and the bridge exits on the command's own path.
pub(in crate::adapters) fn own_connection(
    destination: &DuckDbDestination,
) -> Result<DuckDbDestination, DuckDbError> {
    let watched = table_memory();
    let (sender, receiver) = std::sync::mpsc::channel::<()>();
    let connection = match &destination.connection {
        #[cfg(feature = "duckdb")]
        DuckDbConnection::Local(connection) => own_local(connection, watched.is_some(), receiver)?,
        DuckDbConnection::Bridge(bridge) => {
            let forked = fork_connection(bridge);
            if watched.is_some() {
                let (process, cursor) = (
                    std::sync::Arc::downgrade(&forked.cursor.process),
                    forked.cursor.id,
                );
                std::thread::spawn(move || {
                    for () in receiver {
                        let Some(process) = process.upgrade() else {
                            break;
                        };
                        let interrupt = serde_json::json!({"op": "interrupt", "cursor": cursor});
                        let _ = process.lines.send(interrupt.to_string());
                    }
                });
            }
            DuckDbConnection::Bridge(forked)
        }
        DuckDbConnection::Caller(session) => DuckDbConnection::Caller(session.clone()),
    };
    interrupt_cancelled(&connection)?;
    if let Some(watched) = watched {
        watched
            .table
            .interrupts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(sender);
    }
    Ok(DuckDbDestination {
        connection,
        ddl: destination.ddl.clone(),
        motherduck: destination.motherduck,
        bridge_duckdb: destination.bridge_duckdb.clone(),
        memory: destination.memory,
        own_limit: destination.own_limit,
        unflushed: destination.unflushed.clone(),
        secrets: destination.secrets.clone(),
        stage: destination.stage.clone(),
        written: destination.written.clone(),
    })
}

/// Have a cancel of the table's load interrupt the statement `connection` runs: a local connection through its interrupt handle, a MotherDuck bridge's cursor through the bridge's `interrupt`, held weakly so the bridge still exits on the command's own path; a caller's session is interrupted by the caller.
fn interrupt_cancelled(connection: &DuckDbConnection) -> Result<(), DuckDbError> {
    match connection {
        #[cfg(feature = "duckdb")]
        DuckDbConnection::Local(local) => {
            let handle = local
                .lock()
                .map_err(|_| DuckDbError::Task("the connection lock is poisoned".to_owned()))?
                .interrupt_handle();
            interrupt_on_cancel(move || handle.interrupt());
        }
        DuckDbConnection::Bridge(bridge) => {
            let (process, cursor) = (
                std::sync::Arc::downgrade(&bridge.cursor.process),
                bridge.cursor.id,
            );
            interrupt_on_cancel(move || {
                if let Some(process) = process.upgrade() {
                    let interrupt = serde_json::json!({"op": "interrupt", "cursor": cursor});
                    let _ = process.lines.send(interrupt.to_string());
                }
            });
        }
        DuckDbConnection::Caller(_) => {}
    }
    Ok(())
}
