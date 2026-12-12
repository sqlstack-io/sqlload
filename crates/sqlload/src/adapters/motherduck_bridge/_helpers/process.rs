//! The bridge process: starting it, sending it requests, and routing its replies.

use std::sync::PoisonError;
use std::sync::atomic::Ordering;
use std::sync::mpsc::{Receiver, channel};

use crate::adapters::motherduck_bridge::errors::BridgeError;
use crate::adapters::motherduck_bridge::models::{BridgeCursor, BridgeProcess};
/// Send `request` with an id of its own; the receiver gets its reply, or why the bridge stopped first.
pub(crate) fn send(
    process: &BridgeProcess,
    mut request: serde_json::Value,
) -> Result<Receiver<Result<serde_json::Value, BridgeError>>, BridgeError> {
    let id = process.next_request.fetch_add(1, Ordering::Relaxed);
    request["id"] = id.into();
    let (reply, received) = channel();
    let mut replies = process
        .replies
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    if let Some(stopped) = &replies.stopped {
        return Err(BridgeError::Stopped(stopped.clone()));
    }
    replies.waiting.insert(id, reply);
    drop(replies);
    if process.lines.send(request.to_string()).is_err() {
        return Err(BridgeError::Stopped(format!(
            "the MotherDuck bridge on {} is closed",
            process.python
        )));
    }
    Ok(received)
}

/// Send `request` on `cursor` and wait for its reply, failed or not, or why the bridge stopped first.
pub(crate) async fn ask(
    cursor: &BridgeCursor,
    request: serde_json::Value,
) -> Result<serde_json::Value, BridgeError> {
    let received = send(&cursor.process, request)?;
    let python = cursor.process.python.clone();
    tokio::task::spawn_blocking(move || received.recv())
        .await
        .map_err(|error| BridgeError::Stopped(error.to_string()))?
        .map_err(|_| BridgeError::Stopped(format!("the MotherDuck bridge on {python} stopped")))?
}

/// `reply`'s failure, as its message and its Python error type; `None` when it succeeded.
pub(crate) fn failure(reply: &serde_json::Value) -> Option<(String, String)> {
    if reply["ok"].as_bool() == Some(true) {
        return None;
    }
    let text = |key: &str| reply[key].as_str().unwrap_or_default().to_owned();
    Some((text("error"), text("type")))
}
