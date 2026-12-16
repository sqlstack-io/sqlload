//! The calls a caller's session takes on each warehouse, so a caller declares the ones its sessions implement and knows which routes the others refuse.

use crate::adapters::session::constants::SESSION_CALLS;
use crate::adapters::session::models::{Primitive, SessionCalls};

/// By connection kind, as [`SessionConnection::kind`](crate::adapters::session::models::SessionConnection::kind) spells it: `required`, the calls without which a session cannot load, and `optional`, each call with the route it enables, refused without it.
pub fn session_calls() -> serde_json::Value {
    SESSION_CALLS
        .iter()
        .map(|calls| {
            (
                calls.warehouse.to_owned(),
                serde_json::json!({ "required": calls.required, "optional": optional_calls(calls) }),
            )
        })
        .collect::<serde_json::Map<String, serde_json::Value>>()
        .into()
}

/// Each of `calls`' optional calls, by the name a caller declares it by, with the route it enables.
fn optional_calls(calls: &SessionCalls) -> serde_json::Map<String, serde_json::Value> {
    calls
        .optional
        .iter()
        .map(|(call, route)| (call_name(*call), serde_json::Value::from(*route)))
        .collect()
}

/// `call` as a caller names it: its serde name, a plain string for every [`Primitive`].
fn call_name(call: Primitive) -> String {
    serde_json::json!(call)
        .as_str()
        .map(str::to_owned)
        .unwrap_or_default()
}
