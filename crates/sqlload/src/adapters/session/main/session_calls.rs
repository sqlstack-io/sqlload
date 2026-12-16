//! The calls a caller's session takes on each warehouse, so a caller declares the ones its sessions implement and knows which routes the others refuse.

use crate::adapters::session::constants::SESSION_CALLS;

/// By connection kind, as [`SessionConnection::kind`](crate::adapters::session::models::SessionConnection::kind) spells it: `required`, the calls without which a session cannot load, and `optional`, each call with the route it enables, refused without it.
pub fn session_calls() -> serde_json::Value {
    SESSION_CALLS
        .iter()
        .map(|calls| {
            let optional: serde_json::Map<String, serde_json::Value> = calls
                .optional
                .iter()
                .map(|(call, route)| (call_name(*call), serde_json::Value::from(*route)))
                .collect();
            let required: Vec<String> = calls.required.iter().copied().map(call_name).collect();
            (
                calls.warehouse.to_owned(),
                serde_json::json!({ "required": required, "optional": optional }),
            )
        })
        .collect::<serde_json::Map<String, serde_json::Value>>()
        .into()
}

/// `call` as a caller names it.
fn call_name(call: crate::adapters::session::models::Primitive) -> String {
    serde_json::to_value(call)
        .ok()
        .and_then(|name| name.as_str().map(str::to_owned))
        .unwrap_or_default()
}
