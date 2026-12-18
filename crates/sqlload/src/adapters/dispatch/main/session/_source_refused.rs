//! Whether a caller's session can be read as a `session` source.

use crate::adapters::session::constants::SOURCE_SESSION_KINDS;
use crate::adapters::session::models::{Primitive, SessionConnection};
use crate::column_types::models::Warehouse;

/// Why a `session` source can't read through `connection`, naming its kind or the call it lacks: a warehouse SQLLoad can't read through a session yet, or a Snowflake session without `stage_files`, which downloads what `COPY INTO` unloads to the user stage; `None` when it can.
pub(in crate::adapters) fn source_refused(connection: &SessionConnection) -> Option<String> {
    let kind = connection.kind();
    match connection.warehouse {
        _ if !SOURCE_SESSION_KINDS.contains(&kind) => Some(format!(
            "a {kind} session can't be read as a source yet"
        )),
        Warehouse::Snowflake if !connection.caller.supports(Primitive::StageFiles) => Some(
            "a snowflake session is read as a source only when it implements stage_files, which downloads the files COPY INTO unloads to the user stage".to_owned(),
        ),
        _ => None,
    }
}
