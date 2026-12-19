//! Whether a caller's session can be read as a `session` source.

use crate::adapters::session::constants::SOURCE_SESSION_KINDS;
use crate::adapters::session::models::{Primitive, SessionConnection};
use crate::column_types::models::Warehouse;

/// Why a `session` source can't read through `connection`, naming its kind or the call it lacks: a warehouse SQLLoad can't read through a session yet, a Snowflake session without `stage_files`, which downloads what `COPY INTO` unloads to the user stage, or a BigQuery or Databricks session without `query_arrow`, which reads a query's result with the client's bulk Arrow read; `None` when it can.
pub(in crate::adapters) fn source_refused(connection: &SessionConnection) -> Option<String> {
    let kind = connection.kind();
    match connection.warehouse {
        _ if !SOURCE_SESSION_KINDS.contains(&kind) => Some(format!(
            "a {kind} session can't be read as a source yet"
        )),
        Warehouse::Snowflake if !connection.caller.supports(Primitive::StageFiles) => Some(
            "a snowflake session is read as a source only when it implements stage_files, which downloads the files COPY INTO unloads to the user stage".to_owned(),
        ),
        Warehouse::BigQuery | Warehouse::Databricks
            if !connection.caller.supports(Primitive::QueryArrow) =>
        {
            Some(format!(
                "a {kind} session is read as a source only when it implements query_arrow, which writes a query's result as Arrow files through the client's bulk read"
            ))
        }
        _ => None,
    }
}
