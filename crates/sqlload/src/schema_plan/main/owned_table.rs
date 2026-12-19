//! Whether SQLLoad created a table.

use crate::load_naming::main::metadata_name::metadata_name;
use crate::load_naming::models::{Compat, MetadataRole};
use crate::schema_plan::models::LiveColumn;

/// Whether the table of `live` columns is SQLLoad's own: it has `compat`'s load id column (`_sqlload_load_id`), which SQLLoad adds to every table it creates and never to a table it keeps as it is.
pub fn owned_table(live: &[LiveColumn], compat: Compat) -> bool {
    live.iter().any(|live| {
        live.name
            .eq_ignore_ascii_case(metadata_name(compat, MetadataRole::LoadId))
    })
}
