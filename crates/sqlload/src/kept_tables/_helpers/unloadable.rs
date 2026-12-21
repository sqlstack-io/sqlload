//! The appends, merges and keyed delete_inserts refused into a table a load adopts.

use crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter;
use crate::files_source::constants::SOURCE_FILE_COLUMN;
use crate::load_naming::main::metadata_name::metadata_name;
use crate::load_naming::models::MetadataRole;
use crate::loader::models::TableSpec;
use crate::project::models::WriteStrategy;
use crate::row_batches::models::Unnest;
use crate::schema_plan::constants::CDC_DELETED_AT_COLUMN;

/// Why an `append`, `merge` or keyed `delete_insert` of `spec` can't load the table it adopts: on ClickHouse, which publishes a merge's partitions, and an append's touching more than one, by copying the table and swapping the copy in, losing the rows other writers add meanwhile; a `--sync-deletes` key scan or `deletes = "soft"`, which mark rows by `_sqlload_*` columns the table lacks; and `unnest`, whose child rows name their parent's row id, which the table lacks; and a files source's `delete_insert`, which finds each key's earlier rows by their source file. `deletes_from` with `deletes = "hard"` deletes the rows its tombstones name by key, so it loads.
pub(crate) fn unloadable(spec: &TableSpec) -> Option<(String, &'static str)> {
    if sql_adapter(spec.warehouse).publishes_by_copy() {
        let write = match spec.strategy {
            WriteStrategy::Merge => "merge publishes its partitions",
            WriteStrategy::DeleteInsert => "delete_insert publishes the partitions of its keys",
            _ => "append publishes its rows, wherever they touch more than one partition,",
        };
        return Some((
            format!(
                "a ClickHouse {write} by copying the table and swapping the copy in, which would lose the rows other writers add meanwhile"
            ),
            "load it into a table SQLLoad creates",
        ));
    }
    if spec.strategy == WriteStrategy::DeleteInsert && spec.files.is_some() {
        return Some((
            format!(
                "a files source's delete_insert finds the rows of each key's earlier files by {SOURCE_FILE_COLUMN}, which it lacks"
            ),
            "load it with write_strategy = \"append\" or \"merge\"",
        ));
    }
    if spec.deletes.as_ref().is_some_and(|deletes| deletes.scan) {
        return Some((
            "--sync-deletes marks the rows of keys the source no longer holds by the _sqlload_* columns, which it lacks".to_owned(),
            "load it without --sync-deletes; deletes_from with deletes = \"hard\" deletes the rows its tombstones name by key",
        ));
    }
    if spec.soft_deletes() {
        return Some((
            format!(
                "deletes = \"soft\" marks deleted rows in {CDC_DELETED_AT_COLUMN}, which it lacks"
            ),
            "set deletes = \"hard\", which deletes the rows by key",
        ));
    }
    (spec.unnest != Unnest::None).then(|| {
        (
            format!(
                "unnest links its child tables' rows to their parent rows by {}, which it lacks",
                metadata_name(spec.compat, MetadataRole::RowId)
            ),
            "load it without unnest",
        )
    })
}
