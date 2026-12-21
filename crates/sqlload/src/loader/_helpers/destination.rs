use std::collections::{BTreeMap, BTreeSet};

use crate::adapters::contract::constants::{COMMIT_STATEMENT, ROLLBACK_STATEMENT};
use crate::adapters::contract::main::escape_literal::escape_literal;
use crate::adapters::contract::models::BoundParameter;
use crate::adapters::contract::models::TableName;
use crate::adapters::contract::models::WriteMode;
use crate::adapters::contract::types::SqlAdapter;
use crate::adapters::contract::types::TableWriter;
use crate::adapters::dispatch::main::dialect::files_destination::files_destination;
use crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter;
use crate::adapters::dispatch::main::session::clean_stage::clean_stage;
use crate::adapters::dispatch::main::session::drop_stale_staging::drop_stale_staging;
use crate::adapters::dispatch::main::session::execute::execute;
use crate::adapters::dispatch::main::session::execute_ddl::execute_ddl;
use crate::adapters::dispatch::main::session::single_text::single_text;
use crate::adapters::dispatch::main::session::table_names::table_names;
use crate::adapters::dispatch::models::Destination;
use crate::adapters::files::constants::PARQUET_SUFFIX;
use crate::adapters::files::main::close_writer::close_writer;
use crate::adapters::files::main::commit_replaced::commit_replaced;
use crate::adapters::files::main::mark_pending::mark_pending;
use crate::adapters::files::main::newest_load_files::newest_load_files;
use crate::adapters::files::main::open_writer::open_writer;
use crate::adapters::files::main::partitions_finished::partitions_finished;
use crate::adapters::files::main::swap_folder::swap_folder;
use crate::adapters::files::main::write_loaded_files::write_loaded_files;
use crate::adapters::files::main::write_rows::write_rows;
use crate::adapters::files::models::{FilesDestination, FolderClaim, TableFiles, TablePath};
use crate::adapters::files::models::{FilesWriter, WriterRequest};
use crate::adapters::files::models::{PartitionFolder, PendingPhase, PendingRun, ReplacedFiles};
use crate::batch_plan::main::read_in_order::read_in_order;
use crate::batch_plan::main::window_at::window_at;
use crate::batch_plan::models::{CursorWindow, WindowPlan};
use crate::column_types::models::{ColumnType, Warehouse};
use crate::commit_spool::main::held_rows::held_rows;
use crate::commit_spool::models::Spool;
use crate::committed_rows::main::add_committed::add_committed;
use crate::file_store::main::delete_files::delete_files;
use crate::file_store::models::{OpenFolder, StoredFile};
use crate::files_source::constants::NANOSECOND_SCALE;
use crate::files_source::constants::{
    SOURCE_FILE_COLUMN, SOURCE_ROW_COLUMN, SOURCE_VERSION_COLUMN,
};
use crate::files_source::main::footer_columns::footer_columns;
use crate::files_source::main::read_footers::read_footers;
use crate::files_source::main::text_charset::text_charset;
use crate::files_source::models::{DataFile, LoadedFile};
use crate::files_source::models::{FileColumn, SourceFormat, StoredRead};
use crate::kept_tables::main::adopts::adopts;
use crate::load_cancel::constants::LOAD_CANCELLED;
use crate::load_cancel::main::load_cancelled::load_cancelled;
use crate::load_naming::main::metadata_name::metadata_name;
use crate::load_naming::models::MetadataRole;
use crate::loader::_helpers::publish::window_filter;
use crate::loader::_helpers::publish::{staged_columns, write_target};
use crate::loader::_helpers::resolve::{display_name, source_spelled_table};
use crate::loader::_helpers::sources::{ReadPart, read_source};
use crate::loader::_helpers::specs::folder_of;
use crate::loader::_helpers::table_plan::blocked_plan;
use crate::loader::_helpers::table_plan::{change_lines, schema_statements};
use crate::loader::constants::{CATALOG_CONFLICT, CATALOG_CONFLICT_TRIES, COALESCED_BYTES};
use crate::loader::errors::LoaderError;
use crate::loader::models::SourceReader;
use crate::loader::models::{CommitRange, Publisher, PythonFeed, PythonLoad};
use crate::loader::models::{Cuts, Pending, Pieces, RowGroupSeen};
use crate::loader::models::{
    FilesSink, FilesSource, LiveFiles, LoadRun, ProjectPlan, TablePlan, TableSpec, UnreadSharing,
};
use crate::masking::main::mask_batch::mask_batch;
use crate::memory_budget::constants::{
    DUCKDB_COMMIT_PERCENT, DUCKDB_ROW_GROUP_PERCENT, DUCKDB_ROW_GROUP_ROWS, HOLDING_DIVISOR,
    LARGE_VALUE_BYTES, STAGED_COPIES, TABLE_SHARE_PARTS,
};
use crate::memory_budget::main::large_values::large_values;
use crate::memory_budget::main::needed_budget::needed_budget;
use crate::memory_budget::main::table_memory::table_memory;
use crate::memory_budget::models::DuckDbShare;
use crate::number_text::main::memory_text::memory_text;
use crate::number_text::main::thousands::thousands;
use crate::postgres_source::main::end_snapshot::end_snapshot;
use crate::postgres_source::main::share_snapshot::share_snapshot;
use crate::postgres_source::models::{ReadColumn, SourceTable};
use crate::project::models::{SourceConfig, WriteStrategy};
use crate::run_log::main::record_object_name::record_object_name;
use crate::run_log::main::runs_location::runs_location;
use crate::run_log::main::unfinished_marker::unfinished_marker;
use crate::run_log::main::unfinished_recovery::unfinished_recovery;
use crate::run_log::models::UnfinishedMarker;
use crate::schema_plan::models::{ColumnOrigin, DesiredColumn, LiveColumn, TableAction};
use crate::table_lease::constants::LEASE_REFRESH;
use crate::table_lease::main::keep_lease::keep_lease;
use crate::table_lease::main::lease_now::lease_now;
use crate::table_lease::main::release_lease::release_lease;
use crate::table_lease::models::Lease;
use arrow_array::RecordBatch;
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_select::concat::concat_batches;
use std::path::Path;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use tokio_postgres::Client;
use tokio_util::sync::CancellationToken;

/// Before a load: drop the staging tables crashed loads left in the schemas it writes to. A failure only warns.
pub(crate) async fn clean_staging(run: &LoadRun<'_>, plan: &ProjectPlan) {
    let mut schemas: BTreeMap<(String, Option<String>, String), &TablePlan> = BTreeMap::new();
    for table in plan
        .tables
        .iter()
        .filter(|table| table.schema.blocked.is_none() && table.output.is_none())
    {
        let name = &table.spec.destination;
        schemas
            .entry((
                table.spec.target.clone(),
                name.database.clone(),
                name.schema.clone(),
            ))
            .or_insert(table);
    }
    for table in schemas.into_values() {
        let Some(destination) = run.destinations.get(&table.spec.target) else {
            continue;
        };
        let name = &table.spec.destination;
        match drop_stale_staging(destination, name, table.spec.warehouse).await {
            Ok(0) => {}
            Ok(dropped) => {
                tracing::info!(dropped, schema = %name.schema, "dropped staging tables crashed loads left")
            }
            Err(error) => {
                tracing::warn!(%error, schema = %name.schema, "cannot clean up old staging tables")
            }
        }
    }
}

/// Remove the load folders failed runs left, over a day ago, on the stages this plan's tables use. A failure only warns.
pub(crate) async fn clean_stages(run: &LoadRun<'_>, plan: &ProjectPlan) {
    let mut seen: BTreeSet<String> = BTreeSet::new();
    for table in plan
        .tables
        .iter()
        .filter(|table| table.schema.blocked.is_none())
    {
        let Some(destination) = run.destinations.get(&table.spec.target) else {
            continue;
        };
        let stage = (
            table.spec.target.as_str(),
            table.stage.as_ref(),
            &table.spec.destination,
        );
        let copies_files = table
            .spec
            .files
            .as_ref()
            .is_some_and(|files| files.copy_to_internal_stage);
        let (checked, cleaned) = clean_stage(destination, stage, copies_files, seen).await;
        seen = checked;
        for (stage, removed) in cleaned {
            match removed {
                Ok(0) => {}
                Ok(removed) => {
                    tracing::info!(removed, %stage, "removed load folders failed runs left on the stage")
                }
                Err(error) => tracing::warn!(%error, %stage, "cannot clean up the stage"),
            }
        }
    }
}

/// The table's folder and partition folder in `destination`; no I/O.
pub(crate) fn table_folder(
    spec: &TableSpec,
    destination: &FilesDestination,
) -> Result<TablePath, String> {
    folder_of(
        spec.destination_path.as_deref(),
        (&spec.source_name, &spec.source_table),
        (&destination.connection, &destination.store),
    )
}

/// The schema of the newest load's files in the newest partition, or why it cannot be read (too many footers, conflicting types).
pub(crate) async fn live_schema(
    folder: &OpenFolder,
    listed: &TableFiles,
    max_footer_reads: usize,
) -> Result<Result<LiveFiles, Vec<String>>, LoaderError> {
    let newest: Vec<StoredFile> = listed
        .partitions
        .last()
        .map(|partition| newest_load_files(&parquet_files(&partition.files)))
        .unwrap_or_default();
    if newest.len() > max_footer_reads {
        return Ok(Err(vec![format!(
            "the newest load in {} wrote {} files, more footers than max_footer_reads = {max_footer_reads} allows reading for its schema; raise max_footer_reads on the target",
            folder.location,
            newest.len()
        )]));
    }
    let footers = read_footers(folder, &newest).await?;
    let (columns, conflicts) = footer_columns(&footers);
    if !conflicts.is_empty() {
        return Ok(Err(conflicts));
    }
    let live: Option<Vec<LiveColumn>> = (!footers.is_empty()).then(|| {
        columns
            .into_iter()
            .map(|column| LiveColumn {
                name: column.name,
                column_type: column.column_type.unwrap_or_else(ColumnType::Native),
                fraction_digits: None,
            })
            .collect()
    });
    Ok(Ok(LiveFiles { footers, live }))
}

/// The Parquet files among `files`, whose footers hold their schema; CSV files have none.
pub(crate) fn parquet_files(files: &[StoredFile]) -> Vec<StoredFile> {
    files
        .iter()
        .filter(|file| {
            file.relative_key
                .to_ascii_lowercase()
                .ends_with(PARQUET_SUFFIX)
        })
        .cloned()
        .collect()
}

/// The plan with every selected table blocked that shares its destination table with another configured table (selected or not) when either sets `constant_columns` and the load could remove or overwrite the other's rows: either uses `replace` or `delete_insert`, this run reloads it, it keeps its position in the run log (which is per destination table), or it merges on a `unique_key` without a constant column.
pub(crate) fn block_shared_destinations(
    mut plan: ProjectPlan,
    configured: &[TableSpec],
) -> ProjectPlan {
    for table in plan
        .tables
        .iter_mut()
        .filter(|table| table.schema.blocked.is_none())
    {
        let others: Vec<&TableSpec> = configured
            .iter()
            .filter(|other| shares_destination(&table.spec, other))
            .collect();
        let opted_in = !table.spec.constants.is_empty()
            || others.iter().any(|other| !other.constants.is_empty());
        if others.is_empty() || !opted_in {
            continue;
        }
        let reasons = shared_problems(table, &others);
        if !reasons.is_empty() {
            table.schema = blocked_plan(reasons);
        }
    }
    plan
}

/// `specs` with `shared_destination` set on each that another of the `configured` tables loads into the same destination table as, or, when `unknown` (a source's tables could not be listed, so one of them might), on each with constant columns.
pub(crate) fn mark_shared_destinations(
    specs: Vec<TableSpec>,
    configured: &[TableSpec],
    unknown: bool,
) -> Vec<TableSpec> {
    specs
        .into_iter()
        .map(|spec| TableSpec {
            shared_destination: shared(&spec, configured)
                || (unknown && !spec.constants.is_empty()),
            ..spec
        })
        .collect()
}

/// A warning naming the `specs` whose cursors read within their constant values only because the `unresolved` sources' tables are unknown, if any do, with those tables' display names.
pub(crate) fn unknown_sharing(
    specs: &[TableSpec],
    configured: &[TableSpec],
    unresolved: &[String],
) -> Option<UnreadSharing> {
    let unknown: Vec<&TableSpec> = specs
        .iter()
        .filter(|spec| spec.shared_destination && !shared(spec, configured))
        .collect();
    let names: Vec<String> = unknown
        .iter()
        .map(|spec| {
            format!(
                "{}.{}",
                spec.source_name,
                spec.source_table.qualified_name()
            )
        })
        .collect();
    (!names.is_empty()).then(|| UnreadSharing {
        warning: format!(
            "{} could not be read, so {} may share a destination table with it: their incremental cursors read only rows with their own constant values",
            unresolved.join(", "),
            names.join(", ")
        ),
        sources: unresolved.to_vec(),
        tables: unknown
            .iter()
            .map(|spec| display_name(spec.warehouse, &spec.destination))
            .collect(),
    })
}

/// Whether another of the `configured` tables loads into `spec`'s destination table.
fn shared(spec: &TableSpec, configured: &[TableSpec]) -> bool {
    configured
        .iter()
        .any(|other| shares_destination(spec, other))
}

/// Whether `other` is a different table loading into `spec`'s destination table.
fn shares_destination(spec: &TableSpec, other: &TableSpec) -> bool {
    other.target == spec.target
        && other.destination == spec.destination
        && (other.source_name != spec.source_name
            || other.source_table.qualified_name() != spec.source_table.qualified_name())
}

/// Why `table` cannot load into a destination table `others` also load.
fn shared_problems(table: &TablePlan, others: &[&TableSpec]) -> Vec<String> {
    let spec = &table.spec;
    let names: Vec<String> = others
        .iter()
        .map(|other| {
            format!(
                "{}.{}",
                other.source_name,
                other.source_table.qualified_name()
            )
        })
        .collect();
    let place = format!(
        "{} is also loaded by {}, and constant_columns tell their rows apart",
        spec.destination.table,
        names.join(", ")
    );
    let mut problems: Vec<String> = Vec::new();
    let removes = std::iter::once(spec)
        .chain(others.iter().copied())
        .find(|each| {
            matches!(
                each.strategy,
                WriteStrategy::Replace | WriteStrategy::DeleteInsert
            )
        });
    if let Some(removing) = removes {
        problems.push(format!(
            "{place}; {}.{} uses write_strategy = \"{}\", which would remove the other tables' rows: use merge on a unique_key that includes a constant column, or append",
            removing.source_name,
            removing.source_table.qualified_name(),
            removing.strategy
        ));
    }
    if let Some(deleting) = std::iter::once(spec)
        .chain(others.iter().copied())
        .find(|each| each.deletes.is_some())
    {
        problems.push(format!(
            "{place}; {}.{} sets deletes, which would mark the other tables' rows deleted, as its source holds none of their keys: remove deletes",
            deleting.source_name,
            deleting.source_table.qualified_name()
        ));
    }
    let reloads_in_place =
        table.mode == WriteMode::Replace && spec.strategy != WriteStrategy::Replace;
    if table.mode == WriteMode::Recreate
        || table.schema.action == TableAction::Recreate
        || reloads_in_place
    {
        problems.push(format!(
            "{place}; --reload would drop the other tables' rows"
        ));
    }
    if spec.logged {
        problems.push(format!(
            "{place}; state = \"logged\" keeps one position per destination table, which they would share"
        ));
    }
    let keyed = spec.unique_key.iter().any(|key| is_constant(spec, key));
    if spec.strategy == WriteStrategy::Merge && !keyed {
        problems.push(format!(
            "{place}; its unique_key ({}) has no constant column, so its merge could overwrite their rows: put a constant column in it",
            spec.unique_key.join(", ")
        ));
    }
    let merges = spec.strategy == WriteStrategy::Merge;
    let alike = others.iter().find(|other| !told_apart(spec, other, merges));
    if let Some(other) = alike.filter(|_| keyed || !merges) {
        problems.push(format!(
            "{place}; {}.{} has the same values for {}, so their rows and incremental cursors can't be told apart: give each table a different value",
            other.source_name,
            other.source_table.qualified_name(),
            match merges {
                true => "the constant columns in the unique_key",
                false => "every constant column",
            }
        ));
    }
    problems
}

/// Whether some constant column of `spec` (in its unique_key, when `in_key`) holds a different value in `other`.
fn told_apart(spec: &TableSpec, other: &TableSpec, in_key: bool) -> bool {
    spec.constants
        .iter()
        .filter(|(name, _, _)| !in_key || keyed_by(spec, name))
        .any(|(name, _, value)| differs(other, name, value))
}

/// Whether `name` is one of `spec`'s unique_key columns, ignoring case.
fn keyed_by(spec: &TableSpec, name: &str) -> bool {
    spec.unique_key
        .iter()
        .any(|key| key.eq_ignore_ascii_case(name))
}

/// Whether `other` has the constant column `name` with a value other than `value`.
fn differs(other: &TableSpec, name: &str, value: &str) -> bool {
    other
        .constants
        .iter()
        .any(|(theirs, _, their_value)| theirs.eq_ignore_ascii_case(name) && their_value != value)
}

/// Whether `name` is one of `spec`'s constant columns, ignoring case.
fn is_constant(spec: &TableSpec, name: &str) -> bool {
    spec.constants
        .iter()
        .any(|(constant, _, _)| constant.eq_ignore_ascii_case(name))
}

/// The folders files tables write to, whether or not they are selected, with the folder their files source (`files`) reads; warehouse tables and paths that do not resolve claim none.
pub(crate) fn folder_claims(
    specs: &[TableSpec],
    files: Option<&FilesSource>,
    destinations: &BTreeMap<String, Destination>,
) -> Vec<FolderClaim> {
    let mut claims: Vec<FolderClaim> = Vec::new();
    for spec in specs {
        let Some(target) = destinations.get(&spec.target).and_then(files_destination) else {
            continue;
        };
        let name = format!(
            "{}.{}",
            spec.source_name,
            spec.source_table.qualified_name()
        );
        if let Ok(path) = table_folder(spec, target) {
            claims.push(FolderClaim {
                id: name.clone(),
                name,
                folder: path.folder,
                template: spec.destination_path.clone().unwrap_or_default(),
                schema: spec.source_table.schema.clone(),
                source: files.map(|files| files.location.clone()),
            });
        }
    }
    claims
}

/// Refresh `lease` every `LEASE_REFRESH` until the returned guard is dropped, and the task doing it, which a release awaits so no refresh in flight extends the lease after it; a refresh that fails only warns, as the next commit checks the lease again before it deletes anything.
pub(crate) fn keep_in_background(
    folder: &OpenFolder,
    lease: &Lease,
) -> (tokio_util::sync::DropGuard, tokio::task::JoinHandle<()>) {
    let stop = CancellationToken::new();
    let (stopped, folder, lease) = (stop.clone(), folder.clone(), lease.clone());
    let renewal = tokio::spawn(async move {
        loop {
            tokio::select! {
                () = stopped.cancelled() => return,
                () = tokio::time::sleep(LEASE_REFRESH) => {}
            }
            match keep_lease(&folder, &lease, lease_now()).await {
                Ok(Ok(())) => {}
                Ok(Err(lost)) => {
                    tracing::warn!(folder = %folder.location, "{lost}");
                    return;
                }
                Err(error) => {
                    tracing::warn!(%error, folder = %folder.location, "cannot refresh the table's lease; retrying");
                }
            }
        }
    });
    (stop.drop_guard(), renewal)
}

/// The table's own folder, where its lease lives: the live folder, also while the load writes a staged one.
pub(crate) fn leased_folder(sink: &FilesSink) -> &OpenFolder {
    sink.swap.as_ref().map_or(&sink.folder, |swap| &swap.live)
}

/// Release `lease` after the load, best effort: one left behind expires on its own.
pub(crate) async fn give_back(folder: &OpenFolder, lease: &Lease) {
    if let Err(error) = release_lease(folder, lease).await {
        tracing::warn!(%error, folder = %folder.location, "cannot release the table's lease; it expires on its own");
    }
}

/// What a files read reads, as the files spell it (the batches it reads are renamed to the loaded names after): each of `read_columns` in its read type, and those whose types were inferred from sampled values, not pinned, not read as text under `infer_types = false` and not filled from the path (`partition_types`) or the file.
pub(crate) fn files_read_as(
    spec: &TableSpec,
    read_columns: &[ReadColumn],
    partition_types: &[(String, ColumnType)],
) -> (Vec<DesiredColumn>, Vec<String>) {
    let spelled = |name: &str| spec.source_table.spelling(name).to_owned();
    let columns: Vec<DesiredColumn> = read_columns
        .iter()
        .map(|column| DesiredColumn {
            name: spelled(&column.name),
            column_type: column.output.clone(),
            origin: ColumnOrigin::Source,
        })
        .collect();
    let filled: Vec<&str> = partition_types
        .iter()
        .map(|(name, _)| name.as_str())
        .chain([SOURCE_FILE_COLUMN, SOURCE_VERSION_COLUMN, SOURCE_ROW_COLUMN])
        .collect();
    let inferred: Vec<String> = read_columns
        .iter()
        .filter(|column| !spec.pinned.contains_key(&column.name))
        .filter(|column| spec.infer_types || column.output == ColumnType::Json)
        .map(|column| spelled(&column.name))
        .filter(|name| !filled.contains(&name.as_str()))
        .collect();
    (columns, inferred)
}

/// Whether unpinned column `name` of `column_type` reads as `text` under `infer_types = false`: a scalar SQLLoad's files or Sheets reader would type by inference (Parquet, a `transform`'s output and columns filled from the path or file keep their types).
pub(crate) fn read_as_text(spec: &TableSpec, name: &str, column_type: &ColumnType) -> bool {
    let reader_inferred = match (&spec.files, &spec.sheet) {
        (Some(files), _) => {
            files.encoding.format != SourceFormat::Parquet
                && files.transform.is_none()
                && !files
                    .partition_types
                    .iter()
                    .any(|(partition, _)| partition == spec.source_table.spelling(name))
        }
        (None, Some(_)) => true,
        (None, None) => false,
    };
    !spec.infer_types
        && reader_inferred
        && !matches!(column_type, ColumnType::Json | ColumnType::Array(_))
        && ![SOURCE_FILE_COLUMN, SOURCE_VERSION_COLUMN, SOURCE_ROW_COLUMN]
            .contains(&spec.source_table.spelling(name))
}

/// The columns of `columns` SQLLoad's reader keeps at nanoseconds for `spec`'s warehouse: those the files store at nanoseconds, unless pinned or `live` holds fewer digits.
pub(crate) fn nanosecond_columns(
    spec: &TableSpec,
    columns: &[FileColumn],
    live: Option<&[LiveColumn]>,
) -> Vec<String> {
    match sql_adapter(spec.warehouse).keeps_nanoseconds() {
        true => columns
            .iter()
            .filter(|column| {
                matches!(
                    column.stored_read,
                    StoredRead::Nanos | StoredRead::Epoch(NANOSECOND_SCALE)
                )
            })
            .filter(|column| {
                let loaded = spec.source_table.loaded_as(&column.name);
                !spec.pinned.contains_key(loaded) && fewer_digits(live, loaded).is_none()
            })
            .map(|column| column.name.clone())
            .collect(),
        false => Vec::new(),
    }
}

/// A warning for each column the files store at nanoseconds but the live table holds at fewer digits, so the load cuts them; a column whose type is pinned is the user's choice and is not warned about.
pub(crate) fn truncated_nanoseconds(spec: &TableSpec, live: Option<&[LiveColumn]>) -> Vec<String> {
    let Some(files) = &spec.files else {
        return Vec::new();
    };
    files
        .table
        .columns
        .iter()
        .filter(|column| {
            matches!(
                column.stored_read,
                StoredRead::Nanos | StoredRead::Epoch(NANOSECOND_SCALE)
            ) && !spec
                .pinned
                .contains_key(spec.source_table.loaded_as(&column.name))
        })
        .filter_map(|column| truncated_warning(live, spec.source_table.loaded_as(&column.name)))
        .collect()
}

/// The warning for column `name` when the live column holds fewer than nanosecond digits.
fn truncated_warning(live: Option<&[LiveColumn]>, name: &str) -> Option<String> {
    let digits = fewer_digits(live, name)?;
    Some(format!(
        "{name}: nanoseconds in the files, but the column holds {digits} digits after the second, so they are truncated.\nRebuild the column at (9) (--reload) to keep them."
    ))
}

/// The digits after the second the live column `name` holds, when fewer than nanoseconds, so SQLLoad's reader cuts its values.
fn fewer_digits(live: Option<&[LiveColumn]>, name: &str) -> Option<i64> {
    live.into_iter()
        .flatten()
        .find(|existing| existing.name.eq_ignore_ascii_case(name))
        .and_then(|existing| existing.fraction_digits)
        .filter(|digits| *digits < i64::from(NANOSECOND_SCALE))
}

/// The replaced files a commit deletes: those of the partitions it wrote, and, at the last commit, every other file the load replaces (everything for `replace`, the window's partitions for `delete_insert`); never one already deleted.
pub(crate) fn commit_deletes(
    replaced: &ReplacedFiles,
    partition: Option<&PartitionFolder>,
    (written, last): (&BTreeSet<String>, bool),
    deleted: &BTreeSet<String>,
) -> Vec<String> {
    let folders: Vec<String> = match partition {
        Some(partition) => written
            .iter()
            .map(|value| format!("{}/", partition.name(value)))
            .collect(),
        None => Vec::new(),
    };
    let mut keys: Vec<String> = written
        .iter()
        .flat_map(|value| replaced.by_partition.get(value).into_iter().flatten())
        .cloned()
        .collect();
    for key in &replaced.always {
        let written_folder = folders.iter().any(|folder| key.starts_with(folder));
        if last || written_folder {
            keys.push(key.clone());
        }
    }
    keys.retain(|key| !deleted.contains(key));
    keys.sort();
    keys.dedup();
    keys
}

/// Once the load still holds the table's lease in `table_folder` (extending it), commit the files: record what they replace, then replace it.
pub(crate) async fn replace_files(
    (folder, (table_folder, lease)): (&OpenFolder, (&OpenFolder, &Lease)),
    file_id: &str,
    (keys, run): (&[String], Option<&PendingRun>),
) -> Result<(), LoaderError> {
    keep_lease(table_folder, lease, lease_now())
        .await?
        .map_err(LoaderError::Invalid)?;
    Ok(commit_replaced(folder, file_id, (keys, run)).await?)
}

impl Publisher {
    /// The lines not yet reported: the table's own `created ...` (once [created at its first commit](Self::create_table)), then the `created ...`, `altered ...` and `loaded ...` lines of the child tables filled so far.
    pub(crate) fn take_changes(&mut self) -> Vec<String> {
        let mut changes = std::mem::take(&mut self.changes);
        if let Some(children) = self.children.as_mut() {
            changes.append(&mut children.changes);
        }
        changes
    }

    /// Create a [new table](Publisher::new_table) before its first commit writes to it (or at the end of a load that wrote none), with the columns planned by then and its `created ...` line kept for the load to report; nothing once it exists.
    pub(in crate::loader) async fn create_table(&mut self) -> Result<(), LoaderError> {
        if !self.new_table || self.table.schema.action != TableAction::Create {
            return Ok(());
        }
        if let Some(statements) = schema_statements(&self.table) {
            execute_ddl(&self.destination, statements).await?;
            self.changes.extend(change_lines(&self.table));
        }
        self.table.schema.action = TableAction::Unchanged;
        Ok(())
    }

    /// Add a batch to the commit's files, starting them (and marking the commit as writing) on its first batch.
    pub(crate) async fn stage_files(&mut self, batch: RecordBatch) -> Result<(), LoaderError> {
        let writer = match self.files.as_mut().and_then(|sink| sink.writer.take()) {
            Some(writer) => writer,
            None => self.open_files().await?,
        };
        let mut writer = writer;
        let written = write_rows(&mut writer, batch).await.map(|_| ());
        if let Some(sink) = self.files.as_mut() {
            sink.writer = Some(writer);
        }
        Ok(written?)
    }

    /// A writer for the next commit's files, whose pending marker says they are being written.
    async fn open_files(&mut self) -> Result<FilesWriter, LoaderError> {
        let sink = self.sink()?;
        let file_id = format!("{}.{:05}", self.load_id, self.commits + 1);
        let spec = &self.table.spec;
        let writer = open_writer(WriterRequest {
            folder: sink.folder.clone(),
            path: &sink.output.path,
            cursor_column: spec.cursor.as_ref().map(|cursor| cursor.column.as_str()),
            columns: &self.table.schema.write_columns,
            compat: self.table.spec.compat,
            load_id: &self.load_id,
            file_id: &file_id,
            loaded_at: &self.loaded_at,
            encoding: &sink.output.encoding,
        })
        .map_err(LoaderError::Invalid)?;
        mark_pending(&sink.folder, &file_id, PendingPhase::Writing, (&[], None)).await?;
        Ok(writer)
    }

    /// Commit the files written since the last commit: store the open ones, record the files they replace (and a logged table's record) in the marker, which commits them; then write the record, delete the replaced files and the marker. The last commit of a `replace` with no rows still stores one empty file, so the table keeps its columns.
    pub(crate) async fn commit_files(&mut self, last: bool) -> Result<(), LoaderError> {
        let writer = match (
            self.files.as_mut().and_then(|sink| sink.writer.take()),
            last && self.at_end,
        ) {
            (Some(writer), _) => Some(writer),
            (None, true) if self.committed_rows == 0 => Some(self.open_files().await?),
            (None, _) => None,
        };
        let Some(mut writer) = writer else {
            return self.delete_leftovers(last).await;
        };
        let keep_schema = self.at_end && self.committed_rows == 0;
        close_writer(&mut writer, keep_schema).await?;
        let sink = self.sink()?;
        let mut keys = commit_deletes(
            &sink.replaced,
            sink.output.path.partition.as_ref(),
            (&writer.partitions, last),
            &sink.deleted,
        );
        keys.retain(|key| !writer.written.contains(key));
        let run = match &self.run {
            Some(_) => {
                let mut record = self.record(self.waiting_rows)?;
                record.files = writer.written.clone();
                Some(PendingRun {
                    prefix: runs_location(&self.sink()?.folder.location).prefix,
                    name: record_object_name(&record),
                    json: serde_json::to_string(&record)
                        .map_err(|error| LoaderError::Invalid(error.to_string()))?,
                })
            }
            None => None,
        };
        let sink = self.sink()?;
        let (folder, lease) = (sink.folder.clone(), sink.lease.clone());
        let table_folder = leased_folder(sink).clone();
        if !sink.reading.is_empty() {
            write_loaded_files(&folder, &writer, &sink.reading).await?;
        }
        replace_files(
            (&folder, (&table_folder, &lease)),
            &writer.file_id,
            (&keys, run.as_ref()),
        )
        .await?;
        if let Some(swap) = self.sink()?.swap.as_ref().filter(|_| last) {
            swap_folder((&swap.live, &lease), &folder, (&swap.replaced, &swap.held))
                .await?
                .map_err(|why| LoaderError::Transient(format!("{}: {why}", swap.live.location)))?;
        }
        if let Some(sink) = self.files.as_mut() {
            sink.deleted.extend(keys);
            sink.deleted.extend(writer.written.iter().cloned());
            sink.reading.clear();
        }
        self.count_commit(self.waiting_rows);
        self.waiting_rows = 0;
        self.committed_state = self.state.clone();
        Ok(())
    }

    /// Count a commit of `rows`, and tell the load's caller of it (see [`report_committed`](Self::report_committed)).
    pub(crate) fn count_commit(&mut self, rows: u64) {
        self.committed_rows += rows;
        self.commits += 1;
        self.report_committed(false);
    }

    /// Tell the load's caller of the rows committed since it last heard. A table whose rows land only when it swaps in (`replace`, `recreate`, a `--reload` rebuild, a files folder swap) waits for `swapped`, at its finish; a child table's rows are not the load's.
    pub(crate) fn report_committed(&mut self, swapped: bool) {
        let swaps = self.at_end
            || self.rebuild.is_some()
            || self.files.as_ref().is_some_and(|sink| sink.swap.is_some());
        if self.child || (swaps && !swapped) {
            return;
        }
        add_committed(self.committed_rows - self.reported_rows);
        self.reported_rows = self.committed_rows;
    }

    /// Whether a files target's `delete_insert` would end this commit inside a partition it wrote (a `batch_size` finer than the partition): the commit then waits for the rest of the partition, so a failure leaves its old files in place and none of the new ones.
    pub(crate) fn partition_unfinished(&self, range: &CommitRange) -> Result<bool, LoaderError> {
        let (
            Some(sink),
            WriteMode::DeleteInsert {
                cursor_column: Some(cursor_column),
                ..
            },
            CommitRange::Window { to: Some(to), .. },
        ) = (&self.files, &self.table.mode, range)
        else {
            return Ok(false);
        };
        let cursor_type = self
            .table
            .schema
            .write_columns
            .iter()
            .find(|column| column.name.eq_ignore_ascii_case(cursor_column))
            .map(|column| &column.column_type);
        let (Some(partition), Some(writer), Some(cursor_type)) =
            (&sink.output.path.partition, &sink.writer, cursor_type)
        else {
            return Ok(false);
        };
        partitions_finished(&writer.partitions, partition.by, cursor_type, to)
            .map(|finished| !finished)
            .map_err(LoaderError::Invalid)
    }

    /// Note the source files about to be read, so a files target's commit records them as loaded.
    pub(crate) fn note_read(&mut self, files: &[DataFile]) {
        let (Some(sink), Some(source)) = (self.files.as_mut(), &self.table.spec.files) else {
            return;
        };
        let location = source.location.to_string();
        sink.reading.extend(files.iter().map(|data| LoadedFile {
            name: format!("{location}{}", data.file.relative_key),
            version: data.file.version(),
        }));
    }

    /// The columns grew while a files commit is being written: store its open files, and write later rows to new files holding the new columns too.
    pub(crate) async fn widen_files(&mut self) -> Result<(), LoaderError> {
        let Some(sink) = self.files.as_mut() else {
            return Ok(());
        };
        let Some(mut writer) = sink.writer.take() else {
            return Ok(());
        };
        if writer.encoding.single_file && !(writer.open.is_empty() && writer.written.is_empty()) {
            sink.writer = Some(writer);
            return Err(LoaderError::Invalid(format!(
                "{}: new columns appeared partway through the load, and single_file writes each file once, with one header; drop single_file, or have the source return every column from its first rows",
                self.table.spec.destination.table
            )));
        }
        let cursor_column = self
            .table
            .spec
            .cursor
            .as_ref()
            .map(|cursor| cursor.column.as_str());
        let opened = open_writer(WriterRequest {
            folder: sink.folder.clone(),
            path: &sink.output.path,
            cursor_column,
            columns: &self.table.schema.write_columns,
            compat: self.table.spec.compat,
            load_id: &self.load_id,
            file_id: &writer.file_id,
            loaded_at: &self.loaded_at,
            encoding: &sink.output.encoding,
        });
        let closed = close_writer(&mut writer, false).await.map(|_| ());
        let opened = opened.map(|opened| {
            writer.schema = opened.schema;
            writer.metadata = opened.metadata;
        });
        sink.writer = Some(writer);
        closed?;
        opened.map_err(LoaderError::Invalid)
    }

    /// Whether the last commit still has replaced files to delete that no partition written took with it.
    pub(crate) fn leftover_deletes(&self) -> bool {
        self.files.as_ref().is_some_and(|sink| {
            !commit_deletes(
                &sink.replaced,
                None,
                (&BTreeSet::new(), true),
                &sink.deleted,
            )
            .is_empty()
        })
    }

    /// At the last commit, delete the replaced files no commit deleted, under a marker of their own.
    async fn delete_leftovers(&mut self, last: bool) -> Result<(), LoaderError> {
        let sink = self.sink()?;
        let keys = commit_deletes(
            &sink.replaced,
            None,
            (&BTreeSet::new(), last),
            &sink.deleted,
        );
        if keys.is_empty() {
            return Ok(());
        }
        let file_id = format!("{}.{:05}", self.load_id, self.commits + 1);
        let (folder, lease) = (sink.folder.clone(), sink.lease.clone());
        let table_folder = leased_folder(sink).clone();
        replace_files((&folder, (&table_folder, &lease)), &file_id, (&keys, None)).await?;
        if let Some(sink) = self.files.as_mut() {
            sink.deleted.extend(keys);
        }
        Ok(())
    }

    /// After a failure: delete the files of the commit being written, best effort, keeping its `writing` marker so the next plan or load deletes any file a failed put still stored; a table staged beside its folder is deleted whole by the next load. Outside such a folder, `single_file` names are the table's own, so files already put stay: deleting them would delete the table's data.
    pub(crate) async fn abandon_files(&mut self) {
        let Some(sink) = self.files.as_mut() else {
            return;
        };
        if sink.swap.is_none() && sink.output.encoding.single_file {
            return;
        }
        let Some(writer) = sink.writer.take() else {
            return;
        };
        if let Err(error) = delete_files(&sink.folder, &writer.written).await {
            tracing::warn!(error = %error, folder = %sink.folder.location, "cannot delete the files of a failed load; the next plan or load deletes them");
        }
    }

    fn sink(&self) -> Result<&FilesSink, LoaderError> {
        self.files.as_ref().ok_or_else(|| {
            LoaderError::Invalid(format!(
                "{}: a files target table has no files planned",
                self.table.spec.destination.table
            ))
        })
    }
}

/// Why a files table's CSV files go through SQLLoad: `csv.encoding_check` reads the bytes of files read as `latin-1`, `cp1252` or `iso-8859-15`, which no destination's own read checks.
pub(crate) fn checked_encoding(spec: &TableSpec) -> Option<String> {
    let files = spec.files.as_ref()?;
    let csv = &files.encoding.csv;
    let checked = files.encoding.format == SourceFormat::Csv
        && csv.encoding_check
        && text_charset(&csv.encoding).is_ok_and(|charset| charset.checked().is_some());
    checked.then(|| {
        format!(
            "csv.encoding_check reads the bytes of each {} file, which no destination's own read checks; csv.encoding_check = false lets it read them",
            csv.encoding
        )
    })
}

impl Publisher {
    /// Read the table's cursor `windows` up to `limit` at once, each over its own Postgres connection in one shared snapshot and held in a local spool, and stage and commit each in window order as soon as it and every window before it are read; a failed window ends the load with only the windows before it committed, as a sequential read would leave it.
    pub(crate) async fn feed_windows(
        &mut self,
        reader: &SourceReader,
        (windows, limit, batch_bytes): (&WindowPlan, usize, Option<usize>),
    ) -> Result<(), LoaderError> {
        let SourceReader::Postgres(client, helpers) = reader else {
            return Err(LoaderError::Invalid(
                "batch_concurrency reads windows at once only from Postgres".to_owned(),
            ));
        };
        let connections: Vec<&Client> =
            std::iter::once(client).chain(helpers).take(limit).collect();
        share_snapshot(&connections).await?;
        let table = self.table.clone();
        let parent = table
            .spec
            .staging_dir
            .clone()
            .unwrap_or_else(std::env::temp_dir);
        let read = |index| {
            let window = (windows, index, connections.len());
            read_window(reader, &table, window, (&parent, batch_bytes))
        };
        let commit = async |held: HeldWindow| self.commit_window(held).await;
        read_in_order((windows.count, connections.len()), read, commit).await?;
        if let Err(error) = end_snapshot(&connections).await {
            tracing::warn!(%error, "ending the read-only snapshot of windows already committed failed");
        }
        Ok(())
    }

    /// Stage a window's held rows and commit them.
    async fn commit_window(&mut self, held: HeldWindow) -> Result<(), LoaderError> {
        let started = Instant::now();
        let HeldWindow {
            index,
            window,
            mut spool,
            read_for,
        } = held;
        for held in spool.take() {
            for file in &held.files {
                for batch in held_rows(file).map_err(LoaderError::Invalid)? {
                    let batch = batch.map_err(|error| {
                        LoaderError::Invalid(format!("cannot read held rows: {error}"))
                    })?;
                    self.stage_masked(batch).await?;
                }
            }
        }
        let range = CommitRange::Window {
            from: window.from,
            to: window.to,
        };
        self.cut(range).await?;
        tracing::debug!(
            table = %self.table.spec.destination.table,
            window = index,
            read_ms = read_for.as_millis(),
            commit_ms = started.elapsed().as_millis(),
            "window committed"
        );
        Ok(())
    }
}

/// One cursor window read ahead of its commit: its rows held in a spool, and how long reading them took.
struct HeldWindow {
    index: u64,
    window: CursorWindow,
    spool: Spool,
    read_for: Duration,
}

/// Read window `index` of `windows` over connection `index` modulo `connections` (the client, then its helpers), holding its rows, masked, in a spool made in `parent`.
async fn read_window(
    reader: &SourceReader,
    table: &TablePlan,
    (windows, index, connections): (&WindowPlan, u64, usize),
    (parent, batch_bytes): (&Path, Option<usize>),
) -> Result<HeldWindow, LoaderError> {
    let started = Instant::now();
    let window = window_at(windows, index).map_err(LoaderError::Invalid)?;
    let (filter, parameters) = window_filter(table, &window, index == 0);
    let connection = usize::try_from(index % connections.max(1) as u64).unwrap_or(0);
    let part = ReadPart {
        filter,
        parameters,
        batch_bytes,
        connection,
        ..ReadPart::default()
    };
    let mut spool = Spool::new(parent).map_err(LoaderError::Invalid)?;
    read_source(reader, table, part, async |batch| {
        let masked = mask_batch(batch, &table.spec.masked).map_err(LoaderError::Invalid)?;
        spool.hold(0, &masked).map_err(LoaderError::Invalid)
    })
    .await?;
    Ok(HeldWindow {
        index,
        window,
        spool,
        read_for: started.elapsed(),
    })
}

/// Stop the process at `point` when a crash test asks for it there (`SQLLOAD_TEST_CRASH_AT`); compiled into test builds only.
pub(in crate::loader) fn crash_point(point: &str) {
    #[cfg(feature = "container-tests")]
    if std::env::var("SQLLOAD_TEST_CRASH_AT").is_ok_and(|wanted| wanted == point) {
        std::process::abort();
    }
    #[cfg(not(feature = "container-tests"))]
    let _ = point;
}

/// The write mode of one commit: the planned one, with a `delete_insert` narrowed to the commit's window or partitions (its `replace_key` kept).
pub(in crate::loader) fn commit_mode(planned: &WriteMode, range: Option<CommitRange>) -> WriteMode {
    let narrowed = match range {
        Some(CommitRange::Window { from, to }) => (from, to, Vec::new()),
        Some(CommitRange::Values(values)) if !values.is_empty() => (None, None, values),
        _ => return planned.clone(),
    };
    let mut mode = planned.clone();
    if let WriteMode::DeleteInsert {
        from, to, values, ..
    } = &mut mode
    {
        (*from, *to, *values) = narrowed;
    }
    mode
}

/// The write mode of a piece: a `delete_insert` replaces only the rows of the `replace_key` values, or cursor values, its rows hold; its commit's range goes when the commit ends.
pub(in crate::loader) fn piece_mode(planned: &WriteMode) -> WriteMode {
    match planned {
        WriteMode::DeleteInsert {
            cursor_column,
            replace_key,
            not_null_keys,
            ..
        } => WriteMode::DeleteInsert {
            cursor_column: None,
            from: None,
            to: None,
            values: Vec::new(),
            null_cursors: false,
            replace_key: match replace_key.is_empty() {
                true => cursor_column.iter().cloned().collect(),
                false => replace_key.clone(),
            },
            not_null_keys: match replace_key.is_empty() {
                true => Vec::new(),
                false => not_null_keys.clone(),
            },
        },
        planned => planned.clone(),
    }
}

/// Whether the table's commits delete a cursor range (`delete_insert` with a cursor), so its last range commits even without rows: rows deleted upstream go too.
pub(in crate::loader) fn deletes_range(mode: &WriteMode) -> bool {
    matches!(
        mode,
        WriteMode::DeleteInsert {
            cursor_column: Some(_),
            ..
        }
    )
}

/// Each row's value of `columns` in `batch`, as one text.
fn row_keys(batch: &RecordBatch, columns: &[String]) -> Result<Vec<String>, LoaderError> {
    let options = FormatOptions::default().with_null("\u{0}");
    let mut formatters: Vec<ArrayFormatter<'_>> = Vec::new();
    for name in columns {
        let column = batch.column_by_name(name).ok_or_else(|| {
            LoaderError::Invalid(format!("the rows have no column {name} to cut pieces by"))
        })?;
        let formatter = ArrayFormatter::try_new(column.as_ref(), &options)
            .map_err(|error| LoaderError::Invalid(error.to_string()))?;
        formatters.push(formatter);
    }
    Ok((0..batch.num_rows())
        .map(|row| row_key(&formatters, row))
        .collect())
}

/// Row `row`'s value of the columns `formatters` show, as one text.
fn row_key(formatters: &[ArrayFormatter<'_>], row: usize) -> String {
    let values: Vec<String> = formatters
        .iter()
        .map(|formatter| formatter.value(row).to_string())
        .collect();
    values.join("\u{1f}")
}

impl Publisher {
    /// Write `batch` where the table's batches go. Under a DuckDB memory share, a batch with large values (see [`large_values`]) is written a piece at a time, each piece committed once the next row would take the commit past the share's commit bytes (a quarter of that while the watchdog holds the load), cut only where the table's commit may be cut (see [`Cuts`]); rows that must commit together past DuckDB's `memory_limit`, or a commit that can't be cut past it, stop the table, naming the fix.
    pub(in crate::loader) async fn write_rows(
        &mut self,
        batch: RecordBatch,
    ) -> Result<(), LoaderError> {
        let share = self.writer.memory_share();
        if self.pieces.overflow {
            return self.count_overflow(&batch);
        }
        let guarded = share.is_some() || self.writer.own_memory_limit().is_some();
        let large = large_values(&batch).filter(|_| guarded);
        let (Some(share), Some(large)) = (share, large.as_ref()) else {
            if let Some(large) = &large {
                self.pieces.rows += batch.num_rows() as u64;
                self.pieces.large += large.iter().sum::<u64>();
            }
            return self.write_part(batch).await;
        };
        self.pieces.rows += batch.num_rows() as u64;
        self.pieces.large += large.iter().sum::<u64>();
        self.pieces.copies = match self.staging.is_some() && !self.builds {
            true => STAGED_COPIES,
            false => 1,
        };
        let copies = self.pieces.copies;
        let cuts = self.cuts();
        let keys = match &cuts {
            Cuts::Between(columns) => Some(row_keys(&batch, columns)?),
            _ => None,
        };
        let mut start = 0;
        let mut boundary: Option<usize> = None;
        let mut carried = self.pieces.held;
        let mut written = 0;
        for (row, bytes) in large.iter().enumerate() {
            let changed = match (&cuts, &keys) {
                (Cuts::Anywhere, _) => true,
                (Cuts::Between(_), Some(keys)) => self.pieces.last_key.as_ref() != Some(&keys[row]),
                _ => false,
            };
            if let Some(keys) = &keys {
                self.pieces.last_key = Some(keys[row].clone());
            }
            if changed {
                self.pieces.run = 0;
                if row > start || carried > 0 {
                    boundary = Some(row);
                }
            }
            self.pieces.run += bytes;
            if self.pieces.run * copies > share.commit_bytes {
                self.pieces.overflow = true;
                return match cuts {
                    Cuts::Anywhere => Err(self.too_large()),
                    _ => self.count_overflow(&batch.slice(row + 1, batch.num_rows() - row - 1)),
                };
            }
            written += bytes * copies;
            let held = carried + written;
            if held <= self.commit_bytes(share) {
                continue;
            }
            let Some(at) = boundary.take() else {
                continue;
            };
            if at > start {
                self.write_part(batch.slice(start, at - start)).await?;
            }
            let rest = (batch.num_rows() - at) as u64;
            self.batch_rows -= rest;
            self.commit_piece().await?;
            self.batch_rows = rest;
            carried = 0;
            written = large[at..=row].iter().sum::<u64>() * copies;
            start = at;
        }
        self.pieces.held = carried + written;
        self.report_held();
        match start {
            0 => self.write_part(batch).await,
            start if start < batch.num_rows() => {
                let rest = batch.num_rows() - start;
                self.write_part(batch.slice(start, rest)).await
            }
            _ => Ok(()),
        }
    }

    /// The most one piece holds: the share's commit bytes, or a quarter of them while the watchdog holds the load near its budget.
    fn commit_bytes(&self, share: DuckDbShare) -> u64 {
        let holding =
            table_memory().is_some_and(|watched| watched.guard.holding.load(Ordering::Relaxed));
        match holding {
            true => share.commit_bytes / HOLDING_DIVISOR,
            false => share.commit_bytes,
        }
    }

    /// Tell the watchdog what the table holds: its open piece's large values.
    fn report_held(&self) {
        if let Some(watched) = table_memory() {
            watched
                .table
                .held
                .store(self.pieces.held, Ordering::Relaxed);
        }
    }

    /// Where the table's commits may be cut: anywhere into a table this load builds or creates, or straight into the table; a `delete_insert` into a table with rows only between its values, so no value is half replaced; never a merge that refuses repeated keys, or a table with checks it doesn't build, whose checks cover the whole commit.
    fn cuts(&self) -> Cuts {
        if self.children.is_some() {
            return Cuts::Never("a table with unnest's child tables commits whole");
        }
        if let WriteMode::Merge { dedupe: None, .. } = &self.table.mode {
            return Cuts::Never(
                "a merge that refuses repeated keys commits whole, so it checks every key of the commit before writing any",
            );
        }
        if self.table.spec.session_source() && !self.builds {
            return Cuts::Never(
                "a session read commits whole, so its rows are checked against its client's count before any publish",
            );
        }
        if self.table.spec.checks.is_some() && !self.builds {
            return Cuts::Never(
                "a table with checks commits whole, so they cover every row of the commit before it publishes any",
            );
        }
        if matches!(
            self.table.mode,
            WriteMode::Append | WriteMode::DeleteInsert { .. }
        ) && adopts(&self.table.spec, self.table.live.as_deref())
        {
            return Cuts::Never(
                "an append or delete_insert into a table SQLLoad didn't create commits whole, as the table has no _sqlload_load_id to tell this load's rows by",
            );
        }
        match &self.table.mode {
            _ if self.builds || self.direct || !self.table.exists => Cuts::Anywhere,
            WriteMode::Append | WriteMode::Merge { .. } => Cuts::Anywhere,
            WriteMode::DeleteInsert { replace_key, .. } if !replace_key.is_empty() => {
                Cuts::Between(replace_key.clone())
            }
            WriteMode::DeleteInsert {
                cursor_column: Some(cursor),
                ..
            } => Cuts::Between(vec![cursor.clone()]),
            WriteMode::Changes(_) => Cuts::Never("captured changes commit whole"),
            WriteMode::MarkMissing(_) => Cuts::Never("a key scan commits whole"),
            _ => Cuts::Never("this write commits whole"),
        }
    }

    /// Why the table stops: rows that must commit together hold more large values than DuckDB's `memory_limit`.
    fn too_large(&self) -> LoaderError {
        let Some(share) = self.writer.memory_share() else {
            return LoaderError::Invalid(
                "a commit outgrew a memory share it has none of".to_owned(),
            );
        };
        let run = memory_text(self.pieces.run);
        let large = memory_text(LARGE_VALUE_BYTES as u64);
        let what = match self.cuts() {
            Cuts::Between(columns) => format!(
                "the rows of one {} value hold {run} of values over {large}, which a delete_insert replaces in one commit",
                columns.join(", ")
            ),
            Cuts::Never(why) => format!("one commit holds {run} of values over {large}, and {why}"),
            Cuts::Anywhere => format!("one row holds {run} of values over {large}"),
        };
        let staged = match self.pieces.copies {
            1 => String::new(),
            _ => " (through a staging table, they count three times)".to_owned(),
        };
        let needed =
            (self.pieces.run * self.pieces.copies).saturating_mul(100) / DUCKDB_COMMIT_PERCENT;
        LoaderError::Invalid(format!(
            "{}: {what}, past the {} of them DuckDB's {} memory_limit commits at once{staged}; {}",
            self.table.spec.destination.table,
            memory_text(share.commit_bytes),
            memory_text(share.memory_limit),
            needed_budget(needed)
        ))
    }

    /// After rows that must commit together outgrew DuckDB's share (see [`Pieces::overflow`]): count the rest of them in `batch`, writing nothing, so the stop names their whole size; the table stops at the first row of another value.
    fn count_overflow(&mut self, batch: &RecordBatch) -> Result<(), LoaderError> {
        let keys = match self.cuts() {
            Cuts::Between(columns) => Some(row_keys(batch, &columns)?),
            _ => None,
        };
        let large = large_values(batch).unwrap_or_else(|| vec![0; batch.num_rows()]);
        for (row, bytes) in large.iter().enumerate() {
            let other = keys
                .as_ref()
                .is_some_and(|keys| self.pieces.last_key.as_ref() != Some(&keys[row]));
            if other {
                return Err(self.too_large());
            }
            self.pieces.run += bytes;
        }
        Ok(())
    }

    /// The table's stop: rows that must commit together outgrew DuckDB's share, its load was cancelled, or the watchdog stopped it (an interrupt only reaches a statement running, so the table checks before each write and commit too).
    pub(in crate::loader) fn stopped(&self) -> Result<(), LoaderError> {
        if self.pieces.overflow {
            return Err(self.too_large());
        }
        if load_cancelled() {
            return Err(LoaderError::Invalid(LOAD_CANCELLED.to_owned()));
        }
        let Some(watched) = table_memory() else {
            return Ok(());
        };
        let tripped = watched
            .table
            .tripped
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        tripped.map_or(Ok(()), |why| Err(LoaderError::Invalid(why)))
    }

    /// Write `batch` where the table's batches go.
    async fn write_part(&mut self, batch: RecordBatch) -> Result<(), LoaderError> {
        self.stopped()?;
        if let Some(spool) = self.spool.as_mut() {
            return spool.hold(self.batch, &batch).map_err(LoaderError::Invalid);
        }
        self.write_merged(self.batch, batch).await
    }

    /// Hold `batch`, rows of batch `number`, with the rows before it, writing those first when the batch number or columns change or `batch` would take them past [`DUCKDB_ROW_GROUP_ROWS`] rows or [`COALESCED_BYTES`] (or less: the batch's bytes, or under a memory budget the part of the table's share a source batch takes); and write them all once they reach either.
    async fn write_merged(&mut self, number: u64, batch: RecordBatch) -> Result<(), LoaderError> {
        let (rows, bytes) = (batch.num_rows() as u64, batch.get_array_memory_size());
        let part = table_memory().map(|watched| {
            usize::try_from(watched.guard.budget.table_share / TABLE_SHARE_PARTS)
                .unwrap_or(usize::MAX)
        });
        let most = (COALESCED_BYTES.min(self.batch_bytes)).min(part.unwrap_or(usize::MAX));
        let joins = (self.pending.batches.first())
            .is_none_or(|first| first.schema() == batch.schema())
            && self.pending.batch == number
            && self.pending.rows + rows <= DUCKDB_ROW_GROUP_ROWS
            && self.pending.bytes + bytes <= most;
        if !joins {
            self.write_pending().await?;
        }
        self.pending.batch = number;
        self.pending.rows += rows;
        self.pending.bytes += bytes;
        self.pending.batches.push(batch);
        if self.pending.rows >= DUCKDB_ROW_GROUP_ROWS || self.pending.bytes >= most {
            self.write_pending().await?;
        }
        Ok(())
    }

    /// Write the rows held back (see [`Self::write_merged`]) as one batch, before anything reads, commits or alters what they go into.
    pub(in crate::loader) async fn write_pending(&mut self) -> Result<(), LoaderError> {
        let pending = std::mem::take(&mut self.pending);
        let Some(first) = pending.batches.first() else {
            return Ok(());
        };
        let batch = concat_batches(&first.schema(), &pending.batches)
            .map_err(|error| LoaderError::Invalid(error.to_string()))?;
        let columns = staged_columns(&self.table);
        let target = write_target(
            &self.table,
            self.staging.as_ref(),
            &columns,
            ((&self.load_id, pending.batch), (self.direct, self.builds)),
        );
        self.writer.write_batch(&target, batch).await
    }

    /// Commit the rows written so far as a piece: a build table's or a direct append's transaction commits; staged rows commit into the table as a commit does, recording no run and keeping the load's position. An append's first piece marks the load unfinished, in the same transaction. Then DuckDB checkpoints once enough waits for it.
    async fn commit_piece(&mut self) -> Result<(), LoaderError> {
        self.stopped()?;
        let marker = self.marker();
        match self.direct || self.builds {
            true => {
                if let Some(marker) = &marker {
                    self.in_last_transaction(marker.mark.clone()).await?;
                }
                self.flush_batch().await?;
                Box::pin(self.send_held()).await?;
            }
            false => {
                self.flush_batch().await?;
                self.pieces.piece = true;
                let committed = Box::pin(self.commit(false)).await;
                self.pieces.piece = false;
                committed?;
            }
        }
        self.pieces.unfinished |= marker.is_some();
        self.pieces.held = 0;
        self.pieces.committed += 1;
        self.report_held();
        self.writer.checkpoint(false).await?;
        crash_point("after-first-piece");
        Ok(())
    }

    /// The recovery marker the next piece writes: an append's first piece, whose rows a rerun would not replace. A child table's rows go with their parent's commits, under the parent's load id, so it marks nothing.
    fn marker(&self) -> Option<UnfinishedMarker> {
        (!self.pieces.unfinished && self.marks()).then(|| self.unfinished())
    }

    /// The table's appends may mark themselves unfinished: an append under a DuckDB memory share, whose commits are cut into pieces.
    fn marks(&self) -> bool {
        self.writer.memory_share().is_some()
            && self.table.mode == WriteMode::Append
            && !self.builds
            && !self.child
    }

    /// Before the first batch of a table whose appends may mark themselves unfinished: create the marker table, in a transaction of its own rather than a piece's.
    pub(in crate::loader) async fn create_marker_table(&self) -> Result<(), LoaderError> {
        if !self.marks() {
            return Ok(());
        }
        let mut tries = 1;
        loop {
            match execute_ddl(&self.destination, vec![self.unfinished().create]).await {
                Err(error)
                    if tries < CATALOG_CONFLICT_TRIES
                        && error.to_string().contains(CATALOG_CONFLICT) =>
                {
                    tries += 1;
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
                created => return created,
            }
        }
    }

    /// This load's recovery marker statements.
    fn unfinished(&self) -> UnfinishedMarker {
        let spec = &self.table.spec;
        let column = metadata_name(spec.compat, MetadataRole::LoadId);
        unfinished_marker(
            &spec.destination,
            (column, &self.load_id, &self.loaded_at),
            spec.warehouse,
        )
    }

    /// The statement a staged commit adds to its transaction for the marker: marking the load at its first piece, removing the mark at its last commit; `None` otherwise.
    pub(in crate::loader) fn marker_statement(&self, last: bool) -> Option<String> {
        match (self.pieces.piece, self.pieces.unfinished && last) {
            (true, _) => self.marker().map(|marker| marker.mark),
            (false, true) => Some(self.unfinished().unmark),
            (false, false) => None,
        }
    }

    /// Before the end of a direct append or a build: remove the marker inside the last transaction, so the table's last rows and the mark's removal commit together.
    pub(in crate::loader) async fn finish_pieces(&mut self) -> Result<(), LoaderError> {
        if self.pieces.unfinished && (self.direct || self.builds) {
            self.in_last_transaction(self.unfinished().unmark).await?;
            self.pieces.unfinished = false;
        }
        Ok(())
    }

    /// Run a marker statement in the transaction the batch's rows commit in: with rows, once the flush that loads them has them in (under `send = "at_commit"` they open it only as they are sent, and a MotherDuck `external_stage` only as MotherDuck reads them), just before it commits; without, now.
    async fn in_last_transaction(&mut self, statement: String) -> Result<(), LoaderError> {
        self.write_pending().await?;
        match self.batch_rows > 0 {
            true => self.pieces.statement = Some(statement),
            false => execute(&self.destination, vec![statement]).await?,
        }
        Ok(())
    }

    /// After a failed load that marked itself unfinished: remove the rows its pieces committed, its run records and its mark, as the next load would.
    pub(in crate::loader) async fn abandon_pieces(&mut self) {
        if !self.pieces.unfinished {
            return;
        }
        self.pending = Pending::default();
        self.writer.rollback_batch().await;
        let spec = &self.table.spec;
        let statements = unfinished_recovery(
            &spec.destination,
            (
                metadata_name(spec.compat, MetadataRole::LoadId),
                &self.load_id,
            ),
            (true, self.run.is_some(), spec.warehouse),
        );
        if let Err(error) = execute(&self.destination, statements).await {
            tracing::warn!(%error, table = %spec.destination.table, "cannot remove the rows of the failed load; the next load removes them");
        }
        self.pieces.unfinished = false;
    }

    /// Before a commit's transaction ends: under a DuckDB memory share, once the load wrote large values, check the table's open row group (past its last full one), which the next checkpoint rewrites whole, still fits DuckDB's `memory_limit` (see [`DUCKDB_ROW_GROUP_PERCENT`]). It holds the strings committed to it before this load (from the storage statistics, read at the load's first check, which see no open transaction's rows) and the large values the load wrote since it opened, at most its rows added at this load's width; at least this load's rows at that width, which a merge's updates rewrite in place. Each row group the load fills starts the count afresh. Past it the commit rolls back and the table stops, naming the `memory_limit` it needs. Returns what the check saw, for [`Pieces::group`].
    pub(in crate::loader) async fn check_row_group(
        &self,
        into: &TableName,
    ) -> Result<Option<RowGroupSeen>, LoaderError> {
        let (row_group_bytes, memory_limit, own) =
            match (self.writer.memory_share(), self.writer.own_memory_limit()) {
                (Some(share), _) => (share.row_group_bytes, share.memory_limit, false),
                (None, Some(limit)) => (
                    limit.saturating_mul(DUCKDB_ROW_GROUP_PERCENT) / 100,
                    limit,
                    true,
                ),
                (None, None) => return Ok(None),
            };
        if self.pieces.large == 0 || self.pieces.rows == 0 || row_group_bytes == u64::MAX {
            return Ok(None);
        }
        let adapter = crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter(
            self.table.spec.warehouse,
        );
        let qualified = adapter.render_qualified_name(into);
        let number = |text: Option<String>| -> Result<u64, LoaderError> {
            (text.map(|text| text.parse::<u64>()).transpose())
                .map_err(|error| LoaderError::Invalid(format!("the table's row groups: {error}")))
                .map(Option::unwrap_or_default)
        };
        let mut seen = match self.pieces.group {
            Some(seen) => seen,
            None => {
                let name = escape_literal(&BoundParameter::Text(qualified.clone()));
                let query = format!(
                    "SELECT coalesce(sum(rows), 0) || ',' || coalesce(sum(rows) FILTER (WHERE rows >= {DUCKDB_ROW_GROUP_ROWS}), 0) || ',' || coalesce(sum(bytes) FILTER (WHERE rows < {DUCKDB_ROW_GROUP_ROWS}), 0) FROM (SELECT row_group_id, sum(count) FILTER (WHERE column_id = 0 AND segment_type <> 'VALIDITY') AS rows, sum(TRY_CAST(stats.total_string_length AS UBIGINT)) AS bytes FROM pragma_storage_info({name}) GROUP BY row_group_id)"
                );
                let text = single_text(&self.destination, query)
                    .await?
                    .unwrap_or_default();
                let mut values = text.split(',').map(|value| number(Some(value.to_owned())));
                let mut next = || values.next().unwrap_or(Ok(0));
                RowGroupSeen {
                    before: next()?,
                    full: next()?,
                    earlier: next()?,
                    ..RowGroupSeen::default()
                }
            }
        };
        let count = format!("SELECT CAST(count(*) AS VARCHAR) FROM {qualified}");
        let rows = number(single_text(&self.destination, count).await?)?;
        let width = self.pieces.large / self.pieces.rows;
        let open = rows.saturating_sub(seen.full);
        let filled = open / DUCKDB_ROW_GROUP_ROWS;
        if filled > seen.filled {
            (seen.filled, seen.earlier, seen.large_at) = (filled, 0, seen.last_large);
        }
        seen.last_large = self.pieces.large;
        let open = open % DUCKDB_ROW_GROUP_ROWS;
        let added = match seen.filled {
            0 => rows.saturating_sub(seen.before).min(open),
            _ => open,
        };
        let large = (self.pieces.large - seen.large_at).min(added.saturating_mul(width));
        let group = seen
            .earlier
            .saturating_add(large)
            .max(open.min(self.pieces.rows).saturating_mul(width));
        if group <= row_group_bytes {
            return Ok(Some(seen));
        }
        let needed = group.saturating_mul(100) / DUCKDB_ROW_GROUP_PERCENT;
        let whole = (DUCKDB_ROW_GROUP_ROWS * width).saturating_mul(100) / DUCKDB_ROW_GROUP_PERCENT;
        let fix = |bytes: u64| match own {
            false => needed_budget(bytes),
            true => format!(
                "DuckDB's own memory_limit (the run has no memory budget) would have to be at least {}",
                memory_text(bytes)
            ),
        };
        Err(LoaderError::Invalid(format!(
            "{}: its last row group would hold {} of strings, {} of them values over {} from this load (rows of about {} each), more than DuckDB rewrites at a checkpoint within its {} memory_limit; {} (a row group fills at {} rows, and rows this wide need a memory_limit of {} by then)",
            self.table.spec.destination.table,
            memory_text(group),
            memory_text(group.saturating_sub(seen.earlier)),
            memory_text(LARGE_VALUE_BYTES as u64),
            memory_text(width),
            memory_text(memory_limit),
            fix(needed),
            thousands(DUCKDB_ROW_GROUP_ROWS),
            match own {
                false => needed_budget(whole).replace("raise memory_limit to ", ""),
                true => format!("at least {}", memory_text(whole)),
            }
        )))
    }

    /// Run a staged commit's `statements`, with the recovery marker's statement in its transaction (see [`Self::marker_statement`]), checking the table's last row group (see [`Self::check_row_group`]) before the transaction ends.
    pub(in crate::loader) async fn execute_checked(
        &mut self,
        statements: Vec<String>,
        (into, last): (&TableName, bool),
    ) -> Result<(), LoaderError> {
        let adapter = crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter(
            self.table.spec.warehouse,
        );
        let mut statements = match self.marker_statement(last) {
            Some(marker) => adapter.render_logged(statements, marker),
            None => statements,
        };
        let checks = (self.writer.memory_share().is_some()
            || self.writer.own_memory_limit().is_some())
            && self.pieces.large > 0
            && statements
                .last()
                .is_some_and(|last| last == COMMIT_STATEMENT);
        if !checks {
            return execute(&self.destination, statements).await;
        }
        let commit = statements.pop();
        execute(&self.destination, statements).await?;
        match self.check_row_group(into).await {
            Ok(group) => self.pieces.group = group.or(self.pieces.group),
            Err(error) => {
                let _ = execute(&self.destination, vec![ROLLBACK_STATEMENT.to_owned()]).await;
                return Err(error);
            }
        }
        execute(&self.destination, commit.into_iter().collect()).await
    }

    /// Send what `send = "at_commit"` held, in one burst: each held batch written and loaded where it would have gone as it was read, its files removed as they go.
    pub(crate) async fn send_held(&mut self) -> Result<(), LoaderError> {
        let held = match self.spool.as_mut() {
            Some(spool) => spool.take(),
            None => return Ok(()),
        };
        for held in held {
            Box::pin(self.send_files((held.batch, &held.files), true)).await?;
        }
        Ok(())
    }

    /// Write the rows held in `files` to batch `batch`, removing each file once written, and when `loads` load the batch and start the next; a batch that fails has its staged files removed.
    pub(in crate::loader) async fn send_files(
        &mut self,
        (batch, files): (u64, &[std::path::PathBuf]),
        loads: bool,
    ) -> Result<(), LoaderError> {
        let written = 'write: {
            for file in files {
                let reader = match held_rows(file) {
                    Ok(reader) => reader,
                    Err(error) => break 'write Err(LoaderError::Invalid(error)),
                };
                for rows in reader {
                    let rows = match rows {
                        Ok(rows) => rows,
                        Err(error) => break 'write Err(LoaderError::Invalid(error.to_string())),
                    };
                    if let Err(error) = self.write_merged(batch, rows).await {
                        break 'write Err(error);
                    }
                }
                let _ = std::fs::remove_file(file);
            }
            self.write_pending().await
        };
        if written.is_err() {
            self.pending = Pending::default();
        }
        let columns = staged_columns(&self.table);
        let target = write_target(
            &self.table,
            self.staging.as_ref(),
            &columns,
            ((&self.load_id, batch), (self.direct, self.builds)),
        );
        let sent = 'send: {
            if let Err(error) = written {
                break 'send Err(error);
            }
            if !loads {
                break 'send Ok(());
            }
            if self.direct || self.builds {
                match self
                    .check_row_group(target.staging.unwrap_or(target.table))
                    .await
                {
                    Ok(group) => self.pieces.group = group.or(self.pieces.group),
                    Err(error) => break 'send Err(error),
                }
            }
            if let Err(error) = self.writer.finish_files(&target).await {
                break 'send Err(error);
            }
            if let Err(error) = self.writer.settle_rows().await {
                break 'send Err(error);
            }
            if let Some(statement) = self.pieces.statement.take()
                && let Err(error) = execute(&self.destination, vec![statement]).await
            {
                break 'send Err(error);
            }
            self.writer.load_batch(&target).await
        };
        match sent {
            Ok(()) => {
                if loads {
                    self.writer.next_batch();
                }
                Ok(())
            }
            Err(error) => {
                self.writer.remove_batch_files(&target).await;
                Err(error)
            }
        }
    }

    /// After a commit: a whole one moves the load's position on and starts the next commit's pieces afresh (the marker stays until the last); a piece leaves both.
    pub(in crate::loader) fn end_commit(&mut self, last: bool) {
        if self.pieces.piece {
            return;
        }
        self.committed_state = self.state.clone();
        self.pieces = Pieces {
            unfinished: self.pieces.unfinished && !last,
            rows: self.pieces.rows,
            large: self.pieces.large,
            group: self.pieces.group,
            ..Pieces::default()
        };
    }
}

/// `result`, after dropping the table `feed`'s load created in a SQL destination when `result` failed and nothing has committed to it, so a load that fails at its end (a declared column under `on_schema_change = "fail"`) leaves no empty table it made; a table that existed at plan, a files target and a table with commits are left as they are.
pub(crate) async fn unpublished_on_error<T>(
    (feed, load): (&PythonFeed, &PythonLoad<'_>),
    result: Result<T, LoaderError>,
) -> Result<T, LoaderError> {
    let error = match result {
        Ok(found) => return Ok(found),
        Err(error) => error,
    };
    let committed = feed
        .publisher
        .as_ref()
        .is_some_and(|publisher| publisher.commits > 0);
    if load.table.exists || committed || feed.table.output.is_some() {
        return Err(error);
    }
    let destination = feed
        .publisher
        .as_ref()
        .map_or(load.destination, |publisher| &publisher.destination);
    let name =
        sql_adapter(feed.table.spec.warehouse).render_qualified_name(&feed.table.spec.destination);
    let drop = format!("DROP TABLE IF EXISTS {name}");
    if let Err(dropped) = execute_ddl(destination, vec![drop]).await {
        tracing::warn!(error = %dropped, table = %name, "cannot drop the table the failed load created");
    }
    Err(error)
}

/// The tables of each destination schema a source's tables may already load into, by target, database and schema.
pub(crate) type ListedTables = BTreeMap<(String, Option<String>, String), SchemaTables>;

/// One destination schema's tables; the ones the source's tables load into under their own names, which no other table of it takes; and the names the source spells its tables by, as a table two of them spell alike is neither's.
#[derive(Debug, Default)]
pub(crate) struct SchemaTables {
    tables: Vec<String>,
    claimed: Vec<String>,
    spelled: Vec<String>,
}

/// Where one table of a source lands, as [`listed_tables`] and [`existing_name`] read it: from its spec at plan, or from its resolved destination before the source is read.
pub(crate) struct Landing<'a> {
    pub(crate) target: &'a str,
    pub(crate) destination: &'a TableName,
    pub(crate) warehouse: Warehouse,
    pub(crate) source_table: &'a SourceTable,
    /// Whether the table loads into a files path rather than a warehouse table.
    pub(crate) path: bool,
}

impl TableSpec {
    /// Where the table lands, as [`listed_tables`] and [`existing_name`] read it.
    pub(crate) fn landing(&self) -> Landing<'_> {
        Landing {
            target: &self.target,
            destination: &self.destination,
            warehouse: self.warehouse,
            source_table: &self.source_table,
            path: self.destination_path.is_some(),
        }
    }
}

/// The tables of each destination schema where one of `landings` (from `source`) is spelled otherwise by the source than `naming` names it, or whose warehouse resolves table names ignoring case, listed once each: where [`existing_name`] looks for the table it already has. Elsewhere the destination's own lookup finds the table under the exact name the warehouse stores, which no case-insensitive match can second-guess.
pub(crate) async fn listed_tables(
    source: (&str, &SourceConfig),
    landings: &[Landing<'_>],
    destinations: &BTreeMap<String, Destination>,
) -> Result<ListedTables, LoaderError> {
    let mut listed = ListedTables::new();
    for landing in landings {
        let Some(destination) = destinations.get(landing.target) else {
            continue;
        };
        let key = schema_key(landing);
        if listed.contains_key(&key)
            || (source_spelled_table(source, landing.source_table) == landing.destination.table
                && !sql_adapter(landing.warehouse).identifiers_ignore_case())
            || landing.path
            || files_destination(destination).is_some()
        {
            continue;
        }
        let query = sql_adapter(landing.warehouse).list_schema_tables_sql(landing.destination);
        let tables = table_names(destination, query).await?;
        let schema = SchemaTables {
            tables,
            ..SchemaTables::default()
        };
        listed.insert(key, schema);
    }
    for landing in landings {
        if let Some(schema) = listed.get_mut(&schema_key(landing)) {
            schema.claimed.push(landing.destination.table.clone());
            schema
                .spelled
                .push(source_spelled_table(source, landing.source_table));
        }
    }
    Ok(listed)
}

/// The target, database and schema `landing` loads into.
fn schema_key(landing: &Landing<'_>) -> (String, Option<String>, String) {
    (
        landing.target.to_owned(),
        landing.destination.database.clone(),
        landing.destination.schema.clone(),
    )
}

/// `spec` loading into the table its destination already has under the name the source spells (see [`existing_name`]), or the problem naming why it can't tell which.
pub(crate) fn existing_table(
    source: (&str, &SourceConfig),
    mut spec: TableSpec,
    listed: &ListedTables,
) -> (TableSpec, Option<String>) {
    match existing_name(source, &spec.landing(), listed) {
        Ok(Some(name)) => {
            spec.destination.table = name;
            (spec, None)
        }
        Ok(None) => (spec, None),
        Err(problem) => (spec, Some(problem)),
    }
}

/// The table `landing` loads into when its destination schema already has it (`listed`) under another name than `naming` gives, `None` to load under that name: one another tool created, `BATCH2F_TOTALS`, keeps its rows coming rather than a new `batch2_f_totals` taking them, as the source spells it ignoring case. The exact name wins over others matching only ignoring case; with several of those and no exact one, the problem naming them. A table another of the source's tables loads into is that one's own, and a table two of them spell alike is neither's: the problem saying so. A name the warehouse would store otherwise when written is never a candidate.
pub(crate) fn existing_name(
    source: (&str, &SourceConfig),
    landing: &Landing<'_>,
    listed: &ListedTables,
) -> Result<Option<String>, String> {
    let Some(schema) = listed.get(&schema_key(landing)) else {
        return Ok(None);
    };
    let adapter = sql_adapter(landing.warehouse);
    if let Some(name) = named_table(adapter, landing, schema)? {
        return Ok(Some(name));
    }
    let spelled = source_spelled_table(source, landing.source_table);
    if spelled == landing.destination.table {
        return Ok(None);
    }
    let exact = adapter.stored_table_name(&spelled);
    let candidates: Vec<&String> = schema
        .tables
        .iter()
        .filter(|name| name.eq_ignore_ascii_case(&spelled))
        .filter(|name| !claimed(schema, name))
        .filter(|name| adapter.stored_table_name(name) == **name)
        .collect();
    let (shared, matched): (Vec<&String>, Vec<&String>) = candidates
        .into_iter()
        .partition(|name| spelled_alike(schema, name) > 1);
    let found = match (
        matched.iter().find(|name| ***name == exact),
        matched.as_slice(),
    ) {
        (Some(name), _) | (None, [name]) => Some((*name).clone()),
        _ => None,
    };
    if let Some(name) = found {
        return Ok(Some(name));
    }
    let qualified = landing.source_table.qualified_name();
    match (matched.as_slice(), shared.first()) {
        ([_, _, ..], _) => {
            let shown: Vec<&str> = matched.iter().map(|name| name.as_str()).collect();
            Err(format!(
                "table {qualified} would load into the table the destination has under its name, and tables {} all match it ignoring case; set name to the one it loads into",
                shown.join(" and ")
            ))
        }
        (_, Some(name)) => Err(format!(
            "table {qualified} would load into the table the destination has under its name, {name}, which another of the source's tables spells the same way ignoring case; set name on each to the table it loads into"
        )),
        _ => Ok(None),
    }
}

/// The table `schema` has under the name `naming` gives `landing`, by the warehouse's own identifier rules, or `None` when it has none: the one stored under exactly that name keeps the planned name; on a warehouse resolving names ignoring case (DuckDB), one stored in another case is that table, under its stored spelling, so its columns are found and a `--reload` keeps them; elsewhere a table differing just in case is another object, so the table the source spells is looked for next, else the planned name. With no exact one, several differing only in case, or one SQLLoad can't name (Snowflake's quoted lower case), is the problem naming them, never a guess or a new table beside them.
fn named_table(
    adapter: &dyn SqlAdapter,
    landing: &Landing<'_>,
    schema: &SchemaTables,
) -> Result<Option<String>, String> {
    let named = &landing.destination.table;
    let stored = adapter.stored_table_name(named);
    let alike: Vec<&String> = schema
        .tables
        .iter()
        .filter(|name| name.eq_ignore_ascii_case(named))
        .collect();
    if alike.iter().any(|name| **name == stored) {
        return Ok(Some(named.clone()));
    }
    match alike.as_slice() {
        [] => Ok(None),
        [name] if adapter.identifiers_ignore_case() => Ok(Some((*name).clone())),
        [name] if adapter.stored_table_name(name) == **name => Ok(None),
        [name] => Err(format!(
            "table {} loads into {stored}, and the destination has {name}, which differs from it only in case and can't be loaded into by name; rename {name} in the warehouse, or set name to load elsewhere",
            landing.source_table.qualified_name(),
        )),
        names => {
            let shown: Vec<&str> = names.iter().map(|name| name.as_str()).collect();
            Err(format!(
                "table {} loads into {stored}, and the destination has tables {} that differ only in case; rename all but one in the warehouse, or set name to load elsewhere",
                landing.source_table.qualified_name(),
                shown.join(" and ")
            ))
        }
    }
}

/// Whether another of the source's tables in `schema` loads into `name`, ignoring case.
fn claimed(schema: &SchemaTables, name: &str) -> bool {
    schema
        .claimed
        .iter()
        .any(|claimed| claimed.eq_ignore_ascii_case(name))
}

/// How many of the source's tables in `schema` spell `name`, ignoring case.
fn spelled_alike(schema: &SchemaTables, name: &str) -> usize {
    schema
        .spelled
        .iter()
        .filter(|spelled| spelled.eq_ignore_ascii_case(name))
        .count()
}
