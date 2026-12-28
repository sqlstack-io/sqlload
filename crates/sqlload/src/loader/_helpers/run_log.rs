use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Range;

use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_schema::Schema;
use bytes::Bytes;

use crate::adapters::contract::main::cursor_text::cursor_text;
use crate::adapters::contract::main::staging_id::staging_id;
use crate::adapters::contract::models::{
    DirectLoaded, TableName, WriteMode, WriteStatementsRequest,
};
use crate::adapters::contract::types::TableWriter;
use crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter;
use crate::adapters::dispatch::main::session::ddl_guard::ddl_guard;
use crate::adapters::dispatch::main::session::execute::execute;
use crate::adapters::dispatch::main::session::execute_ddl::execute_ddl;
use crate::adapters::dispatch::main::session::live_columns::live_columns;
use crate::adapters::dispatch::main::session::rebuild_definition::rebuild_definition;
use crate::adapters::dispatch::main::session::single_text::single_text;
use crate::adapters::dispatch::main::session::table_shape::table_shape;
use crate::adapters::dispatch::main::session::text_values::text_values;
use crate::adapters::dispatch::models::Destination;
use crate::adapters::files::models::PendingPhase;
use crate::batch_plan::constants::MAX_BATCH_FILES;
use crate::batch_plan::models::FileGroup;
use crate::column_types::models::ColumnType;
use crate::file_store::main::list_files::list_files;
use crate::file_store::main::open_folder::open_folder;
use crate::file_store::main::read_file::read_file;
use crate::file_store::main::write_file::write_file;
use crate::file_store::models::{OpenFolder, StoredFile};
use crate::files_source::constants::{
    BATCH_FILE_METADATA_KEY, SOURCE_FILE_COLUMN, SOURCE_ROW_COLUMN, SOURCE_VERSION_COLUMN,
    UNCARRIED_METADATA_KEY, UNCARRIED_SEPARATOR, VERSION_SEPARATOR,
};
use crate::files_source::main::merge_order::merge_order;
use crate::files_source::models::{
    AfterLoad, BatchFooters, DataFile, FileColumn, FilesOrder, LoadedFile, SourceFormat,
};
use crate::kept_tables::main::adopts::adopts;
use crate::load_naming::models::NumberedName;
use crate::loader::_helpers::destination::crash_point;
use crate::loader::_helpers::publish::records_files;
use crate::loader::_helpers::python::batch_cursor_max;
use crate::loader::_helpers::sources::{FilesPlanRequest, LoadedSource, column_fix, live_has};
use crate::loader::_helpers::sources::{ReadPart, read_source, unarchived};
use crate::loader::constants::{COPIED_VECTORS, REBUILD_FIX, TRANSFORM_REWROTE_NOTE};
use crate::loader::errors::LoaderError;
use crate::loader::models::{
    CommitRange, LoadRun, MergeRebuild, ProjectPlan, Publisher, PythonLoad, RunEntry, SourceReader,
    TablePlan, TableSpec, TransformRun,
};
use crate::memory_budget::constants::{DUCKDB_FOOTPRINT, DUCKDB_VECTOR_ROWS};
use crate::memory_budget::main::copied_vectors::copied_vectors;
use crate::memory_budget::main::needed_budget::needed_budget;
use crate::memory_budget::models::{KeptVector, MergeRoute};
use crate::number_text::main::memory_text::memory_text;
use crate::number_text::main::thousands::thousands;
use crate::project::models::{OnChangedFiles, OnOverlappingFiles, WriteStrategy};
use crate::publish_checks::main::key_sources::key_sources;
use crate::publish_checks::models::CheckedCommit;
use crate::routing::models::Route;
use crate::row_batches::models::Unnest;
use crate::run_log::constants::RECORD_FORMAT_VERSION;
use crate::run_log::main::cursor_order::cursor_order;
use crate::run_log::main::decode_runs::decode_runs;
use crate::run_log::main::event_record::event_record;
use crate::run_log::main::insert_run::insert_run;
use crate::run_log::main::next_stamp::next_stamp;
use crate::run_log::main::record_object_name::record_object_name;
use crate::run_log::main::runs_location::runs_location;
use crate::run_log::main::runs_setup::runs_setup;
use crate::run_log::main::runs_table::runs_table;
use crate::run_log::main::select_runs::select_runs;
use crate::run_log::models::{
    DecodedRuns, RecordTable, RunEvent, RunOutcome, RunRecord, StateEvent, UnreadableRecord,
};
use crate::schema_plan::models::{DesiredColumn, LiveColumn, TableAction};
use crate::store_paths::models::Location;
use crate::time_text::main::now_utc_text::now_utc_text;

/// Every record of the table, oldest first, and those that cannot be used, none when the log does not exist (never written, or deleted); and whether a warehouse's `_sqlload_runs` exists.
pub(crate) async fn read_run_log(
    table: &TablePlan,
    destination: &Destination,
) -> Result<(DecodedRuns, bool), LoaderError> {
    let spec = &table.spec;
    let mut texts: Vec<String> = Vec::new();
    let mut exists = false;
    match sql_adapter(spec.warehouse).runs_sql() {
        false => {
            let folder = open_folder(&records_location(table)?)?;
            for file in list_files(&folder).await? {
                let bytes = read_file(&folder, &file.relative_key).await?;
                texts.push(String::from_utf8_lossy(&bytes).into_owned());
            }
        }
        true => {
            let runs = runs_table(&spec.destination);
            exists = live_columns(destination, &runs).await?.is_some();
            if exists {
                let query = select_runs(&runs, &spec.destination.table, spec.warehouse);
                texts = text_values(destination, query).await?;
            }
        }
    }
    Ok((decode_runs(&texts), exists))
}

/// Run records waiting in `replacing` markers of a files table: their loads committed (repair finishes them), so they count before repair writes them.
pub(crate) fn committed_runs(plan: &TablePlan) -> DecodedRuns {
    let mut texts: Vec<String> = Vec::new();
    let pending = plan.output.as_ref().map(|output| output.pending.as_slice());
    for load in pending.unwrap_or_default() {
        if let (PendingPhase::Replacing, Some(run)) = (load.phase, &load.run) {
            texts.push(run.json.clone());
        }
    }
    decode_runs(&texts)
}

/// The data's cursor maximum when it disagrees with the logged cursor, compared as the cursor's type; never while the current record is a reset, which the next run reads from whatever flags this one has.
pub(crate) fn data_disagreement(plan: &TablePlan, current: Option<&RunRecord>) -> Option<String> {
    let current = current.filter(|record| record.event != RunEvent::Reset)?;
    let maximum = plan.window.as_ref()?.maximum.clone()?;
    let cursor = plan.spec.cursor.as_ref()?;
    let column_type = plan
        .read_columns
        .iter()
        .find(|read| read.name.eq_ignore_ascii_case(&cursor.column))
        .map_or(ColumnType::Text, |read| read.output.clone());
    let agrees = current
        .cursor_after
        .as_deref()
        .is_some_and(|logged| cursor_order(logged, &maximum, &column_type) == Ordering::Equal);
    (!agrees).then_some(maximum)
}

/// Why unreadable records block the table: each one no reset follows (an undated one only while there is no reset at all).
pub(crate) fn unreadable_problems(
    unreadable: &[UnreadableRecord],
    records: &[RunRecord],
) -> Vec<String> {
    let reset_at = records
        .iter()
        .rev()
        .find(|record| record.event == RunEvent::Reset)
        .map(|record| record.recorded_at.as_str());
    unreadable
        .iter()
        .filter(|record| match (record.recorded_at.as_deref(), reset_at) {
            (_, None) => true,
            (Some(at), Some(reset)) => at > reset,
            (None, Some(_)) => false,
        })
        .map(|record| {
            format!(
                "run log record {} cannot be used: {}; sqlload logged-state show lists it, and sqlload logged-state reset (--to VALUE or --clear) --yes starts a new position after it",
                record.run_id.as_deref().unwrap_or("without a run id"),
                record.reason
            )
        })
        .collect()
}

/// Append `record` on its own: a new object in a files target, a row in `_sqlload_runs` (created when missing) in a warehouse.
pub(crate) async fn append_run(
    table: &TablePlan,
    destination: &Destination,
    record: &RunRecord,
) -> Result<(), LoaderError> {
    let spec = &table.spec;
    match sql_adapter(spec.warehouse).runs_sql() {
        false => {
            let folder = open_folder(&records_location(table)?)?;
            let json = record_json(record)?;
            Ok(write_file(&folder, &record_object_name(record), Bytes::from(json)).await?)
        }
        true => {
            ensure_runs_table(table, destination).await?;
            let insert = insert_run(&runs_table(&spec.destination), record, spec.warehouse)
                .map_err(LoaderError::Invalid)?;
            execute(destination, vec![insert]).await
        }
    }
}

/// Log a logged table's run that wrote no rows (nothing to commit it with), keeping its position.
pub(crate) async fn log_empty_run(
    run: Option<&RunEntry>,
    table: &TablePlan,
    destination: &Destination,
) -> Result<(), LoaderError> {
    let Some(run) = run else {
        return Ok(());
    };
    let record = run.finished(RunOutcome {
        run_id: uuid::Uuid::new_v4().to_string(),
        recorded_at: now_utc_text(),
        ..RunOutcome::default()
    });
    append_run(table, destination, &record).await
}

/// Create the table's schema and `_sqlload_runs` beside the table when the plan saw no run log (on Snowflake with the longest time travel the edition allows); nothing once it exists.
pub(crate) async fn ensure_runs_table(
    table: &TablePlan,
    destination: &Destination,
) -> Result<(), LoaderError> {
    let spec = &table.spec;
    let exists = table
        .logged
        .as_ref()
        .is_some_and(|logged| logged.runs_table);
    let Some(setup) = runs_setup(&spec.destination, spec.warehouse, exists) else {
        return Ok(());
    };
    let _held = ddl_guard(destination).await;
    execute(destination, vec![setup.schema]).await?;
    match (
        execute(destination, vec![setup.create]).await,
        setup.fallback,
    ) {
        (Ok(()), _) => Ok(()),
        (Err(_), Some(fallback)) => execute(destination, vec![fallback]).await,
        (Err(error), None) => Err(error),
    }
}

/// Before a logged table reads: when its logged cursor disagrees with the data, append a reconciliation adopting the data's position (the data wins) and warn; returns the reconciliation's time, which the run's record must follow.
pub(crate) async fn reconcile_before_read(
    table: &TablePlan,
    destination: &Destination,
) -> Result<Option<String>, LoaderError> {
    let Some(record) = reconcile_record(table) else {
        return Ok(None);
    };
    tracing::warn!(
        table = %table.spec.destination.table,
        "{}",
        record.note.as_deref().unwrap_or_default()
    );
    append_run(table, destination, &record).await?;
    Ok(Some(record.recorded_at))
}

/// The reconciliation a logged table needs, when its logged cursor disagrees with the data's maximum: the data's position, keeping the logged `ctx.state`.
pub(crate) fn reconcile_record(table: &TablePlan) -> Option<RunRecord> {
    let logged = table.logged.as_ref()?;
    let (data, current) = (logged.disagreement.as_ref()?, logged.current.as_ref()?);
    let logged_cursor = current.cursor_after.as_deref().unwrap_or("nothing");
    Some(event_record(
        &record_table(&table.spec),
        StateEvent {
            event: RunEvent::Reconcile,
            cursor_before: current.cursor_after.clone(),
            cursor_after: Some(data.clone()),
            state: current.state.clone(),
            note: format!(
                "the run log had {logged_cursor} but the data's maximum is {data}; the data wins"
            ),
            recorded_at: next_stamp(&now_utc_text(), newest_stamp(table)),
        },
    ))
}

/// A reset to `to`: a cursor value for tables with a cursor (checked against its type when known), else `ctx.state` as JSON (text that is not JSON is taken as a string); `None` forgets the position.
pub(crate) fn reset_record(table: &TablePlan, to: Option<&str>) -> Result<RunRecord, String> {
    let spec = &table.spec;
    let current = table
        .logged
        .as_ref()
        .and_then(|logged| logged.current.as_ref());
    let (cursor_after, state) = match (&spec.cursor, to) {
        (_, None) => (None, None),
        (Some(cursor), Some(to)) => {
            let column_type = table
                .read_columns
                .iter()
                .find(|read| read.name.eq_ignore_ascii_case(&cursor.column))
                .map(|read| read.output.clone());
            let normal = match column_type {
                Some(column_type) => cursor_text(to, &column_type, spec.zone())?,
                None => to.to_owned(),
            };
            (
                Some(normal),
                current.and_then(|record| record.state.clone()),
            )
        }
        (None, Some(to)) => {
            let json = match serde_json::from_str::<serde_json::Value>(to) {
                Ok(value) => value.to_string(),
                Err(_) => serde_json::Value::String(to.to_owned()).to_string(),
            };
            (None, Some(json))
        }
    };
    Ok(event_record(
        &record_table(spec),
        StateEvent {
            event: RunEvent::Reset,
            cursor_before: current.and_then(|record| record.cursor_after.clone()),
            cursor_after,
            state,
            note: "sqlload logged-state reset".to_owned(),
            recorded_at: next_stamp(&now_utc_text(), newest_stamp(table)),
        },
    ))
}

/// The record a logged table's load writes with its data: a run (a backfill with `--start/--end-cursor-*`, which never moves the state), from where it read, with the position the function left in `ctx.state` (or the one it started from), stamped after the log's newest record or the reconciliation this load wrote (`reconciled`, with `state` the position the function left); `None` when the table is not logged.
pub(crate) fn run_entry(
    load: &PythonLoad<'_>,
    table: &TablePlan,
    (state, reconciled): (Option<String>, Option<String>),
) -> Option<RunEntry> {
    let logged = load.table.logged.as_ref()?;
    let spec = &table.spec;
    let options = load.options;
    let backfill = options.ranged();
    let previous = logged
        .current
        .as_ref()
        .and_then(|record| record.state.clone())
        .filter(|_| !options.reload);
    let window = load.table.window.as_ref();
    let cursor_type = spec.cursor.as_ref().and_then(|cursor| {
        table
            .read_columns
            .iter()
            .find(|read| read.name.eq_ignore_ascii_case(&cursor.column))
            .map(|read| read.output.clone())
    });
    let about = record_table(spec);
    Some(RunEntry {
        record: RunRecord {
            format_version: RECORD_FORMAT_VERSION,
            run_id: String::new(),
            event: match backfill {
                true => RunEvent::Backfill,
                false => RunEvent::Run,
            },
            source: about.source,
            source_table: about.source_table,
            table_name: about.table_name,
            cursor_column: about.cursor_column,
            cursor_before: window.and_then(|window| window.from.clone()),
            cursor_after: None,
            state: state.or(previous),
            row_count: 0,
            files: Vec::new(),
            note: None,
            recorded_at: String::new(),
            batch: None,
            transform: None,
            numbered: recorded_names(spec),
        },
        cursor_type,
        before: window.and_then(|window| window.maximum.clone()),
        replaces: matches!(load.table.mode, WriteMode::Replace | WriteMode::Recreate),
        newest: reconciled.or_else(|| newest_stamp(load.table).map(str::to_owned)),
    })
}

/// `maximum` with `batch`'s largest cursor folded in, for a logged table with a cursor.
pub(crate) fn fold_maximum(
    run: Option<&RunEntry>,
    batch: &RecordBatch,
    maximum: Option<String>,
) -> Result<Option<String>, String> {
    let Some(run) = run else {
        return Ok(maximum);
    };
    let (Some(column), Some(column_type)) = (&run.record.cursor_column, &run.cursor_type) else {
        return Ok(maximum);
    };
    let batch_maximum = batch_cursor_max(batch, column, column_type)?;
    Ok(run.later(maximum, batch_maximum))
}

/// Whether `spec`'s files source loads one file per commit, each recorded in the run log, which then picks the files it reads: a merge, or `delete_insert` by `replace_key`.
pub(crate) fn logs_files(spec: &TableSpec) -> bool {
    spec.files.is_some()
        && match spec.strategy {
            WriteStrategy::Merge => true,
            WriteStrategy::DeleteInsert => !spec.replace_key.is_empty(),
            WriteStrategy::Append | WriteStrategy::Replace => false,
        }
}

/// The files (`name|version`) a files source's merge recorded merging into the table of `spec`, since the table's newest reset; why they cannot be known when a record after it cannot be read; none when the run log does not exist.
pub(crate) async fn merged_files(
    spec: &TableSpec,
    destination: &Destination,
) -> Result<Result<Vec<LoadedFile>, String>, LoaderError> {
    let runs = runs_table(&spec.destination);
    if live_columns(destination, &runs).await?.is_none() {
        return Ok(Ok(Vec::new()));
    }
    let query = select_runs(&runs, &spec.destination.table, spec.warehouse);
    let decoded = decode_runs(&text_values(destination, query).await?);
    if let Some(problem) = unreadable_problems(&decoded.unreadable, &decoded.records)
        .into_iter()
        .next()
    {
        return Ok(Err(format!(
            "{problem}; until then merge cannot tell which files it merged"
        )));
    }
    let since = decoded
        .records
        .iter()
        .rposition(|record| record.event == RunEvent::Reset)
        .map_or(0, |reset| reset + 1);
    let files: Vec<LoadedFile> = decoded.records[since..]
        .iter()
        .filter(|record| {
            record.event == RunEvent::Run
                && record.source == spec.source_name
                && record.source_table == spec.source_table.name
        })
        .flat_map(|record| record.files.iter().cloned())
        .map(|text| loaded_file(text, true))
        .collect();
    Ok(Ok(files))
}

/// The newest record of each `merged` file (records come oldest first), kept when the file is still listed at that version or no longer listed: a file changed since, even back to an earlier version, merges again.
pub(crate) fn unchanged_files(
    merged: Vec<LoadedFile>,
    listed: &HashMap<String, String>,
) -> Vec<LoadedFile> {
    let mut newest: HashMap<String, LoadedFile> = HashMap::new();
    for file in merged {
        newest.insert(file.name.clone(), file);
    }
    newest
        .into_values()
        .filter(|file| {
            listed
                .get(&file.name)
                .is_none_or(|version| *version == file.version)
        })
        .collect()
}

/// The record a files source's merge commits with `files` (each `name|version`, in the order merged), its `batch`th commit of run `run_id`, which wrote `rows`.
pub(crate) fn merged_record(
    spec: &TableSpec,
    (run_id, batch): (&str, u64),
    (files, rows): (Vec<String>, u64),
) -> RunRecord {
    let about = record_table(spec);
    RunRecord {
        format_version: RECORD_FORMAT_VERSION,
        run_id: run_id.to_owned(),
        event: RunEvent::Run,
        source: about.source,
        source_table: about.source_table,
        table_name: about.table_name,
        cursor_column: about.cursor_column,
        cursor_before: None,
        cursor_after: None,
        state: None,
        row_count: rows,
        files,
        note: Some(
            match spec.strategy {
                WriteStrategy::Merge => "files source merge",
                _ => "files source delete_insert",
            }
            .to_owned(),
        ),
        recorded_at: now_utc_text(),
        batch: Some(batch),
        transform: None,
        numbered: None,
    }
}

/// The time a load's `transform` took on each file or range, once the load succeeded. The calls no commit recorded (`recorded` are), as when batches commit straight into the table or into a files target, are recorded now: an insert into the run log `apply` made, never creating it, and only warned about when it fails, since the rows committed (a logged table's run log holds its runs only).
pub(crate) async fn transformed(
    table: &TablePlan,
    (destination, run, recorded): (&Destination, Option<TransformRun>, usize),
) -> Vec<crate::python_sources::models::TransformTime> {
    let Some(run) = run else {
        return Vec::new();
    };
    let times = std::mem::take(
        &mut *run
            .times
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
    );
    let spec = &table.spec;
    let record = spec
        .transform
        .as_ref()
        .filter(|_| times.len() > recorded && !spec.logged)
        .map(|transform| transform_record(table, &transform.version, &times[recorded..]));
    let written = match (record, sql_adapter(spec.warehouse).runs_sql()) {
        (None, _) => Ok(()),
        (Some(record), false) => append_run(table, destination, &record).await,
        (Some(record), true) => {
            match insert_run(&runs_table(&spec.destination), &record, spec.warehouse) {
                Ok(insert) => execute(destination, vec![insert]).await,
                Err(error) => Err(LoaderError::Invalid(error)),
            }
        }
    };
    if let Err(error) = written {
        tracing::warn!(table = %spec.destination.table, %error, "the rows loaded, but the run log did not record the transform's version, so plan cannot tell which files an earlier version loaded");
    }
    times
}

/// The record a commit writes with its rows for the `transform` calls since the last commit, which it counts as recorded; `None` without calls or a `transform`.
pub(crate) fn commit_transform(
    table: &TablePlan,
    transform: Option<&mut (TransformRun, usize)>,
) -> Option<RunRecord> {
    let (run, recorded) = transform?;
    let version = &table.spec.transform.as_ref()?.version;
    let times = run
        .times
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let since = times.get(*recorded..).filter(|since| !since.is_empty())?;
    let record = transform_record(table, version, since);
    *recorded = times.len();
    Some(record)
}

/// `record` (a logged table's, or a merged file's) carrying the version of the table's `transform`, if it has one.
pub(crate) fn with_transform(table: &TablePlan, record: RunRecord) -> RunRecord {
    RunRecord {
        transform: table
            .spec
            .transform
            .as_ref()
            .map(|transform| transform.version.clone()),
        ..record
    }
}

/// `plan` with what its `transform` needs from the run log: whether `apply` must create `_sqlload_runs`, and how many of the files or ranges the table holds loaded under another version; a table rewritten whole (`replace`, `--reload`) or a logged one is left as it is, and one blocked.
pub(crate) async fn with_transform_version(
    mut plan: TablePlan,
    destination: &Destination,
) -> Result<TablePlan, LoaderError> {
    let rewritten = matches!(plan.mode, WriteMode::Replace | WriteMode::Recreate)
        || plan.schema.action == TableAction::Recreate;
    let runs_sql = sql_adapter(plan.spec.warehouse).runs_sql();
    let compares = plan.exists && !rewritten;
    let Some(current) = plan
        .spec
        .transform
        .as_ref()
        .map(|transform| transform.version.clone())
    else {
        return Ok(plan);
    };
    if plan.spec.logged || plan.schema.blocked.is_some() || !(compares || runs_sql) {
        return Ok(plan);
    }
    let (log, exists) = read_run_log(&plan, destination).await?;
    let older = match compares {
        true => older_files(&log.records, &plan.spec, &current),
        false => 0,
    };
    if let Some(transform) = plan.spec.transform.as_mut() {
        transform.older = older;
        transform.creates_log = runs_sql && !exists;
    }
    Ok(plan)
}

/// How many of the files or ranges the table of `spec` holds loaded under a `transform` version other than `current`: the version of each one's newest record (a merged file's by its name, whatever its version) since the last reset or load that rewrote the table whole.
pub(crate) fn older_files(records: &[RunRecord], spec: &TableSpec, current: &str) -> usize {
    let mut ordered: Vec<&RunRecord> = records
        .iter()
        .filter(|record| {
            record.source == spec.source_name && record.source_table == spec.source_table.name
        })
        .collect();
    ordered.sort_by(|left, right| left.recorded_at.cmp(&right.recorded_at));
    let mut versions: BTreeMap<&str, &str> = BTreeMap::new();
    for record in ordered {
        if record.event == RunEvent::Reset || record.note.as_deref() == Some(TRANSFORM_REWROTE_NOTE)
        {
            versions.clear();
        }
        let merged = !record
            .note
            .as_deref()
            .is_some_and(|note| note.starts_with("transform"));
        if let Some(version) = &record.transform {
            versions.extend(record.files.iter().map(|file| match merged {
                true => (merged_name(file), version.as_str()),
                false => (file.as_str(), version.as_str()),
            }));
        }
    }
    versions
        .values()
        .filter(|version| **version != current)
        .count()
}

/// The record of a load of a table with a `transform`: the version it ran, and the files or ranges it ran on (`times`), which the next `plan` compares with.
pub(crate) fn transform_record(
    table: &TablePlan,
    version: &str,
    times: &[crate::python_sources::models::TransformTime],
) -> RunRecord {
    let rewrote = matches!(table.mode, WriteMode::Replace | WriteMode::Recreate);
    let record = event_record(
        &record_table(&table.spec),
        StateEvent {
            event: RunEvent::Run,
            cursor_before: None,
            cursor_after: None,
            state: None,
            note: match rewrote {
                true => TRANSFORM_REWROTE_NOTE,
                false => "transform",
            }
            .to_owned(),
            recorded_at: now_utc_text(),
        },
    );
    RunRecord {
        files: times.iter().map(|time| time.file.clone()).collect(),
        transform: Some(version.to_owned()),
        ..record
    }
}

/// The names numbering gave `spec`'s columns and those its earlier loads gave that no column now loads as otherwise, for its run log; `None` when they are the ones the log holds already, and never then when the load rebuilds the table over an older record.
pub(crate) fn recorded_names(spec: &TableSpec) -> Option<Vec<NumberedName>> {
    let names = &spec.names;
    let taken = |column: &str| {
        names
            .numbered
            .iter()
            .any(|name| name.column.eq_ignore_ascii_case(column))
            || names
                .columns
                .iter()
                .any(|loaded| loaded.loaded.eq_ignore_ascii_case(column))
    };
    let mut recorded: Vec<NumberedName> = names.numbered.clone();
    recorded.extend(
        names
            .kept
            .iter()
            .filter(|kept| !taken(&kept.column))
            .cloned(),
    );
    recorded.sort();
    let mut kept = names.kept.clone();
    kept.sort();
    (recorded != kept || names.replaces_record).then_some(recorded)
}

/// Once a load that is not logged succeeded, the names numbering gave its columns, when they are not the ones its run log holds already, so the next plan keeps them; a logged table's own run records carry them instead (see [`recorded_names`]), so its current state stays its newest run.
pub(crate) async fn record_numbered(
    table: &TablePlan,
    destination: &Destination,
) -> Result<(), LoaderError> {
    let numbered = recorded_names(&table.spec);
    if numbered.is_none() || table.spec.logged {
        return Ok(());
    }
    let record = event_record(
        &record_table(&table.spec),
        StateEvent {
            event: RunEvent::Run,
            cursor_before: None,
            cursor_after: None,
            state: None,
            note: "names".to_owned(),
            recorded_at: now_utc_text(),
        },
    );
    append_run(table, destination, &RunRecord { numbered, ..record }).await
}

/// The names numbering gave the table's columns in its earlier loads, from the newest record of its run log holding a list (empty once a rebuild left none); `None` when the table doesn't exist or none of its live columns look numbered (`x` beside `x_1`), so the log is read only then, and for a table whose plan is blocked only when the files hold a column differing only in case from one the path or load fills and the record numbered that column (a failed read then counts as none).
pub(crate) async fn kept_numbered(
    plan: &TablePlan,
    destination: &Destination,
) -> Result<Option<Vec<NumberedName>>, LoaderError> {
    let live = plan.live.as_deref().unwrap_or_default();
    let numbered = live
        .iter()
        .any(|column| numbered_beside(&column.name, live));
    let case_replaced = plan
        .spec
        .files
        .as_ref()
        .is_some_and(|files| !files.table.replaced.is_empty());
    if !plan.exists || !numbered || (plan.schema.blocked.is_some() && !case_replaced) {
        return Ok(None);
    }
    let (log, _) = match read_run_log(plan, destination).await {
        Ok(read) => read,
        Err(_) if plan.schema.blocked.is_some() => return Ok(None),
        Err(error) => return Err(error),
    };
    let spec = &plan.spec;
    let logged = log
        .records
        .iter()
        .filter(|record| {
            record.source == spec.source_name
                && record.source_table == spec.source_table.name
                && record.numbered.is_some()
        })
        .max_by(|left, right| left.recorded_at.cmp(&right.recorded_at))
        .and_then(|record| record.numbered.clone());
    Ok(logged.filter(|numbered| plan.schema.blocked.is_none() || holds_replaced(spec, numbered)))
}

/// Whether `numbered` names a files column of `spec` that the path or load replaces, as differing only in case from one it fills.
fn holds_replaced(spec: &TableSpec, numbered: &[NumberedName]) -> bool {
    let Some(files) = spec.files.as_ref() else {
        return false;
    };
    let held = |column: &FileColumn| numbered.iter().any(|name| name.source == column.name);
    files.table.replaced.iter().any(held)
}

/// Whether `name` is a numbered name (`x_1`) whose base (`x`) is a column of `live` too, ignoring case.
fn numbered_beside(name: &str, live: &[LiveColumn]) -> bool {
    let Some((base, number)) = name.rsplit_once('_') else {
        return false;
    };
    !number.is_empty()
        && number.bytes().all(|digit| digit.is_ascii_digit())
        && live
            .iter()
            .any(|other| other.name.eq_ignore_ascii_case(base))
}

/// The reset a files source's merge writes when it creates the table: files it merged into an earlier table of the name no longer count.
pub(crate) fn merge_reset_record(spec: &TableSpec) -> RunRecord {
    event_record(
        &record_table(spec),
        StateEvent {
            event: RunEvent::Reset,
            cursor_before: None,
            cursor_after: None,
            state: None,
            note: "table created; files merged before no longer count".to_owned(),
            recorded_at: now_utc_text(),
        },
    )
}

/// Create the `_sqlload_runs` of each unblocked table with a `transform` whose plan found none, once per schema, before any load commits a record there; one `created` line each.
pub(crate) async fn create_run_logs(
    plan: &ProjectPlan,
    destinations: &BTreeMap<String, Destination>,
) -> Result<Vec<String>, LoaderError> {
    let mut lines: Vec<String> = Vec::new();
    let mut created: BTreeSet<String> = BTreeSet::new();
    for table in plan.tables.iter().filter(|table| {
        let transform = table.spec.transform.as_ref();
        table.schema.blocked.is_none() && transform.is_some_and(|transform| transform.creates_log)
    }) {
        let spec = &table.spec;
        let name = sql_adapter(spec.warehouse).render_display_name(&runs_table(&spec.destination));
        if !created.insert(name.clone()) {
            continue;
        }
        let destination = destinations.get(&spec.target).ok_or_else(|| {
            LoaderError::Invalid(format!("target {:?} is not connected", spec.target))
        })?;
        ensure_runs_table(table, destination).await?;
        lines.push(format!("created  {name}  run log"));
    }
    Ok(lines)
}

/// Before a files source's merge creates its table: `_sqlload_runs` when it does not exist yet, and a reset, so records left from an earlier table of the name stop counting; written before the `CREATE TABLE`, so no table exists without it.
pub(crate) async fn reset_merge_log(
    table: &TablePlan,
    destination: &Destination,
) -> Result<(), LoaderError> {
    ensure_merge_log(table, destination).await?;
    append_run(table, destination, &merge_reset_record(&table.spec)).await
}

/// Before a files source's merge writes: `_sqlload_runs` when it does not exist yet (checked first, so a role without CREATE on the schema loads once it exists).
pub(crate) async fn ensure_merge_log(
    table: &TablePlan,
    destination: &Destination,
) -> Result<(), LoaderError> {
    let runs = runs_table(&table.spec.destination);
    if live_columns(destination, &runs).await?.is_none() {
        ensure_runs_table(table, destination).await?;
    }
    Ok(())
}

/// What a record says about the table of `spec`.
pub(crate) fn record_table(spec: &TableSpec) -> RecordTable {
    RecordTable {
        source: spec.source_name.clone(),
        source_table: spec.source_table.name.clone(),
        table_name: spec.destination.table.clone(),
        cursor_column: spec.cursor.as_ref().map(|cursor| cursor.column.clone()),
    }
}

/// Where a files table's run records live: under its folder, which the plan worked out.
fn records_location(table: &TablePlan) -> Result<Location, LoaderError> {
    match &table.output {
        Some(output) => Ok(runs_location(&output.path.folder)),
        None => Err(LoaderError::Invalid(format!(
            "{}: a files target table has no folder planned",
            table.spec.destination.table
        ))),
    }
}

/// The newest time in the log, readable or not, which a new record must follow (unreadable records carry a time only when it is RFC 3339).
fn newest_stamp(table: &TablePlan) -> Option<&str> {
    let logged = table.logged.as_ref()?;
    let readable = logged
        .records
        .iter()
        .map(|record| record.recorded_at.as_str());
    let unreadable = logged
        .unreadable
        .iter()
        .filter_map(|record| record.recorded_at.as_deref());
    readable.chain(unreadable).max()
}

fn record_json(record: &RunRecord) -> Result<String, LoaderError> {
    serde_json::to_string(record).map_err(|error| LoaderError::Invalid(error.to_string()))
}

/// The files a group of a files merge or `delete_insert` by `replace_key` reads, in order, as its run record names them: `name|version`.
pub(crate) fn merged_file_text(table: &TablePlan, files: &[DataFile]) -> Vec<String> {
    let location = table
        .spec
        .files
        .as_ref()
        .map(|files| files.location.to_string())
        .unwrap_or_default();
    files
        .iter()
        .map(|data| {
            format!(
                "{location}{}{VERSION_SEPARATOR}{}",
                data.file.relative_key,
                data.file.version()
            )
        })
        .collect()
}

/// The name of the merged file `merged` (`name|version`).
pub(crate) fn merged_name(merged: &str) -> &str {
    merged
        .rsplit_once(VERSION_SEPARATOR)
        .map_or(merged, |(name, _)| name)
}

/// `error` naming the merged file (`name|version`) it happened in, as retryable as it was.
pub(crate) fn in_file(merged: &str, error: LoaderError) -> LoaderError {
    let name = merged_name(merged);
    let text = format!("{name}: {error}");
    match error.is_retryable() {
        true => LoaderError::Transient(text),
        false => LoaderError::Invalid(text),
    }
}

/// `earlier` (as [`with_file_keys`] takes it) with the `replace_key` values of each of `files` (`name|version`, in the order the commit loads them) added, as each file's staged rows in `checked` hold them; or why the commit cannot replace them, checking each file as a commit of its own would: a value an earlier file of the run holds ([`with_file_keys`]), or one the table holds from a file still listed ([`listed_sources`]). Under `on_overlapping_files = "last_wins"` a file's staged rows of a value a later file of the commit holds (compared as typed) are deleted first, so the later file replaces it.
pub(crate) async fn checked_file_keys(
    table: &TablePlan,
    (checked, replace_key): (&CheckedCommit<'_>, &[String]),
    (files, mut earlier): (&[String], BTreeMap<String, String>),
) -> Result<BTreeMap<String, String>, LoaderError> {
    let named = (replace_key, SOURCE_FILE_COLUMN);
    let staged = key_sources(checked, (checked.staging, None), named).await?;
    let held = key_sources(checked, (checked.table, Some(checked.staging)), named).await?;
    for file in files {
        let name = merged_name(file);
        let values: Vec<String> = staged
            .iter()
            .filter(|(of, _)| of == name)
            .map(|(_, value)| value.clone())
            .collect();
        let named_file = |reason: String| match files.len() {
            1 => LoaderError::Invalid(reason),
            _ => in_file(file, LoaderError::Invalid(reason)),
        };
        earlier = with_file_keys(table, (file, &values), earlier).map_err(named_file)?;
        let sources: BTreeSet<String> = held
            .iter()
            .filter(|(of, value)| of != name && values.contains(value))
            .map(|(of, _)| of.clone())
            .collect();
        let sources: Vec<String> = sources.into_iter().collect();
        listed_sources(table, file, &sources).map_err(named_file)?;
    }
    if files.len() > 1 && table.spec.on_overlapping_files == OnOverlappingFiles::LastWins {
        let names: Vec<&str> = files.iter().map(|file| merged_name(file)).collect();
        let key = (replace_key.iter())
            .map(|name| written_column(checked.columns, name))
            .collect::<Option<Vec<&DesiredColumn>>>()
            .ok_or_else(|| {
                LoaderError::Invalid(format!(
                    "a replace_key column of {} isn't one the table writes",
                    replace_key.join(", ")
                ))
            })?;
        let delete = sql_adapter(checked.warehouse).render_superseded_delete(
            checked.staging,
            (&key, SOURCE_FILE_COLUMN, SOURCE_ROW_COLUMN),
            &names,
        );
        execute(checked.destination, vec![delete]).await?;
    }
    Ok(earlier)
}

/// The column of `columns` named `name`.
fn written_column<'a>(columns: &'a [DesiredColumn], name: &str) -> Option<&'a DesiredColumn> {
    columns.iter().find(|column| column.name == name)
}

/// `earlier` (each `replace_key` value this run's commits of a files source's `delete_insert` into `table` inserted, with the file it came from, named below the source's location) with the key `values` of the commit of `file` (`name|version`) added; or why that commit cannot replace them: one of them came in an earlier commit of the same run, so this commit would delete that file's rows. A value must come whole in one file, unless `on_overlapping_files = "last_wins"`, where the later file replaces it; [`listed_sources`] checks the files of earlier runs.
pub(crate) fn with_file_keys(
    table: &TablePlan,
    (file, values): (&str, &[String]),
    mut earlier: BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>, String> {
    let location = table
        .spec
        .files
        .as_ref()
        .map(|files| files.location.to_string())
        .unwrap_or_default();
    let mut split: Vec<(&String, &String)> = Vec::new();
    for value in values {
        if let Some(first) = earlier.get(value)
            && table.spec.on_overlapping_files == OnOverlappingFiles::Fail
        {
            split.push((value, first));
        }
    }
    let columns = table.spec.replace_key.join(", ");
    let this = merged_name(file);
    let this = this.strip_prefix(location.as_str()).unwrap_or(this);
    if let Some((value, first)) = split.first() {
        let more = match split.len() {
            1 => String::new(),
            count => format!(" (and {} more)", count - 1),
        };
        return Err(format!(
            "it holds the replace_key ({columns}) value ({value}){more}, which {first} also holds, loaded earlier in this run; each file replaces the rows of the values it holds, so it would delete the rows {first} loaded, as a value split across part files would keep only its last part. One file must hold all of a value's rows. Fix: if the files are parts of one export, put all the rows of each ({columns}) value in one file; if newer files restate older ones, set on_overlapping_files = \"last_wins\", so the file last in order replaces the values, or remove the older of {first} and {this} from the folder by hand and set after_load = {{ move_to = ... }} (or \"delete\"), so that each file leaves the folder once it loads"
        ));
    }
    earlier.extend(values.iter().map(|value| (value.clone(), this.to_owned())));
    Ok(earlier)
}

/// Why a files table cannot load without the columns naming the file and version each row came from, by what its strategy uses them for: `append` skips the files loaded; `delete_insert` on a partition cursor (`guards_window`, not under `--reload` or `--start-cursor`) finds a file changed or added below its range; and `delete_insert` by `replace_key` finds the files a key value's rows come from (the file column alone). The table must write them, and an existing table hold them, except under `--reload`, which rebuilds it.
pub(crate) fn file_column_problem(
    request: &FilesPlanRequest<'_>,
    guards_window: bool,
) -> Option<String> {
    let spec = request.spec;
    let keyed = spec.strategy == WriteStrategy::DeleteInsert && !spec.replace_key.is_empty();
    let uses: &[(&str, &str, &str)] = match (spec.strategy, guards_window, keyed) {
        (WriteStrategy::Append, _, _) => &[
            (
                SOURCE_FILE_COLUMN,
                "tell which files are loaded and would load them all again",
                "skip files already loaded",
            ),
            (
                SOURCE_VERSION_COLUMN,
                "tell a file rewritten in place, or a new file under a loaded name, from one already loaded",
                "tell a file rewritten in place, or a new file under a loaded name, from one already loaded; stop excluding it",
            ),
        ],
        (_, true, _) => &[
            (
                SOURCE_FILE_COLUMN,
                "find a file changed or added below this load's range, which it skips, keeping the partition's old rows",
                "find a file changed or added below this load's range, which it would skip; stop excluding it",
            ),
            (
                SOURCE_VERSION_COLUMN,
                "find a file changed or added below this load's range, which it skips, keeping the partition's old rows",
                "find a file changed or added below this load's range, which it would skip; stop excluding it",
            ),
        ],
        (_, false, true) => &[(
            SOURCE_FILE_COLUMN,
            "find the files a replace_key value's rows come from, so a file holding a value another file of the folder holds would delete that file's rows",
            "find the files a replace_key value's rows come from; stop excluding it",
        )],
        _ => &[],
    };
    for (column, missing, needed) in uses {
        if !request.written.iter().any(|name| name == column) {
            return Some(format!(
                "{column} must be loaded: {} uses it to {needed}",
                spec.strategy
            ));
        }
        if request.live.is_some() && !live_has(request.live, column) && !request.options.reload {
            return Some(format!(
                "the table has no {column} column, so {} cannot {missing}; {}",
                spec.strategy,
                column_fix(spec, request.live, true)
            ));
        }
    }
    None
}

/// Why the commit of `file` (`name|version`), a files source's `delete_insert` by `replace_key` into `table`, cannot replace the rows of its key values: some of them come from `sources` (other files the table's rows of those values came from, by name) that are still listed in the source's folder, so two files of the folder hold one value and which is current can't be told. A file that has left the folder (deleted, or moved by `after_load`) is replaced; under `on_overlapping_files = "last_wins"` so is one still listed that comes before `file` in the source's `order`, or that this run reads again (it loads in order, replacing the values back), but never another after it, whose values a file sent late or rewritten would otherwise take back.
pub(crate) fn listed_sources(
    table: &TablePlan,
    file: &str,
    sources: &[String],
) -> Result<(), String> {
    let Some(source) = table.spec.files.as_ref() else {
        return Ok(());
    };
    let location = source.location.to_string();
    let order = |data: &DataFile| match table.spec.files_order {
        FilesOrder::Modified => (data.file.modified_ms, data.file.relative_key.clone()),
        FilesOrder::Path => (0, data.file.relative_key.clone()),
    };
    let listed: Vec<(String, (i64, String))> = source
        .table
        .files
        .iter()
        .map(|data| (format!("{location}{}", data.file.relative_key), order(data)))
        .collect();
    let read: Vec<String> = table
        .files
        .iter()
        .flat_map(|read| &read.files)
        .map(|data| format!("{location}{}", data.file.relative_key))
        .collect();
    let this_name = merged_name(file);
    let this_order = listed
        .iter()
        .find(|(name, _)| name == this_name)
        .map(|(_, at)| at.clone());
    let last_wins = table.spec.on_overlapping_files == OnOverlappingFiles::LastWins;
    let mut held: Vec<&str> = Vec::new();
    for name in sources {
        let Some((_, at)) = listed.iter().find(|(listed, _)| listed == name) else {
            continue;
        };
        if !last_wins || (!read.contains(name) && this_order.as_ref().is_none_or(|this| at > this))
        {
            held.push(name.strip_prefix(location.as_str()).unwrap_or(name));
        }
    }
    let Some(first) = held.first() else {
        return Ok(());
    };
    let more = match held.len() {
        1 => String::new(),
        count => format!(" (and {} more)", count - 1),
    };
    let this = this_name
        .strip_prefix(location.as_str())
        .unwrap_or(this_name);
    let columns = table.spec.replace_key.join(", ");
    if last_wins {
        return Err(format!(
            "the table holds rows of its replace_key ({columns}) values from {first}{more}, which is still in the folder and comes after {this} in order; with on_overlapping_files = \"last_wins\" the file last in order keeps a value, so {this} would take back values a later file replaced. Fix: if {this} is a correction, give it a name (or, by modified time, a time) that sorts after {first}, or remove {first} from the folder"
        ));
    }
    Err(format!(
        "the table holds rows of its replace_key ({columns}) values from {first}{more}, which is still in the folder; with two files of the folder holding one value, which of them is current can't be told, so replacing the value by {this} would delete the rows {first} loaded, as a value split across part files would keep only its last part. One file must hold all of a value's rows. Fix: if the files are parts of one export, put all the rows of each ({columns}) value in one file; if newer files restate older ones, set on_overlapping_files = \"last_wins\", so the file last in order replaces the values, or remove the older of {first} and {this} from the folder by hand and set after_load = {{ move_to = ... }} (or \"delete\"), so that each file leaves the folder once it loads"
    ))
}

/// How `plan` describes the commits of a files table whose files, in `groups`, are each recorded in the run log: how many commits, their order, and what `on_overlapping_files = "last_wins"` adds.
pub(crate) fn recorded_commits(groups: &[FileGroup], spec: &TableSpec) -> String {
    let files = match groups.iter().map(|group| group.files.len()).sum::<usize>() {
        1 => "1 file".to_owned(),
        count => format!("{} files", thousands(count as u64)),
    };
    let commits = match groups.len() {
        _ if groups.iter().all(|group| group.files.len() == 1) && groups.len() > 1 => {
            "one commit each".to_owned()
        }
        1 => "1 commit".to_owned(),
        count => format!(
            "{count} commits of up to {} files or about 1 GB",
            thousands(MAX_BATCH_FILES as u64)
        ),
    };
    let order = match spec.files_order {
        FilesOrder::Modified => "oldest modified first (ties by path)",
        FilesOrder::Path => "in path order",
    };
    let last_wins = match spec.on_overlapping_files {
        OnOverlappingFiles::LastWins => {
            "; the last file holding a replace_key value replaces it (on_overlapping_files = \"last_wins\")"
        }
        OnOverlappingFiles::Fail => "",
    };
    format!("{files}, {commits}, {order}, each recorded in the run log{last_wins}")
}

/// The files a merge already merged into `request`'s table at the version listed now, which it skips (one rewritten in place since is merged again, as the newest), and under `--reload` none, with every file the table's merges recorded instead (oldest first), whose order the reload keeps; or why a files source cannot load into it: only into a DuckDB or Postgres table, never with `state = "logged"`, nor `--reload` with `unnest` or of a `delete_insert` (one commit would lose the files' order); none while the table does not exist.
pub(crate) async fn merge_ledger(
    request: &FilesPlanRequest<'_>,
) -> Result<Result<(Vec<LoadedFile>, Vec<LoadedFile>), String>, LoaderError> {
    let spec = request.spec;
    let destination = match request.loaded {
        LoadedSource::Query(destination) => destination,
        LoadedSource::Recorded(_) => {
            return Ok(Err("merge is not supported for files targets".to_owned()));
        }
    };
    let what = match spec.strategy {
        WriteStrategy::Merge => "merge",
        _ => "load",
    };
    if !sql_adapter(spec.warehouse).merges_files() {
        return Ok(Err(format!(
            "{} from a files source loads only into DuckDB, MotherDuck and Postgres targets, not {}; use append, or delete_insert on a partition cursor",
            spec.strategy, spec.warehouse
        )));
    }
    if request.options.reload && spec.strategy != WriteStrategy::Merge {
        return Ok(Err(format!(
            "--reload rebuilds only a merge's table in file order, so it would {what} every file in one commit and lose their order; drop the table and load again to {what} every file anew"
        )));
    }
    if request.options.reload
        && request.live.is_some()
        && sql_adapter(spec.warehouse).keeps_tables()
    {
        return Ok(Err(format!(
            "--reload of a merge files table rebuilds it in file order, and SQLLoad never drops and recreates a Postgres table, so it would {what} every file again into the rows the table holds; empty the table and load again to {what} every file anew"
        )));
    }
    if request.options.reload && spec.unnest != Unnest::None {
        return Ok(Err(
            "--reload of a merge files table does not rebuild its child tables (unnest); drop the table and its child tables and load again to merge every file anew".to_owned(),
        ));
    }
    if spec.logged {
        return Ok(Err(format!(
            "state = \"logged\" does not apply to a files source's {}, which records each file it loads",
            spec.strategy
        )));
    }
    if let Some(cursor) = &spec.cursor {
        return Ok(Err(format!(
            "cursor_column {} does not apply to a files source's merge, which picks the files it has not merged from the run log, whatever their partition; remove it and set write_strategy = \"merge\", or keep it and use delete_insert",
            cursor.column
        )));
    }
    let merged = match request.live {
        None => return Ok(Ok((Vec::new(), Vec::new()))),
        Some(_) => merged_files(spec, destination).await?,
    };
    if request.options.reload {
        return Ok(merged.map(|merged| (Vec::new(), merged)));
    }
    let location = request.files.location.to_string();
    let listed: HashMap<String, String> = request
        .files
        .table
        .files
        .iter()
        .map(|data| {
            (
                format!("{location}{}", data.file.relative_key),
                data.file.version(),
            )
        })
        .collect();
    Ok(merged.map(|merged| (unchanged_files(merged, &listed), Vec::new())))
}

/// `files` in the order a merge `--reload` applies them: under `order = "path"`, by path, as names carry the order; otherwise those the table's merges recorded (`merged`, oldest first) in the order of their first record, matched by name and version, else, for a file read from `archive` (where `after_load` moved it, so it may have a new version), by name; then the others oldest modified first, as a load merges new files. A file in the source's folder that matches only by name is a newer file under a merged name, so it merges after the recorded ones, as a load would merge it.
pub(crate) fn reload_order(
    files: Vec<DataFile>,
    location: &str,
    merged: &[LoadedFile],
    (archive, order): (Option<&Location>, FilesOrder),
) -> Vec<DataFile> {
    if order == FilesOrder::Path {
        return merge_order(files, order);
    }
    let mut by_version: HashMap<(&str, &str), usize> = HashMap::new();
    let mut by_name: HashMap<&str, usize> = HashMap::new();
    for (index, file) in merged.iter().enumerate() {
        by_version
            .entry((file.name.as_str(), file.version.as_str()))
            .or_insert(index);
        by_name.entry(file.name.as_str()).or_insert(index);
    }
    let mut recorded: Vec<(usize, DataFile)> = Vec::new();
    let mut others: Vec<DataFile> = Vec::new();
    for data in files {
        let name = format!("{location}{}", data.file.relative_key);
        let version = data.file.version();
        let archived =
            archive.is_some_and(|archive| data.file.path.as_ref().starts_with(&archive.prefix));
        match by_version
            .get(&(name.as_str(), version.as_str()))
            .or_else(|| by_name.get(name.as_str()).filter(|_| archived))
        {
            Some(index) => recorded.push((*index, data)),
            None => others.push(data),
        }
    }
    recorded.sort_by_key(|(index, _)| *index);
    recorded
        .into_iter()
        .map(|(_, data)| data)
        .chain(merge_order(others, order))
        .collect()
}

/// Before a files source's merge or `delete_insert` by `replace_key` writes: `_sqlload_runs` when it does not exist yet; under a merge's `--reload` of an existing table, the table each file merges into, created beside it in its current columns, and the reset its swap commits first, stamped before any file's record, so the files merged into the old table stop counting.
pub(crate) async fn merge_rebuild(
    table: &TablePlan,
    destination: &Destination,
) -> Result<Option<MergeRebuild>, LoaderError> {
    ensure_merge_log(table, destination).await?;
    if table.schema.action != TableAction::Recreate || table.spec.strategy != WriteStrategy::Merge {
        return Ok(None);
    }
    let spec = &table.spec;
    let adapter = sql_adapter(spec.warehouse);
    let id = staging_id(
        &uuid::Uuid::new_v4().to_string(),
        chrono::Utc::now().naive_utc(),
    );
    let build = adapter.staging_relation_name(&spec.destination, &id);
    let definition = rebuild_definition(destination, spec, table.live.as_deref()).await?;
    let create = adapter.render_create_build_table(
        &build,
        &spec.destination,
        (
            &table.schema.write_columns,
            table.live.as_deref(),
            definition.as_deref(),
        ),
    );
    execute_ddl(destination, create).await?;
    Ok(Some(MergeRebuild {
        build,
        records: vec![merge_reset_record(spec)],
        restored: Vec::new(),
        keeps: false,
        columns: Vec::new(),
    }))
}

/// Swap a merge's rebuilt table in, with its indexes, its comments and its run records in the same transaction.
pub(crate) async fn swap_rebuild(
    table: &TablePlan,
    destination: &Destination,
    rebuild: &MergeRebuild,
) -> Result<(), LoaderError> {
    let spec = &table.spec;
    let adapter = sql_adapter(spec.warehouse);
    let runs = runs_table(&spec.destination);
    let mut statements = adapter.render_swap(
        &spec.destination,
        &rebuild.build,
        &rebuild.restored,
        &spec.layout,
    );
    for record in &rebuild.records {
        let insert = insert_run(&runs, record, spec.warehouse).map_err(LoaderError::Invalid)?;
        statements = adapter.render_logged(statements, insert);
    }
    let _held = ddl_guard(destination).await;
    execute(destination, statements).await
}

/// A row of the loaded-files query: `file|version`, or just the file when `versioned` is false.
pub(crate) fn loaded_file(text: String, versioned: bool) -> LoadedFile {
    match (versioned, text.rsplit_once(VERSION_SEPARATOR)) {
        (true, Some((name, version))) => LoadedFile {
            name: name.to_owned(),
            version: version.to_owned(),
        },
        _ => LoadedFile {
            name: text,
            version: String::new(),
        },
    }
}

/// Whether the table's load replaces the rows of files it loaded before that changed since (`on_changed_files = "replace"`, with such files planned).
pub(crate) fn replaces_changed(table: &TablePlan) -> bool {
    table.spec.file_changes.changed == OnChangedFiles::Replace
        && table
            .files
            .as_ref()
            .is_some_and(|read| !read.changed.is_empty())
}

/// What the commit of a group's `files` (no partition values) replaces: under `on_changed_files = "replace"`, the rows of those of them loaded before at another version, else what the plan planned.
fn replaced_files(table: &TablePlan, files: &[DataFile]) -> CommitRange {
    let Some(read) = table.files.as_ref() else {
        return CommitRange::Planned;
    };
    let replaces = replaces_changed(table);
    let location = table
        .spec
        .files
        .as_ref()
        .map(|files| files.location.to_string());
    let names: Vec<String> = files
        .iter()
        .map(|data| {
            format!(
                "{}{}",
                location.as_deref().unwrap_or_default(),
                data.file.relative_key
            )
        })
        .filter(|name| replaces && read.changed.iter().any(|changed| changed.name == *name))
        .collect();
    match names.is_empty() {
        true => CommitRange::Planned,
        false => CommitRange::Files(names),
    }
}

/// A files source's file groups, a merge's committed so each commit's rows come from files carrying the same columns, and a column a file lacks stays as the table holds it.
impl Publisher {
    /// Load `groups` of the table's planned files, each group a commit (or, for a merge, one per run of its files carrying the same columns).
    pub(in crate::loader) async fn feed_groups(
        &mut self,
        (reader, table): (&SourceReader, &TablePlan),
        groups: &[FileGroup],
        (run, transform): (&LoadRun<'_>, Option<&TransformRun>),
    ) -> Result<(), LoaderError> {
        let planned = table.files.as_ref().map(|files| files.files.as_slice());
        for group in groups {
            let files: Vec<DataFile> = group
                .files
                .iter()
                .filter_map(|index| planned.and_then(|files| files.get(*index)).cloned())
                .collect();
            let merged = match records_files(table) {
                true => merged_file_text(table, &files),
                false => Vec::new(),
            };
            self.merged_files = merged.clone();
            if table.spec.after_load != AfterLoad::Keep {
                self.fed_files.extend(unarchived(table, &files));
            }
            let fed = self.feed_group(reader, (group, &files), (run, transform));
            Box::pin(fed)
                .await
                .map_err(|error| match merged.as_slice() {
                    [name] => in_file(name, error),
                    _ => error,
                })?;
        }
        Ok(())
    }

    /// Load one group's `files`: the destination loads them itself where the plan chose that, otherwise SQLLoad reads and stages them; then cut its commit.
    async fn feed_group(
        &mut self,
        reader: &SourceReader,
        (group, files): (&FileGroup, &[DataFile]),
        (run, transform): (&LoadRun<'_>, Option<&TransformRun>),
    ) -> Result<(), LoaderError> {
        let folder = match reader {
            SourceReader::Files(folder) => Some(folder),
            _ => None,
        };
        let footers = match folder {
            Some(folder) => self.widen_for(run, folder, files).await?,
            None => BatchFooters::default(),
        };
        let range = match group.values.is_empty() {
            true => replaced_files(&self.table, files),
            false => CommitRange::Values(group.values.clone()),
        };
        if self.load_runs((files, &footers, folder), &range).await? {
            return Ok(());
        }
        self.note_read(files);
        let part = ReadPart {
            files: Some(files.to_vec()),
            footers,
            transform: transform.cloned(),
            ..ReadPart::default()
        };
        let current = self.table.clone();
        read_source(reader, &current, part, async |batch| {
            self.stage(batch, None).await
        })
        .await?;
        self.cut(range).await
    }

    /// Have the destination load `files` itself, where the plan chose that: in one statement, or for a merge, one per run of consecutive files whose footers hold the same columns, each its own commit naming its files. Whether it loaded them.
    async fn load_runs(
        &mut self,
        (files, footers, folder): (&[DataFile], &BatchFooters, Option<&OpenFolder>),
        range: &CommitRange,
    ) -> Result<bool, LoaderError> {
        let runs = match self.table.route.as_ref().is_some_and(Route::is_direct) {
            true => self.footer_runs(files, footers),
            false => vec![(0..files.len(), BTreeSet::new())],
        };
        let merged = std::mem::take(&mut self.merged_files);
        for (span, uncarried) in runs {
            self.carried.uncarried = uncarried;
            self.merged_files = merged
                .get(span.clone())
                .map(<[String]>::to_vec)
                .unwrap_or_default();
            let later = self.held_back(&merged[span.end.min(merged.len())..]);
            let run_footers = footers_of(footers, &files[span.clone()]);
            self.stopped()?;
            let loaded = self
                .load_direct((&files[span], &run_footers, folder), range)
                .await;
            match loaded {
                Ok(None) => {
                    self.merged_files = merged;
                    self.fed_files.extend(later);
                    return Ok(false);
                }
                Ok(Some(DirectLoaded::Committed(rows))) => {
                    self.note_direct(&DirectLoaded::Committed(rows));
                }
                Ok(Some(staged)) => {
                    self.note_direct(&staged);
                    self.cut(range.clone()).await?;
                }
                Err(error) => return Err(error),
            }
            self.fed_files.extend(later);
        }
        self.carried.uncarried.clear();
        Ok(true)
    }

    /// `files` as runs of consecutive files a direct merge loads together, each with the planned columns its files' footers lack (by their names in the table): one run of every file, lacking none, for other writes, or when a footer is missing.
    fn footer_runs(
        &self,
        files: &[DataFile],
        footers: &BatchFooters,
    ) -> Vec<(Range<usize>, BTreeSet<String>)> {
        let whole = vec![(0..files.len(), BTreeSet::new())];
        let (Some(read), Some(source), WriteMode::Merge { .. }) =
            (&self.table.files, &self.table.spec.files, &self.table.mode)
        else {
            return whole;
        };
        let filled: Vec<&str> = (source.partition_types.iter())
            .map(|(name, _)| name.as_str())
            .chain([SOURCE_FILE_COLUMN, SOURCE_VERSION_COLUMN, SOURCE_ROW_COLUMN])
            .collect();
        let mut runs: Vec<(Range<usize>, BTreeSet<String>)> = Vec::new();
        for (index, data) in files.iter().enumerate() {
            let Some(footer) = footers.parquet.get(&data.file.store_key()) else {
                return whole;
            };
            let schema = footer.schema();
            let lacked: BTreeSet<String> = (read.columns.iter())
                .map(|column| column.name.as_str())
                .filter(|name| lacks(data, schema, (name, &filled)))
                .map(|name| self.table.spec.source_table.loaded_as(name).to_owned())
                .collect();
            match runs.last_mut() {
                Some((span, seen)) if *seen == lacked => span.end = index + 1,
                _ => runs.push((index..index + 1, lacked)),
            }
        }
        match runs.is_empty() {
            true => whole,
            false => runs,
        }
    }

    /// `batch` without what its reader noted of its file, which only this reads: before staging a batch of a files source's merge, note the columns its file lacked. At a new file, rows staged since the last commit commit first, the run record naming only the files finished, when this one's files lack other columns, or, for JSON, whose files show their keys a batch at a time, when theirs lacked any, so each `MERGE` updates the columns all its rows' files carried. A later batch of the same file carrying a column its earlier batches lacked (a JSON key first seen there) widens the set for that file's rows alone, as rows of earlier files that lacked a column are committed by then, and a file is not split between commits.
    pub(in crate::loader) async fn carry(
        &mut self,
        batch: RecordBatch,
    ) -> Result<RecordBatch, LoaderError> {
        let schema = batch.schema();
        let Some(file) = schema.metadata().get(BATCH_FILE_METADATA_KEY) else {
            return Ok(batch);
        };
        let batch = unmarked(&batch)?;
        if batch.num_rows() == 0
            || !matches!(self.table.mode, WriteMode::Merge { .. })
            || !records_files(&self.table)
        {
            return Ok(batch);
        }
        let lacked: BTreeSet<String> = (schema.metadata().get(UNCARRIED_METADATA_KEY))
            .into_iter()
            .flat_map(|names| names.split(UNCARRIED_SEPARATOR))
            .map(|name| self.table.spec.source_table.loaded_as(name).to_owned())
            .collect();
        let same_file = self.carried.file.as_ref() == Some(file);
        self.carried.file = Some(file.clone());
        let staged = self.waiting_rows + self.batch_rows > 0;
        let finished = (self.merged_files.iter()).position(|merged| merged_name(merged) == file);
        let per_batch = (self.table.spec.files.as_ref()).is_some_and(|files| {
            matches!(
                files.encoding.format,
                SourceFormat::Json | SourceFormat::Ndjson
            )
        });
        let differs =
            lacked != self.carried.uncarried || (per_batch && !self.carried.uncarried.is_empty());
        match (staged, same_file, finished) {
            (false, _, _) => self.carried.uncarried = lacked,
            (true, false, Some(at)) if at > 0 && differs => {
                self.commit_finished(at).await?;
                self.carried.uncarried = lacked;
            }
            _ if lacked == self.carried.uncarried => {}
            _ => self.carried.uncarried.retain(|name| lacked.contains(name)),
        }
        Ok(batch)
    }

    /// Commit the rows staged so far, of the first `at` files of the commit's `merged_files`, as a commit of their own; the rest of the files wait for the next.
    async fn commit_finished(&mut self, at: usize) -> Result<(), LoaderError> {
        let rest = self.merged_files.split_off(at);
        let later = self.held_back(&rest);
        self.flush_batch().await?;
        Box::pin(self.commit(false)).await?;
        self.merged_files = rest;
        self.fed_files.extend(later);
        Ok(())
    }

    /// Take the files of `merged` (`name|version`) out of `fed_files`, so a commit of the files before them does not settle them.
    fn held_back(&mut self, merged: &[String]) -> Vec<StoredFile> {
        let location = (self.table.spec.files.as_ref())
            .map(|files| files.location.to_string())
            .unwrap_or_default();
        let (later, finished): (Vec<StoredFile>, Vec<StoredFile>) =
            std::mem::take(&mut self.fed_files)
                .into_iter()
                .partition(|stored| {
                    merged_holds(merged, &format!("{location}{}", stored.relative_key))
                });
        self.fed_files = finished;
        later
    }

    /// The columns, by name, a merge of the staged rows updates: `None` for every column, when their files carried them all.
    pub(in crate::loader) fn carried_columns(&self) -> Option<Vec<String>> {
        (!self.carried.uncarried.is_empty()).then(|| {
            (self.table.schema.write_columns.iter())
                .filter(|column| !self.carried.uncarried.contains(&column.name))
                .map(|column| column.name.clone())
                .collect()
        })
    }
}

/// A DuckDB merge whose updates DuckDB can't read back in place under its memory share, which rebuilds the table beside itself instead.
impl Publisher {
    /// The logged table's record for a commit of `rows`: this load's id, the commit's number, the position so far and `ctx.state` when its last row crossed.
    pub(crate) fn record(&mut self, rows: u64) -> Result<RunRecord, LoaderError> {
        let Some(run) = &mut self.run else {
            return Err(LoaderError::Invalid(
                "only a logged table has run records".to_owned(),
            ));
        };
        run.record.state = self.state.clone();
        run.record.numbered = recorded_names(&self.table.spec);
        let mut record = run.finished(RunOutcome {
            run_id: self.load_id.clone(),
            recorded_at: now_utc_text(),
            rows,
            loaded_maximum: self.maximum.clone(),
            files: Vec::new(),
        });
        record.batch = Some(self.commits + 1);
        run.newest = Some(record.recorded_at.clone());
        Ok(record)
    }

    /// Before a merge's commit: how it updates the rows its staged keys match (see [`TableWriter::merge_route`]). Where DuckDB can't read back their vectors' strings in place within its memory share, the table is rebuilt beside itself from this commit on, where [`Self::rebuilds`] allows it; otherwise the table stops. A table not created yet holds no rows to read back; a table already rebuilding is checked as the table its commits go into.
    pub(in crate::loader) async fn choose_merge_route(
        &mut self,
        staging: &TableName,
        mode: &WriteMode,
    ) -> Result<(), LoaderError> {
        if self.new_table && self.table.schema.action == TableAction::Create {
            return Ok(());
        }
        let carried = self.carried_columns();
        let spec = &self.table.spec;
        if let (Some(_), Some(true)) =
            (&carried, self.rebuild.as_ref().map(|rebuild| rebuild.keeps))
        {
            return Err(LoaderError::Invalid(format!(
                "{}: the merge rebuilds the table beside itself, as DuckDB can't update its rows in place within its memory share, and a file lacks columns the table has, whose values a rebuilt row can't keep; {}",
                spec.destination.table, REBUILD_FIX
            )));
        }
        let request = WriteStatementsRequest {
            table: (self.rebuild.as_ref()).map_or(&spec.destination, |rebuild| &rebuild.build),
            columns: &self.table.schema.write_columns,
            mode,
            hashed: &[],
            carried: carried.as_deref(),
            replaces: None,
            layout: &spec.layout,
            built: None,
            spared_load: None,
        };
        let query = sql_adapter(spec.warehouse).render_read_back_rows(&request, staging);
        let (table, rebuilds) = (
            spec.destination.table.clone(),
            self.rebuilds(carried.is_none()),
        );
        match self.writer.merge_route(query, (&table, rebuilds)).await? {
            MergeRoute::InPlace => Ok(()),
            MergeRoute::Rebuild { held } if self.repeats_keys().await? => {
                Err(LoaderError::Invalid(format!(
                    "{table}: the table holds a key more than once, which a merge updates every row of in place but a rebuild beside it would write once, so it can't be rebuilt; and updating the rows in place reads back about {} of strings as DuckDB holds them, outside its memory_limit; {}",
                    memory_text(held),
                    needed_budget(held / DUCKDB_FOOTPRINT)
                )))
            }
            MergeRoute::Rebuild { .. } => self.start_merge_rebuild().await,
        }
    }

    /// Whether the table holds a key more than once, which a merge updates every row of in place, but a rebuild beside it would write once: the table isn't rebuilt then.
    async fn repeats_keys(&self) -> Result<bool, LoaderError> {
        let adapter = sql_adapter(self.table.spec.warehouse);
        let Some(query) = adapter.render_repeated_keys(&self.kept_request()) else {
            return Ok(false);
        };
        let text = (single_text(&self.destination, query).await?).unwrap_or_default();
        let repeated = (text.trim().parse::<u64>()).map_err(|error| {
            LoaderError::Invalid(format!(
                "{}: the keys the table repeats: {error}",
                self.table.spec.destination.table
            ))
        })?;
        Ok(repeated > 0)
    }

    /// The run record a commit writes, and the one it holds for a rebuilt table's swap: a files merge's record waits for a `--reload`'s swap; under a merge rebuilding the table because DuckDB can't update it in place, every record does, a logged table's cursor record too. A piece writes none.
    pub(in crate::loader) fn commit_records(
        &mut self,
    ) -> Result<(Option<RunRecord>, Option<RunRecord>), LoaderError> {
        let spec = &self.table.spec;
        let keeps = self.rebuild.as_ref().is_some_and(|rebuild| rebuild.keeps);
        let (ran, taken) = match self.pieces.piece {
            true => (None, Vec::new()),
            false => (
                commit_transform(&self.table, self.transform.as_mut()),
                std::mem::take(&mut self.merged_files),
            ),
        };
        let mut merged = (!taken.is_empty()).then(|| {
            let record = (taken, self.waiting_rows);
            with_transform(
                &self.table,
                merged_record(spec, (&self.load_id, self.commits + 1), record),
            )
        });
        let held = (self.rebuild.as_ref())
            .filter(|_| !keeps)
            .and_then(|_| merged.take());
        let record = match (&self.run, merged) {
            _ if self.pieces.piece => None,
            (Some(_), _) => {
                let record = self.record(self.waiting_rows)?;
                Some(with_transform(&self.table, record))
            }
            (None, Some(record)) => Some(record),
            (None, None) => ran.filter(|_| held.is_none()),
        };
        Ok(match keeps {
            true => (None, record),
            false => (record, held),
        })
    }

    /// Whether a merge rebuilds the table beside itself because DuckDB can't update it in place: a schema change then goes to the build table only (see [`Self::widen_rebuild`]), so the table stays as it was until the swap.
    pub(in crate::loader) fn rebuilding(&self) -> bool {
        self.rebuild.as_ref().is_some_and(|rebuild| rebuild.keeps)
    }

    /// While [`Self::rebuilding`], give the build table the columns of a schema change to `replanned`, the table's plan from now on.
    pub(in crate::loader) async fn widen_rebuild(
        &self,
        replanned: &TablePlan,
    ) -> Result<(), LoaderError> {
        let Some(rebuild) = self.rebuild.as_ref().filter(|rebuild| rebuild.keeps) else {
            return Ok(());
        };
        let changes = sql_adapter(self.table.spec.warehouse).render_staging_changes(
            &rebuild.build,
            (
                &self.table.schema.write_columns,
                &replanned.schema.write_columns,
            ),
            Some(&[]),
        );
        execute_ddl(&self.destination, changes).await
    }

    /// Whether a merge may rebuild its table beside itself: a plain merge (not a change apply) not already building a table, without child tables, whose staged rows' files carried every column (`carries_all`), into a table whose every column it writes, as a rebuilt row holds only what the merge writes and its columns' defaults, and which the load doesn't adopt (see [`adopts`]), as a table SQLLoad didn't create is never swapped.
    pub(crate) fn rebuilds(&self, carries_all: bool) -> bool {
        let writes = |name: &str| {
            (self.table.schema.write_columns.iter())
                .any(|column| column.name.eq_ignore_ascii_case(name))
        };
        carries_all
            && self.rebuild.is_none()
            && self.children.is_none()
            && matches!(self.table.mode, WriteMode::Merge { .. })
            && (self.table.live.as_deref().unwrap_or_default().iter())
                .all(|column| writes(&column.name))
            && !adopts(&self.table.spec, self.table.live.as_deref())
    }

    /// Create the table the merge's commits go into from now on, beside the table, from its own definition (its columns, defaults and constraints), to be swapped in with its indexes and comments at the end of the load ([`Self::copy_kept_rows`] first). Its row group checks start afresh.
    async fn start_merge_rebuild(&mut self) -> Result<(), LoaderError> {
        let spec = &self.table.spec;
        let Some(shape) = table_shape(&self.destination, &spec.destination).await? else {
            return Err(LoaderError::Invalid(format!(
                "{}: the merge would rebuild the table beside itself, as DuckDB can't update its rows in place within its memory share, but the table's definition can't be read; {REBUILD_FIX}",
                spec.destination.table
            )));
        };
        let adapter = sql_adapter(spec.warehouse);
        let id = staging_id(
            &uuid::Uuid::new_v4().to_string(),
            chrono::Utc::now().naive_utc(),
        );
        let build = adapter.staging_relation_name(&spec.destination, &id);
        let create = adapter.render_create_build_table(
            &build,
            &spec.destination,
            (
                &self.table.schema.write_columns,
                None,
                Some(&shape.definition),
            ),
        );
        execute_ddl(&self.destination, create).await?;
        tracing::info!(table = %spec.destination.table, "DuckDB can't update the merge's rows in place within its memory share: the table is rebuilt beside itself");
        self.pieces.group = None;
        self.rebuild = Some(MergeRebuild {
            build,
            records: Vec::new(),
            restored: [shape.indexes, shape.comments].concat(),
            keeps: true,
            columns: self.table.schema.write_columns.clone(),
        });
        Ok(())
    }

    /// Before a merge rebuilding its table beside itself swaps it in: checkpoint first, so deletes any load committed (a load beside it on the same database too) are vacuumed before a row id is read, as vacuuming them renumbers the rows after them (a checkpoint other transactions keep refusing is left, and [`Self::check_copied`] stops a copy whose row ids moved); then copy into it the table's rows whose key it lacks, which the merge leaves, in pieces of up to [`COPIED_VECTORS`] vectors whose strings one commit holds, each piece's rows found by a query of their keys alone and the build table's last row group checked before it commits (the copied strings counted as this load's), DuckDB checkpointing once the pieces copied as many strings as its share checkpoints at. Every vector is checked first ([`copied_vectors`]), so where one doesn't fit the table stops before anything is copied, and stays as it was.
    pub(in crate::loader) async fn copy_kept_rows(&mut self) -> Result<(), LoaderError> {
        self.stopped()?;
        let Some(build) = (self.rebuild.as_ref())
            .filter(|rebuild| rebuild.keeps)
            .map(|rebuild| rebuild.build.clone())
        else {
            return Ok(());
        };
        let table = self.table.spec.destination.table.clone();
        let (Some(share), Some(query)) = (
            self.writer.memory_share(),
            sql_adapter(self.table.spec.warehouse)
                .render_kept_vectors(&self.kept_request(), &build),
        ) else {
            return Err(LoaderError::Invalid(format!(
                "{table}: the rebuilt table's rows can't be copied without DuckDB's memory share"
            )));
        };
        self.writer.checkpoint(true).await?;
        let text = (single_text(&self.destination, query).await?).unwrap_or_default();
        let (merged, text) = text.split_once(',').unwrap_or_default();
        let merged = (merged.parse::<u64>()).map_err(|error| {
            LoaderError::Invalid(format!("{table}: the rebuilt table's rows: {error}"))
        })?;
        let vectors = copied_vectors(&table, text, &share).map_err(LoaderError::Invalid)?;
        let mut copied = 0;
        for (index, piece) in kept_pieces(&vectors, share.commit_bytes).iter().enumerate() {
            self.stopped()?;
            if let Some(statement) = self.copy_statement((&build, merged), piece).await? {
                let statements = vec!["BEGIN".to_owned(), statement, "COMMIT".to_owned()];
                self.pieces.rows += piece.iter().map(|vector| vector.kept.0).sum::<u64>();
                self.pieces.large += piece.iter().map(|vector| vector.kept.1).sum::<u64>();
                self.execute_checked(statements, (&build, false)).await?;
                crash_point("after-copied-piece");
                self.move_rows(index).await?;
            }
            copied += piece.iter().map(|vector| vector.bytes).sum::<u64>();
            if copied >= share.checkpoint_bytes {
                self.writer.checkpoint(true).await?;
                copied = 0;
            }
        }
        self.check_copied((&build, merged)).await
    }

    /// Before the swap: the table's rows whose key the merged rows of `build` lack must be the rows copied into it, so a row skipped or copied twice (the table's row ids moving between the pieces) stops the table, which stays as it was.
    async fn check_copied(&self, build: (&TableName, u64)) -> Result<(), LoaderError> {
        let adapter = sql_adapter(self.table.spec.warehouse);
        let Some(query) = adapter.render_copy_check(&self.kept_request(), build) else {
            return Ok(());
        };
        let text = (single_text(&self.destination, query).await?).unwrap_or_default();
        match text.split_once(',') {
            Some((kept, copied)) if kept == copied => self.stopped(),
            _ => Err(LoaderError::Invalid(format!(
                "{}: the rebuilt table holds other rows than the merge leaves in the table (kept,copied: {text}), so it isn't swapped in; the table is as it was, and the next load merges again",
                self.table.spec.destination.table
            ))),
        }
    }

    /// In a test build, after the first piece is copied, delete the table's rows `SQLLOAD_TEST_MOVE_ROWS` (a condition on them) chooses and insert them again in their order, so their row ids move past the others', then checkpoint (failing if DuckDB refuses), so a checkpoint that renumbers them does so before the next piece, and log how many rows the table then holds from its row id past its last before the move, their row ids and the table's row groups, for the test to check that the move put them where it means to.
    async fn move_rows(&self, piece: usize) -> Result<(), LoaderError> {
        #[cfg(feature = "container-tests")]
        if let (0, Ok(condition)) = (piece, std::env::var("SQLLOAD_TEST_MOVE_ROWS")) {
            let table = sql_adapter(self.table.spec.warehouse)
                .render_qualified_name(&self.table.spec.destination);
            let end = single_text(
                &self.destination,
                format!("SELECT CAST(coalesce(max(rowid) + 1, 0) AS VARCHAR) FROM {table}"),
            )
            .await?
            .unwrap_or_default();
            let rows = format!("FROM {table} WHERE {condition}");
            let statements = [
                "BEGIN".to_owned(),
                format!(
                    "CREATE TEMPORARY TABLE __sqlload_moved AS SELECT *, rowid AS __sqlload_rowid {rows}"
                ),
                format!("DELETE {rows}"),
                format!(
                    "INSERT INTO {table} SELECT * EXCLUDE (__sqlload_rowid) FROM __sqlload_moved ORDER BY __sqlload_rowid"
                ),
                "DROP TABLE __sqlload_moved".to_owned(),
                "COMMIT".to_owned(),
            ];
            execute(&self.destination, statements.to_vec()).await?;
            execute(&self.destination, vec!["CHECKPOINT".to_owned()]).await?;
            let moved = single_text(
                &self.destination,
                format!(
                    "SELECT count(*) || ' rows at row ids ' || coalesce(min(rowid), -1) || '..' || coalesce(max(rowid), -1) || ' of ' || (SELECT count(DISTINCT row_group_id) FROM pragma_storage_info('{}')) || ' row groups' FROM {table} WHERE rowid >= {end}",
                    table.replace('\'', "''")
                ),
            )
            .await?
            .unwrap_or_default();
            tracing::info!("SQLLOAD_TEST_MOVE_ROWS moved {moved}");
        }
        #[cfg(not(feature = "container-tests"))]
        let _ = piece;
        Ok(())
    }

    /// The statement copying the rows of `piece`'s vectors whose key `build` lacks into it (any of its rows, so a row copied already isn't copied again when its row id moves into a later piece's range): found by their row ids' range when the piece is a run of vectors whose every row it copies, else by the row ids a query of the keys alone lists, against the merged rows of `build`; `None` when there are none.
    async fn copy_statement(
        &self,
        build: (&TableName, u64),
        piece: &[KeptVector],
    ) -> Result<Option<String>, LoaderError> {
        let (Some(first), Some(last)) = (piece.first(), piece.last()) else {
            return Ok(None);
        };
        let rows = (
            first.vector * DUCKDB_VECTOR_ROWS,
            (last.vector + 1) * DUCKDB_VECTOR_ROWS,
        );
        let adapter = sql_adapter(self.table.spec.warehouse);
        let request = self.kept_request();
        let ranged = piece.iter().all(|vector| vector.whole)
            && last.vector - first.vector + 1 == piece.len() as u64;
        let rowids = match (ranged, adapter.render_kept_rowids(&request, build, rows)) {
            (false, Some(query)) => Some(
                single_text(&self.destination, query)
                    .await?
                    .unwrap_or_default(),
            ),
            _ => None,
        };
        if rowids.as_deref() == Some("") {
            return Ok(None);
        }
        let copied_into = (build.0, u64::MAX);
        Ok(adapter.render_copied_rows(&request, copied_into, (rows, rowids.as_deref())))
    }

    /// The table's merge as [`Self::copy_kept_rows`] renders its queries, with the table's columns when the rebuild started.
    fn kept_request(&self) -> WriteStatementsRequest<'_> {
        WriteStatementsRequest {
            table: &self.table.spec.destination,
            columns: (self.rebuild.as_ref())
                .filter(|rebuild| rebuild.keeps)
                .map_or(&self.table.schema.write_columns, |rebuild| &rebuild.columns),
            mode: &self.table.mode,
            hashed: &[],
            carried: None,
            replaces: None,
            layout: &self.table.spec.layout,
            built: None,
            spared_load: None,
        }
    }
}

/// The schema change `statements` to run on the table itself: none while `publisher`'s merge rebuilds it beside itself (see [`Publisher::widen_rebuild`]), so the table stays as it was until the swap.
pub(in crate::loader) fn live_changes(
    publisher: Option<&Publisher>,
    statements: Vec<String>,
) -> Vec<String> {
    match publisher.is_some_and(Publisher::rebuilding) {
        true => Vec::new(),
        false => statements,
    }
}

/// `vectors` in pieces of up to [`COPIED_VECTORS`], each holding no more than `most` bytes of strings, unless one vector alone does.
fn kept_pieces(vectors: &[KeptVector], most: u64) -> Vec<&[KeptVector]> {
    let mut pieces: Vec<&[KeptVector]> = Vec::new();
    let (mut start, mut bytes) = (0, 0u64);
    for (index, vector) in vectors.iter().enumerate() {
        if index > start
            && (index - start >= COPIED_VECTORS || bytes.saturating_add(vector.bytes) > most)
        {
            pieces.push(&vectors[start..index]);
            (start, bytes) = (index, 0);
        }
        bytes = bytes.saturating_add(vector.bytes);
    }
    if start < vectors.len() {
        pieces.push(&vectors[start..]);
    }
    pieces
}

/// `batch` without the metadata a files source's reader gives it (its file, and the columns that file lacked), which only the publisher reads.
pub(crate) fn unmarked(batch: &RecordBatch) -> Result<RecordBatch, LoaderError> {
    let schema = batch.schema();
    let mut metadata = schema.metadata().clone();
    metadata.remove(BATCH_FILE_METADATA_KEY);
    metadata.remove(UNCARRIED_METADATA_KEY);
    let schema = schema.as_ref().clone().with_metadata(metadata);
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(
        std::sync::Arc::new(schema),
        batch.columns().to_vec(),
        &options,
    )
    .map_err(|error| LoaderError::Invalid(error.to_string()))
}

/// The footers of `footers` of `files`.
fn footers_of(footers: &BatchFooters, files: &[DataFile]) -> BatchFooters {
    let keys: BTreeSet<String> = files.iter().map(|data| data.file.store_key()).collect();
    BatchFooters {
        parquet: (footers.parquet.iter())
            .filter(|(key, _)| keys.contains(*key))
            .map(|(key, footer)| (key.clone(), footer.clone()))
            .collect(),
        headers: footers.headers.clone(),
    }
}

/// Whether `data`, whose footer's schema is `schema`, lacks source column `name`: one of its `nulls`, or neither `filled` in nor in the file.
fn lacks(data: &DataFile, schema: &Schema, (name, filled): (&str, &[&str])) -> bool {
    data.nulls.iter().any(|null| null == name)
        || !(filled.contains(&name) || schema.column_with_name(name).is_some())
}

/// Whether `merged` (`name|version`) lists the file `name`.
fn merged_holds(merged: &[String], name: &str) -> bool {
    merged.iter().any(|merged| merged_name(merged) == name)
}
