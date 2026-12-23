use arrow_schema::{DataType, TimeUnit};
use chrono::Timelike;

use crate::adapters::contract::main::bound_parameter::bound_parameter;
use crate::adapters::contract::main::cursor_bound::cursor_bound;
use crate::adapters::contract::main::cursor_from_now::cursor_from_now;
use crate::adapters::contract::main::cursor_text::cursor_text;
use crate::adapters::contract::main::escape_literal::escape_literal;
use crate::adapters::contract::main::newest_by_problem::newest_by_problem;
use crate::adapters::contract::models::BoundParameter;
use crate::adapters::contract::models::CursorQuery;
use crate::adapters::contract::models::MergeDedupe;
use crate::adapters::contract::models::NowShift;
use crate::adapters::contract::models::WriteMode;
use crate::adapters::contract::models::{ChangeApply, ChangeWrite};
use crate::adapters::dispatch::main::dialect::files_destination::files_destination;
use crate::adapters::dispatch::main::dialect::source_binds_text::source_binds_text;
use crate::adapters::dispatch::main::dialect::source_dialect::source_dialect;
use crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter;
use crate::adapters::dispatch::main::route::check_reach::check_reach;
use crate::adapters::dispatch::main::route::direct_blocked::direct_blocked;
use crate::adapters::dispatch::main::route::in_place_refused::in_place_refused;
use crate::adapters::dispatch::main::route::route_warning::route_warning;
use crate::adapters::dispatch::main::route::stage_misses::stage_misses;
use crate::adapters::dispatch::main::route::unload_blocked::unload_blocked;
use crate::adapters::dispatch::main::route::unload_refused::unload_refused;
use crate::adapters::dispatch::main::route::writer_accepts::writer_accepts;
use crate::adapters::dispatch::main::session::layout_drift::layout_drift;
use crate::adapters::dispatch::main::session::live_columns::live_columns;
use crate::adapters::dispatch::main::session::single_text::single_text;
use crate::adapters::dispatch::main::session::write_problems::write_problems;
use crate::adapters::dispatch::models::Destination;
use crate::adapters::files::main::output_problems::output_problems;
use crate::adapters::files::models::{OutputCheck, TablePath};
use crate::adapters::snowflake::models::StageRoute;
use crate::batch_plan::main::file_groups::file_groups;
use crate::batch_plan::main::ignored_batch::ignored_batch;
use crate::batch_plan::main::ignored_concurrency::ignored_concurrency;
use crate::batch_plan::main::ordered_groups::ordered_groups;
use crate::batch_plan::main::split_windows::split_windows;
use crate::batch_plan::models::{FileGroup, WindowSplit};
use crate::bigquery_source::constants::BIGQUERY_SOURCE;
use crate::bigquery_source::main::select_problem::select_problem;
use crate::cdc::constants::{CDC_PARTITION_PROBLEM, CDC_RELOAD_PROBLEM, PLAIN_JSON_TYPE};
use crate::cdc::main::metadata_read_columns::metadata_read_columns;
use crate::column_types::main::is_variant::is_variant;
use crate::column_types::models::ColumnType;
use crate::column_types::models::Warehouse;
use crate::databricks_source::constants::DATABRICKS_SOURCE;
use crate::files_source::constants::SOURCE_ROW_COLUMN;
use crate::files_source::models::FilesRead;
use crate::files_source::models::{Compression, SourceFormat};
use crate::kept_tables::main::adopts::adopts;
use crate::kept_tables::main::briefly_locked::briefly_locked;
use crate::kept_tables::main::owner_refusal::owner_checked;
use crate::kept_tables::main::write_refusal::write_refusal;
use crate::load_naming::main::is_load_column::is_load_column;
use crate::loader::_helpers::destination::checked_encoding;
use crate::loader::_helpers::destination::truncated_nanoseconds;
use crate::loader::_helpers::destination::{
    checks_candidate, copy_warning, hmac_warnings, in_place_refusal, load_stage, not_in_place,
    unroutable,
};
use crate::loader::_helpers::python::list_choices;
use crate::loader::_helpers::python::live_child_tables;
use crate::loader::_helpers::python::python_problems;
use crate::loader::_helpers::python::with_live_children;
use crate::loader::_helpers::python::with_live_columns;
use crate::loader::_helpers::render::up_to_date;
use crate::loader::_helpers::resolve::display_name;
use crate::loader::_helpers::resolve::ranged_table;
use crate::loader::_helpers::run_log::with_transform_version;
use crate::loader::_helpers::sources::plan_files;
use crate::loader::_helpers::sources::{FilesPlanRequest, LoadedSource, with_live_types};
use crate::loader::_helpers::sources::{column_fix, cursorless_fix};
use crate::loader::_helpers::specs::{
    cursorless_rows, files_read_columns, inclusive_append_warning,
};
use crate::loader::constants::FILES_MISSING_COLUMN;
use crate::loader::constants::FILES_TARGET_IN_PLACE;
use crate::loader::constants::RANGE_NEEDS_CURSOR;
use crate::loader::errors::LoaderError;
use crate::loader::main::_files_schema::files_schema;
use crate::loader::main::_logged_plan::with_run_log;
use crate::loader::main::_plan_files::plan_files_table;
use crate::loader::models::CommitRule;
use crate::loader::models::CursorBinding;
use crate::loader::models::CursorSpec;
use crate::loader::models::PlanOptions;
use crate::loader::models::ReadWindow;
use crate::loader::models::ReplannedColumns;
use crate::loader::models::SourceEnd;
use crate::loader::models::TablePlan;
use crate::loader::models::TableSpec;
use crate::loader::models::WholeReason;
use crate::loader::models::{ProjectPlan, SkippedTable, TableLayout};
use crate::loader::models::{WarehouseRoute, WarehouseSource};
use crate::postgres_source::main::plan_read::plan_read;
use crate::postgres_source::models::SourceTable;
use crate::postgres_source::models::{PgType, ReadColumn};
use crate::project::models::BatchStep;
use crate::project::models::MaskMethod;
use crate::project::models::WriteStrategy;
use crate::project::models::{NullCursor, OnDuplicateKeys, OnOverlappingFiles};
use crate::publish_checks::main::check_column_problems::check_column_problems;
use crate::routing::main::plan_route::plan_route;
use crate::routing::models::FileFormat;
use crate::routing::models::FileSet;
use crate::routing::models::ReaderOffer;
use crate::routing::models::Store;
use crate::routing::models::{Route, RouteOverrides};
use crate::row_batches::models::Unnest;
use crate::schema_plan::constants::{CDC_PREFIX, CDC_UNCHANGED_COLUMN, MERGE_ROW_COLUMN};
use crate::schema_plan::main::metadata_columns::metadata_columns;
use crate::schema_plan::main::missing_columns_warnings::missing_columns_warnings;
use crate::schema_plan::main::narrowed_route_problem::narrowed_route_problem;
use crate::schema_plan::main::plan_schema::plan_schema;
use crate::schema_plan::main::reload_key_problem::reload_key_problem;
use crate::schema_plan::models::Blocked;
use crate::schema_plan::models::ColumnChange;
use crate::schema_plan::models::ColumnOrigin;
use crate::schema_plan::models::DesiredColumn;
use crate::schema_plan::models::LiveColumn;
use crate::schema_plan::models::SchemaPlan;
use crate::schema_plan::models::SchemaRules;
use crate::schema_plan::models::TableAction;
use crate::snowflake_source::main::read_columns::read_columns as unload_read_columns;
use crate::store_paths::models::StoreKind;

/// The source table without its excluded columns.
pub(crate) fn selected_columns(spec: &TableSpec) -> SourceTable {
    let mut table = spec.source_table.clone();
    table.columns.retain(|column| {
        !spec
            .excluded_columns
            .iter()
            .any(|(excluded, _)| *excluded == column.name)
    });
    table
}

/// The columns the table should have: the read columns (pinned, parsed, typed by the source, or inferred: from sampled values for Python tables and JSON, NDJSON and CSV files, whose partition columns are declared, and for a Google Sheets table's integers, whose cells give them no declared width, and from the query of a table a caller's session reads by `sql`, such as a model's rows; a files source reads its constant columns itself), then the constant columns the source does not read, then the metadata columns.
pub(crate) fn desired_columns(spec: &TableSpec, read: &[ReadColumn]) -> Vec<DesiredColumn> {
    let sampled = spec.python.is_some()
        || spec
            .files
            .as_ref()
            .is_some_and(|files| files.encoding.format != SourceFormat::Parquet);
    let sheet_int = |column: &ReadColumn| spec.sheet.is_some() && column.output == ColumnType::Int;
    let queried = spec
        .warehouse_source
        .as_ref()
        .is_some_and(|source| source.session && source.sql.is_some());
    let partition = |name: &str| {
        spec.files.as_ref().is_some_and(|files| {
            files
                .partition_types
                .iter()
                .any(|(column, _)| column == spec.source_table.spelling(name))
        })
    };
    let mut desired: Vec<DesiredColumn> = read
        .iter()
        .map(|column| DesiredColumn {
            name: column.name.clone(),
            column_type: spec.loaded_type(
                &column.name,
                match spec.parses.get(&column.name) {
                    Some(parse) => parse.kind.column_type(),
                    None => column.output.clone(),
                },
            ),
            origin: match (
                column.name == SOURCE_ROW_COLUMN,
                spec.pinned.contains_key(&column.name) || spec.parses.contains_key(&column.name),
            ) {
                (true, _) => ColumnOrigin::Metadata,
                (false, true) => ColumnOrigin::Pinned,
                (false, false) if queried => ColumnOrigin::Queried,
                (false, false) if sampled && !partition(&column.name) => ColumnOrigin::Inferred,
                (false, false) if sheet_int(column) => ColumnOrigin::Inferred,
                (false, false) => ColumnOrigin::Source,
            },
        })
        .collect();
    let choices = list_choices(spec);
    desired.retain(|column| !spec.unnest.takes(&column.name, &choices));
    desired.extend(
        added_constants(spec, read).map(|(name, column_type, _)| DesiredColumn {
            name: name.clone(),
            column_type: column_type.clone(),
            origin: ColumnOrigin::Constant,
        }),
    );
    let merged = spec
        .cdc
        .as_ref()
        .is_some_and(|cdc| cdc.apply != ChangeApply::Changelog);
    desired.retain(|column| !(merged && column.name == CDC_UNCHANGED_COLUMN));
    for column in desired
        .iter_mut()
        .filter(|column| is_load_column(spec.compat, &column.name))
    {
        column.origin = ColumnOrigin::Metadata;
    }
    desired.extend(metadata_columns(
        spec.compat,
        (spec.row_id, spec.soft_deletes()),
    ));
    desired
}

/// The table's `constant_columns` the source does not read, which the load adds to every batch: all of them, except a files source's, whose reader fills them.
pub(crate) fn added_constants<'a>(
    spec: &'a TableSpec,
    read: &'a [ReadColumn],
) -> impl Iterator<Item = &'a (String, ColumnType, String)> {
    spec.constants
        .iter()
        .filter(|(name, _, _)| !is_read(read, name))
}

/// Whether the source reads a column `name`.
fn is_read(read: &[ReadColumn], name: &str) -> bool {
    read.iter().any(|column| column.name == name)
}

/// A schema plan that stops the table for `reasons`.
pub(crate) fn blocked_plan(reasons: Vec<String>) -> SchemaPlan {
    SchemaPlan {
        action: TableAction::Unchanged,
        write_columns: Vec::new(),
        narrowed: Vec::new(),
        warnings: Vec::new(),
        blocked: Some(Blocked {
            reasons,
            fix_flag: None,
        }),
    }
}

/// `plan` with the declared columns its files table's sampled files lack as its spec's `missing_columns`, each a warning as it loads as NULL; under `on_schema_change = "fail"` the table is blocked instead. A table blocked already, and any other, is returned as it is.
fn with_missing_columns(mut plan: TablePlan) -> TablePlan {
    let unsampled = match &plan.spec.files {
        Some(files) if !files.unsampled.is_empty() && plan.schema.blocked.is_none() => {
            files.unsampled.clone()
        }
        _ => return plan,
    };
    match missing_columns_warnings(&unsampled, FILES_MISSING_COLUMN, plan.spec.on_schema_change) {
        Ok(warnings) => {
            plan.schema.warnings.extend(warnings);
            plan.spec.missing_columns = unsampled;
        }
        Err(problem) => plan.schema = blocked_plan(vec![problem]),
    }
    plan
}

/// A table that cannot load, for `reasons`.
pub(crate) fn blocked_table(spec: &TableSpec, reasons: Vec<String>) -> TablePlan {
    TablePlan {
        spec: spec.clone(),
        read_columns: Vec::new(),
        live: None,
        schema: blocked_plan(reasons),
        mode: WriteMode::Append,
        source_filter: None,
        source_parameters: Vec::new(),
        cursor_note: None,
        window: None,
        route: None,
        files: None,
        output: None,
        exists: false,
        logged: None,
        commits: CommitRule::Whole(WholeReason::Blocked),
        stage: None,
        planned_stage: None,
        fetch_memory: None,
    }
}

/// One table's plan against its live destination table; a Python table's live columns count as its source's, since it has no catalog, and a files table's declared columns its sampled files lack follow `on_schema_change`. A setting naming no column blocks the table after its live table is read, so a table that exists still counts as existing for `new_tables` and the first-load check.
pub(crate) async fn plan_table(
    spec: &TableSpec,
    destination: &Destination,
    options: &PlanOptions,
) -> Result<TablePlan, LoaderError> {
    let problems = python_problems(spec);
    if !problems.is_empty() {
        return Ok(blocked_table(spec, problems));
    }
    let children = match spec.unnest {
        Unnest::All => live_child_tables(destination, spec).await?,
        _ => Vec::new(),
    };
    let spec = &with_live_children(spec, &children);
    let plan = plan_table_once(spec, destination, options).await?;
    let augmented = with_live_columns(spec, plan.live.as_deref())
        .or_else(|| with_live_types(spec, plan.live.as_deref()));
    let mut plan = match augmented {
        Some(augmented) => plan_table_once(&augmented, destination, options).await?,
        None => plan,
    };
    if !spec.setting_problems.is_empty() {
        plan.schema = blocked_plan(spec.setting_problems.clone());
        return Ok(plan);
    }
    plan.schema.warnings.extend(ignored_batch(&plan));
    plan.schema.warnings.extend(ignored_concurrency(&plan));
    let plan = with_run_log(plan, destination, options.reload || options.ranged()).await?;
    let plan = with_transform_version(plan, destination).await?;
    Ok(with_missing_columns(plan))
}

/// Why the plan cannot write `spec` as `schema` plans it, when nothing blocked it first: its `cursor_column`, when `unwritten_cursor` names it, or a `newest_by` column is not among the columns written, or has no order. A Python table's columns are known only once it yields, so its `newest_by` is not checked here.
fn unwritten_column(
    spec: &TableSpec,
    schema: &SchemaPlan,
    unwritten_cursor: Option<&str>,
) -> Option<String> {
    if schema.blocked.is_some() {
        return None;
    }
    if let Some(name) = unwritten_cursor {
        return Some(format!(
            "cursor_column {name} is not written to the table (excluded, not in the enforced contract, or ignored by on_schema_change)"
        ));
    }
    if let Some(key) = spec
        .replace_key
        .iter()
        .filter(|_| spec.python.is_none())
        .find(|key| !writes(schema, key))
    {
        return Some(format!(
            "replace_key column {key} is not a column of the table (not in the source, excluded, not in the enforced contract, or ignored by on_schema_change). Fix: name a column the table loads in replace_key, such as the version column every row holds"
        ));
    }
    let columns = spec.newest_by.iter().filter(|_| spec.python.is_none());
    let adapter = sql_adapter(spec.warehouse);
    columns
        .filter_map(|name| newest_by_problem(adapter, &schema.write_columns, name))
        .next()
}

/// A table's columns and schema plan once more during its load, when its source shows new columns; nothing else about its plan is read or checked again. `known` is the live columns when they are known to be current (a Python table's first batch, just after plan); otherwise one read of them, except that a files target has no SQL to read them with and keeps `stale`, what plan saw.
pub(crate) async fn replan_columns(
    spec: &TableSpec,
    (destination, stale): (&Destination, Option<&[LiveColumn]>),
    known: Option<Option<&[LiveColumn]>>,
    options: &PlanOptions,
) -> Result<ReplannedColumns, LoaderError> {
    let live = match (known, destination) {
        (Some(known), _) => known.map(<[LiveColumn]>::to_vec),
        (None, destination) if files_destination(destination).is_some() => {
            stale.map(<[LiveColumn]>::to_vec)
        }
        (None, _) => live_columns(destination, &spec.destination).await?,
    };
    let spec = with_live_columns(spec, live.as_deref())
        .or_else(|| with_live_types(spec, live.as_deref()))
        .unwrap_or_else(|| spec.clone());
    let read = read_columns(&spec).map_err(|problems| LoaderError::Invalid(problems.join("; ")))?;
    let desired = desired_columns(&spec, &read);
    let schema = match files_destination(destination) {
        Some(_) => files_schema(&spec, &desired, live.as_deref(), options),
        None => {
            let rules = SchemaRules {
                warehouse: spec.warehouse,
                contract: spec.contract,
                on_schema_change: spec.on_schema_change,
                auto_widen: spec.auto_widen,
                infer_types: spec.infer_types,
                type_change_rebuild: spec.type_change_rebuild,
                rebuild_allowed: options.rebuild_allowed,
                compat: spec.compat,
                cdc: spec.cdc.is_some(),
                keep_existing: spec.keep_existing_tables,
                native_pins: reads_native_pins(&spec),
            };
            let rebuilds = rebuilds_on_reload(&spec, options);
            let compared = live.as_deref().filter(|_| !rebuilds);
            let mut schema = plan_schema(&desired, compared, rules);
            if rebuilds && live.is_some() {
                schema.action = TableAction::Recreate;
            }
            schema
        }
    };
    let schema = owner_checked(&spec, (destination, live.as_deref()), schema).await?;
    if let Some(blocked) = &schema.blocked {
        let what = match spec.python {
            Some(_) => "the yielded data does",
            None => "the files' new columns do",
        };
        return Err(LoaderError::Invalid(format!(
            "{what} not fit the table: {}",
            blocked.message()
        )));
    }
    Ok(ReplannedColumns {
        spec,
        read_columns: read,
        live,
        schema,
    })
}

/// Whether [`read_columns`] reads a column as a `native("...")` pin: tables read by name (files, Python and sheets) take any pin, while a warehouse or Postgres source reads only portable types.
pub(crate) fn reads_native_pins(spec: &TableSpec) -> bool {
    spec.files.is_some()
        || spec.python.is_some()
        || (spec.warehouse_source.is_none() && spec.sheet.is_some())
}

/// How a table's columns are read: by name (files and Python tables, whose batches carry the names) or by Postgres expression.
pub(crate) fn read_columns(spec: &TableSpec) -> Result<Vec<ReadColumn>, Vec<String>> {
    let system = |name: &str| {
        let source = spec.warehouse_source.as_ref();
        source.is_some_and(|source| source.system == name)
    };
    match (&spec.files, &spec.python) {
        (Some(_), _) | (_, Some(_)) => files_read_columns(spec),
        (None, None) if system(BIGQUERY_SOURCE) => {
            crate::bigquery_source::main::read_columns::read_columns(
                &selected_columns(spec),
                &spec.pinned,
            )
        }
        (None, None) if system(DATABRICKS_SOURCE) => {
            crate::databricks_source::main::read_columns::read_columns(
                &selected_columns(spec),
                &spec.pinned,
            )
        }
        (None, None)
            if system(crate::duckdb_source::constants::DUCKDB_SOURCE)
                || system(crate::duckdb_source::constants::MOTHERDUCK_SOURCE) =>
        {
            crate::duckdb_source::main::read_columns::read_columns(
                &selected_columns(spec),
                &spec.pinned,
            )
        }
        (None, None) if system(crate::loader::constants::SNOWFLAKE_SOURCE) => {
            unload_read_columns(&selected_columns(spec), &spec.pinned)
        }
        #[cfg(feature = "odbc")]
        (None, None)
            if spec
                .warehouse_source
                .as_ref()
                .is_some_and(|source| matches!(source.route, WarehouseRoute::Query { .. })) =>
        {
            crate::odbc_source::main::read_columns::read_columns(
                &selected_columns(spec),
                &spec.pinned,
            )
        }
        (None, None) if spec.warehouse_source.is_some() => {
            unload_read_columns(&selected_columns(spec), &spec.pinned)
        }
        (None, None) if spec.sheet.is_some() => files_read_columns(spec),
        (None, None) => {
            let selected = selected_columns(spec);
            let mut read = plan_read(&selected, &spec.pinned)?;
            if let Some(cdc) = &spec.cdc {
                let problems = streamed_array_problems(&selected, &read);
                if !problems.is_empty() {
                    return Err(problems);
                }
                read.extend(metadata_read_columns(cdc.apply, 0));
            }
            Ok(read)
        }
    }
}

/// A captured table's read columns: the data columns it writes (its snapshot stages them, its stream is matched to them by name and its snapshot record lists them), the list fields its child tables take, and every change column.
pub(crate) fn captured_read(
    spec: &TableSpec,
    read: Vec<ReadColumn>,
    schema: &SchemaPlan,
) -> Vec<ReadColumn> {
    let written: Vec<&str> = schema
        .write_columns
        .iter()
        .map(|column| column.name.as_str())
        .collect();
    let choices = list_choices(spec);
    read.into_iter()
        .filter(|column| {
            column.name.starts_with(CDC_PREFIX)
                || written.contains(&column.name.as_str())
                || spec.unnest.takes(&column.name, &choices)
        })
        .collect()
}

/// A captured table's write: its changes, applied by its source's `cdc_mode`; any other table keeps `mode`.
pub(crate) fn captured_mode(spec: &TableSpec, mode: WriteMode) -> WriteMode {
    match &spec.cdc {
        Some(cdc) => WriteMode::Changes(ChangeWrite {
            apply: cdc.apply,
            unique_key: spec.unique_key.clone(),
            not_null_keys: spec.not_null_keys.clone(),
            truncated: None,
        }),
        None => mode,
    }
}

/// Why `append` cannot follow this cursor: a date's last day may still gain rows, and reading after it would lose them while reading from it would append that day again; files sources are exempt, since they skip files already loaded rather than reading after the cursor.
pub(crate) fn append_problem(spec: &TableSpec, cursor_type: Option<&ColumnType>) -> Option<String> {
    let cursor = spec.cursor.as_ref()?;
    (spec.strategy == WriteStrategy::Append
        && cursor_type == Some(&ColumnType::Date)
        && spec.files.is_none())
    .then(|| {
        format!(
            "write_strategy = \"append\" cannot follow the date cursor {}: rows added later to its last day would be lost (or, with append_cursor_inclusive = true, the whole day appended again on every run); use delete_insert, which replaces the last day (no key needed), or merge",
            cursor.column
        )
    })
}

/// What `--resnapshot` does to a captured table's source, for `plan`.
pub(crate) fn resnapshot_warning(spec: &TableSpec, options: &PlanOptions) -> Option<String> {
    spec.cdc.as_ref().filter(|_| options.resnapshot).map(|cdc| {
        format!(
            "--resnapshot drops and recreates slot {}, then copies every table of {} again",
            cdc.slot, spec.source_name
        )
    })
}

/// Array and `json` columns of a captured table read as JSON or as `array(T)`: the stream sends them as Postgres text (`{a,b}` for an array, the original spacing and duplicate keys for `json`), which would not load as JSON or would differ from the snapshot's jsonb rows, so they must be pinned to text (`jsonb` streams as the snapshot reads it).
fn streamed_array_problems(table: &SourceTable, read: &[ReadColumn]) -> Vec<String> {
    let mut problems: Vec<String> = Vec::new();
    for column in &table.columns {
        let as_json = read.iter().any(|read| {
            read.name == column.name
                && matches!(read.output, ColumnType::Json | ColumnType::Array(_))
        });
        let streamed_as_text = column.pg_type == PgType::Array
            || (column.pg_type == PgType::Json && column.postgres_type == PLAIN_JSON_TYPE);
        if streamed_as_text && as_json {
            problems.push(format!(
                "{}: kind = \"postgres_cdc\" streams {} values as the source wrote them, which the snapshot normalises as jsonb; pin it with columns = {{ {} = \"text\" }}, or exclude it",
                column.name, column.postgres_type, column.name
            ));
        }
    }
    problems
}

/// `schema` blocked when a column of `spec`'s cursor is not written to the table (a Python table's cursor no row has shown yet, `unseen`, is not checked), or when a coalesced cursor's columns are of different type families.
fn checked_cursor(
    spec: &TableSpec,
    schema: SchemaPlan,
    (desired, unseen): (&[DesiredColumn], bool),
) -> SchemaPlan {
    let unwritten = spec
        .cursor
        .iter()
        .flat_map(CursorSpec::columns)
        .find(|name| !unseen && !writes(&schema, name));
    if let Some(problem) = unwritten_column(spec, &schema, unwritten) {
        return blocked_plan(vec![problem]);
    }
    match coalesce_problem(spec, desired).filter(|_| schema.blocked.is_none()) {
        Some(problem) => blocked_plan(vec![problem]),
        None => schema,
    }
}

/// Whether `schema` writes column `name`, ignoring case.
fn writes(schema: &SchemaPlan, name: &str) -> bool {
    schema
        .write_columns
        .iter()
        .any(|column| column.name.eq_ignore_ascii_case(name))
}

/// Whether the live table has every column of `spec`'s cursor, ignoring case; false without a cursor or a table.
fn has_cursor(spec: &TableSpec, live: Option<&[LiveColumn]>) -> bool {
    let (Some(cursor), Some(live)) = (&spec.cursor, live) else {
        return false;
    };
    cursor.columns().all(|name| lists_column(live, name))
}

/// Whether `live` has column `name`, ignoring case.
fn lists_column(live: &[LiveColumn], name: &str) -> bool {
    live.iter()
        .any(|column| column.name.eq_ignore_ascii_case(name))
}

/// Why a coalesced cursor's columns cannot read as one cursor: they must share a type family (integers, text, dates, wall-clock timestamps or timestamps with a time zone), so their `COALESCE` has the type its bounds and maximum are written in.
fn coalesce_problem(spec: &TableSpec, desired: &[DesiredColumn]) -> Option<String> {
    let cursor = spec
        .cursor
        .as_ref()
        .filter(|cursor| !cursor.coalesce.is_empty())?;
    let family = |column_type: &ColumnType| match column_type {
        ColumnType::SmallInt | ColumnType::Int32 | ColumnType::Int => "integer".to_owned(),
        ColumnType::Text | ColumnType::Varchar(_) => "text".to_owned(),
        other => other.to_string(),
    };
    let mut typed: Vec<(&str, &ColumnType)> = Vec::new();
    for name in cursor.columns() {
        if let Some(column) = desired
            .iter()
            .find(|column| column.name.eq_ignore_ascii_case(name))
        {
            typed.push((name, &column.column_type));
        }
    }
    let first = typed.first()?;
    typed
        .iter()
        .find(|(_, column_type)| family(column_type) != family(first.1))
        .map(|(name, column_type)| {
            format!(
                "cursor_column coalesces {} ({}) and {name} ({column_type}), which are different kinds of value; list columns of one type family (integers, text, dates, timestamps, or timestamps with a time zone), or pin them to one type in columns",
                first.0, first.1
            )
        })
}

/// The read window for a load that filters its own rows, from the window chosen.
pub(crate) fn read_window(spec: &TableSpec, window: &Window) -> Option<ReadWindow> {
    spec.cursor.as_ref().map(|cursor| ReadWindow {
        column: cursor.label(),
        from: window.bounds.0.clone(),
        to: window.bounds.1.clone(),
        inclusive: window.inclusive,
        maximum: window.maximum.clone(),
    })
}

/// `schema` blocked when the table's checks name columns it does not load, or its layout can't be carried by its columns (such as a partition column of the wrong type); a Python table's are checked once its rows show its columns.
fn checked_columns(spec: &TableSpec, schema: SchemaPlan) -> SchemaPlan {
    let loaded: Vec<String> = schema
        .write_columns
        .iter()
        .map(|column| column.name.clone())
        .collect();
    let mut problems = match (&spec.checks, &spec.python, &schema.blocked) {
        (Some(checks), None, None) => check_column_problems(checks, &loaded),
        _ => Vec::new(),
    };
    if schema.blocked.is_none() && spec.python.is_none() {
        problems
            .extend(sql_adapter(spec.warehouse).layout_table_problems(spec, &schema.write_columns));
    }
    match problems.is_empty() {
        true => schema,
        false => blocked_plan(problems),
    }
}

/// `schema` (unless already blocked) with what stops or endangers writing `mode` into the table (`live` its columns, `None` when it doesn't exist): blocked by its problems, with its warnings added; and the table's layout, marked `relayout` where the live table is laid out otherwise, which only a `reload` may change (it rebuilds the table).
async fn checked_writes(
    destination: &Destination,
    spec: &TableSpec,
    (mode, live, reload): (&WriteMode, Option<&[LiveColumn]>, bool),
    mut schema: SchemaPlan,
) -> Result<(SchemaPlan, TableLayout), LoaderError> {
    schema = owner_checked(spec, (destination, live), schema).await?;
    if schema.blocked.is_some() {
        return Ok((schema, spec.layout.clone()));
    }
    let exists = live.is_some();
    let variants = !spec.variants.is_empty()
        || (spec.variant_json && spec.python.is_some())
        || schema
            .write_columns
            .iter()
            .any(|column| is_variant(&column.column_type));
    let (mut problems, warnings) =
        write_problems(destination, &spec.destination, (mode, exists, variants)).await?;
    schema.warnings.extend(warnings);
    let (drift, relaid) =
        layout_drift(destination, spec, (exists, reload, adopts(spec, live))).await?;
    problems.extend(drift);
    let layout = TableLayout {
        relayout: relaid.is_some(),
        ..spec.layout.clone()
    };
    schema.warnings.extend(relaid);
    Ok(match problems.is_empty() {
        true => (schema, layout),
        false => (blocked_plan(problems), spec.layout.clone()),
    })
}

async fn plan_table_once(
    spec: &TableSpec,
    destination: &Destination,
    options: &PlanOptions,
) -> Result<TablePlan, LoaderError> {
    if let Some(files) = files_destination(destination) {
        return plan_files_table(spec, files, options).await;
    }
    let live = live_columns(destination, &spec.destination).await?;
    if let Some(refusal) = write_refusal(spec, live.as_deref(), options) {
        return Ok(TablePlan {
            exists: live.is_some(),
            live,
            ..blocked_table(spec, vec![refusal])
        });
    }
    let read_columns = match read_columns(spec) {
        Ok(read) => read,
        Err(problems) => {
            return Ok(TablePlan {
                spec: spec.clone(),
                read_columns: Vec::new(),
                exists: live.is_some(),
                live,
                schema: blocked_plan(problems),
                mode: WriteMode::Append,
                source_filter: None,
                source_parameters: Vec::new(),
                cursor_note: None,
                window: None,
                route: None,
                files: None,
                output: None,
                logged: None,
                commits: CommitRule::Whole(WholeReason::Blocked),
                stage: None,
                planned_stage: None,
                fetch_memory: None,
            });
        }
    };
    let desired = desired_columns(spec, &read_columns);
    let rules = SchemaRules {
        warehouse: spec.warehouse,
        contract: spec.contract,
        on_schema_change: spec.on_schema_change,
        auto_widen: spec.auto_widen,
        infer_types: spec.infer_types,
        type_change_rebuild: spec.type_change_rebuild,
        rebuild_allowed: options.rebuild_allowed,
        compat: spec.compat,
        cdc: spec.cdc.is_some(),
        keep_existing: spec.keep_existing_tables,
        native_pins: reads_native_pins(spec),
    };
    let rebuilds = rebuilds_on_reload(spec, options);
    let compared = live.as_deref().filter(|_| !rebuilds);
    let mut schema = plan_schema(&desired, compared, rules);
    if let Some(live) = live.as_deref().filter(|_| rebuilds) {
        schema = match reload_key_problem(spec.warehouse, live, &desired) {
            Some(problem) => blocked_plan(vec![problem]),
            None => SchemaPlan {
                action: TableAction::Recreate,
                ..schema
            },
        };
    }
    let read_columns = match spec.cdc {
        Some(_) => captured_read(spec, read_columns, &schema),
        None => read_columns,
    };
    let cursor_type = spec.cursor.as_ref().and_then(|cursor| {
        desired
            .iter()
            .find(|column| column.name.eq_ignore_ascii_case(&cursor.column))
            .map(|column| &column.column_type)
    });
    let unseen_python_cursor =
        spec.python.is_some() && spec.cursor.is_some() && cursor_type.is_none();
    let cursor_type = match unseen_python_cursor {
        true => Some(&ColumnType::Text),
        false => cursor_type,
    };
    let cursor_name = spec.cursor.as_ref().map(|cursor| cursor.column.as_str());
    let (ranged, mut schema) = ranged_table(
        options,
        spec,
        cursor_type.filter(|_| !unseen_python_cursor),
        checked_cursor(spec, schema, (&desired, unseen_python_cursor)),
    );
    let options = &ranged;
    let cursor_in_table = has_cursor(spec, live.as_deref());
    let cursor_expression = source_cursor(spec, &read_columns, cursor_type);
    let lacks_cursor =
        live.is_some() && cursor_name.is_some() && !cursor_in_table && !options.reload;
    let restart_duplicates = match spec.strategy {
        WriteStrategy::Append => true,
        WriteStrategy::DeleteInsert => options.end_cursor.is_some(),
        WriteStrategy::Merge | WriteStrategy::Replace => false,
    };
    if let Some(name) =
        cursor_name.filter(|_| lacks_cursor && restart_duplicates && schema.blocked.is_none())
    {
        schema = blocked_plan(vec![format!(
            "the table has no {name} column yet, so this load would read every row again and duplicate the rows already there; {}",
            column_fix(spec, live.as_deref(), false)
        )]);
    }
    let rows_stop = match lacks_cursor && schema.blocked.is_none() {
        true => cursorless_rows(spec, options, (destination, live.as_deref())).await?,
        false => None,
    };
    let stop = rows_stop.or_else(|| append_problem(spec, cursor_type));
    if let Some(problem) = stop.filter(|_| schema.blocked.is_none()) {
        schema = blocked_plan(vec![problem]);
    }
    schema.warnings.extend(inclusive_append_warning(spec));
    let request = WindowRequest {
        spec,
        destination,
        table_exists: cursor_in_table,
        cursor_type,
        cursor_expression: cursor_expression.as_deref(),
        options,
        cursorless_fix: &cursorless_fix(spec, live.as_deref()),
    };
    let window = match schema.blocked {
        Some(_) => Ok(None),
        None => cursor_window(&request).await?.map(Some),
    };
    let read = match &window {
        Ok(Some(window)) => read_window(spec, window),
        _ => None,
    };
    let ((source_filter, source_parameters), bounds, mode, cursor_note) = match window {
        Ok(Some(window)) => (
            (window.filter, window.parameters),
            window.bounds,
            window.mode,
            window.note,
        ),
        Ok(None) => ((None, Vec::new()), (None, None), WriteMode::Append, None),
        Err(problem) => {
            schema = blocked_plan(vec![problem]);
            ((None, Vec::new()), (None, None), WriteMode::Append, None)
        }
    };
    let written: Vec<String> = schema
        .write_columns
        .iter()
        .map(|column| column.name.clone())
        .collect();
    let files = match (&spec.files, &schema.blocked) {
        (Some(files), None) => {
            let request = FilesPlanRequest {
                spec,
                files,
                loaded: LoadedSource::Query(destination),
                live: live.as_deref(),
                read_columns: &read_columns,
                written: &written,
                bounds: (bounds.0.as_deref(), bounds.1.as_deref()),
                options,
            };
            match plan_files(&request).await? {
                Ok(read) => Some(read),
                Err(problem) => {
                    schema = blocked_plan(vec![problem]);
                    None
                }
            }
        }
        _ => None,
    };
    let source_filter = source_filter.filter(|_| spec.files.is_none());
    schema.warnings.extend(resnapshot_warning(spec, options));
    let mode = captured_mode(spec, mode);
    let exists = live.is_some();
    let schema = checked_columns(spec, schema);
    let (mut schema, layout) = checked_writes(
        destination,
        spec,
        (&mode, live.as_deref(), options.reload),
        schema,
    )
    .await?;
    let chosen = match &schema.blocked {
        None => {
            let direct_append = mode == WriteMode::Append && !spec.logged;
            match load_stage(spec, files.as_ref(), destination, (exists, direct_append)).await {
                Ok(chosen) => chosen,
                Err(problem) => {
                    schema = blocked_plan(vec![problem]);
                    None
                }
            }
        }
        Some(_) => None,
    };
    let (stage, planned_stage) = chosen.unzip();
    let planned_stage = planned_stage.flatten();
    schema
        .warnings
        .extend(route_warning(stage.as_ref()).map(str::to_owned));
    schema
        .warnings
        .extend(hmac_warnings(spec, stage.as_ref(), destination));
    schema
        .warnings
        .extend(truncated_nanoseconds(spec, live.as_deref()));
    let route = match schema.blocked {
        Some(_) => None,
        None => match table_route(
            spec,
            (files.as_ref(), &schema.narrowed),
            stage.as_ref(),
            destination,
        )
        .await
        .and_then(|route| in_place_refusal(spec, &route).map_or(Ok(route), Err))
        {
            Ok(route) => Some(route),
            Err(problem) => {
                schema = blocked_plan(vec![problem]);
                None
            }
        },
    };
    schema.warnings.extend(copy_warning(route.as_ref()));
    let commits = commit_rule(&CommitRequest {
        spec,
        window: read.as_ref(),
        cursor_type,
        read_columns: &read_columns,
        files: files.as_ref(),
        mode: &mode,
        write_columns: &schema.write_columns,
    });
    let commits = match commits {
        Ok(commits) => commits,
        Err(problem) => {
            if schema.blocked.is_none() {
                schema = blocked_plan(vec![problem]);
            }
            CommitRule::Whole(WholeReason::Blocked)
        }
    };
    Ok(TablePlan {
        spec: TableSpec {
            layout,
            ..spec.clone()
        },
        read_columns,
        live,
        schema,
        mode,
        source_filter,
        source_parameters,
        cursor_note,
        window: read,
        route,
        files,
        output: None,
        exists,
        logged: None,
        commits,
        stage,
        planned_stage,
        fetch_memory: None,
    })
}

/// The schema changes the load made, one line each, as `apply` would print them.
pub(crate) fn change_lines(table: &TablePlan) -> Vec<String> {
    let name = sql_adapter(table.spec.warehouse).render_display_name(&table.spec.destination);
    match &table.schema.action {
        TableAction::Create => vec![format!(
            "created  {name}  {} columns",
            table.schema.write_columns.len()
        )],
        TableAction::Alter(changes) => changes
            .iter()
            .map(|change| format!("altered  {name}  {change}"))
            .collect(),
        TableAction::Recreate | TableAction::Unchanged => Vec::new(),
    }
}

/// The statements that bring the table's schema in line with its plan, a created or rebuilt table getting its description as its comment; `None` when there is nothing to run: unchanged, rebuilt by the load itself, or a files target.
pub(crate) fn schema_statements(table: &TablePlan) -> Option<Vec<String>> {
    let spec = &table.spec;
    let warehouse = spec.warehouse;
    if table.output.is_some() {
        return None;
    }
    match &table.schema.action {
        TableAction::Unchanged | TableAction::Recreate => None,
        TableAction::Create => {
            let adapter = sql_adapter(warehouse);
            let mut statements = vec![
                adapter.render_create_schema(&spec.destination),
                adapter.render_create_loaded_table(spec, &table.schema.write_columns),
            ];
            if spec.strategy == WriteStrategy::Merge {
                let merges = write_mode(spec, false, None, None);
                statements.extend(adapter.render_key_index(&spec.destination, &merges));
            }
            statements.extend(adapter.render_table_comment(&spec.destination, &spec.description));
            Some(statements)
        }
        TableAction::Alter(changes) => {
            let live = table.live.as_deref().unwrap_or_default();
            let adapter = sql_adapter(warehouse);
            let mut statements =
                adapter.render_change_columns(&spec.destination, changes, live, &spec.layout);
            if changes
                .iter()
                .any(|change| matches!(change, ColumnChange::Rebuild { .. }))
            {
                statements
                    .extend(adapter.render_table_comment(&spec.destination, &spec.description));
            }
            Some(briefly_locked(table, statements))
        }
    }
}

/// Why SQLLoad reads a `--reload`'s files itself when some come from `after_load`'s `move_to` folder: a destination reading the files addresses each by the source's folder and its key, which would read `done/a.parquet` as `drop/a.parquet`.
pub(crate) fn archived_reason(spec: &TableSpec, read: Option<&FilesRead>) -> Option<String> {
    let archive = spec.files.as_ref()?.archive.as_ref()?;
    read?
        .files
        .iter()
        .any(|data| data.file.path.as_ref().starts_with(&archive.prefix))
        .then(|| format!("--reload also reads the files after_load moved to {archive}"))
}

/// What a table's source offers: rows as Arrow, plus the files themselves for a files source, with why the destination must not read them itself.
pub(crate) fn reader_offer(
    spec: &TableSpec,
    read: Option<&FilesRead>,
    stage: Option<&StageRoute>,
) -> ReaderOffer {
    let existing_files = spec.files.as_ref().map(|files| FileSet {
        store: match files.location.store {
            StoreKind::S3 { .. } | StoreKind::Gcs { .. } | StoreKind::Sftp { .. } => {
                Store::ObjectStore(files.location.to_string())
            }
            StoreKind::Filesystem { .. } => Store::Local(files.location.to_string()),
        },
        format: match files.encoding.format {
            SourceFormat::Parquet => FileFormat::Parquet,
            SourceFormat::Ndjson | SourceFormat::Json => FileFormat::Json,
            SourceFormat::Csv => FileFormat::Csv,
            SourceFormat::Xlsx => FileFormat::Xlsx,
            SourceFormat::Xml => FileFormat::Xml,
        },
    });
    let direct_blocked = read.and_then(|read| direct_blocked(spec, read, stage));
    let hmac: Vec<&str> = spec
        .masked
        .columns
        .iter()
        .filter(|(_, method)| **method == MaskMethod::Hmac)
        .map(|(name, _)| name.as_str())
        .collect();
    let flattens = spec
        .files
        .as_ref()
        .is_some_and(|files| !files.table.objects.is_empty());
    let nesting = match (spec.unnest == Unnest::None, spec.row_id, flattens) {
        (false, _, _) => Some("the table unnests lists into child tables, which SQLLoad writes"),
        (true, true, _) => Some("the table gives each row an id, which SQLLoad makes"),
        (true, false, true) => Some("the table flattens objects into columns, which SQLLoad does"),
        (true, false, false) => None,
    };
    let checks = spec.checks.as_ref().filter(|_| !checks_candidate(spec));
    let needs_loader = match (hmac.is_empty(), spec.test_loader_route, checks) {
        (false, _, _) => Some(format!(
            "{} masked with hmac, whose key must never appear in SQL",
            hmac.join(", ")
        )),
        (true, true, _) => Some("the table sets test_loader_route (tests only)".to_owned()),
        (true, false, Some(_)) => {
            Some("the table has checks, which run on the rows SQLLoad stages".to_owned())
        }
        (true, false, None) if nesting.is_some() => nesting.map(str::to_owned),
        (true, false, None) => spec.files.as_ref().and_then(|files| {
            match (
                &files.location.store,
                files.encoding.format,
                files.encoding.compression,
            ) {
                (StoreKind::Sftp { .. }, _, _) => {
                    Some("no destination reads files over SFTP itself".to_owned())
                }
                (_, _, Compression::Zip) => {
                    Some("no destination reads ZIP archives' members itself".to_owned())
                }
                (_, format @ (SourceFormat::Xlsx | SourceFormat::Xml), _) => {
                    Some(format!("no destination reads {format} files itself"))
                }
                _ => None,
            }
        }),
    }
    .or_else(|| {
        spec.transform
            .as_ref()
            .map(|transform| format!("transform {} runs on each file", transform.function))
    })
    .or_else(|| {
        let parsed: Vec<&str> = spec.parses.keys().map(String::as_str).collect();
        (!parsed.is_empty()).then(|| format!("parse runs on {}", parsed.join(", ")))
    })
    .or_else(|| archived_reason(spec, read))
    .or_else(|| checked_encoding(spec));
    let unload_to: Vec<Store> = match &spec.warehouse_source {
        Some(WarehouseSource {
            route: WarehouseRoute::Unload { store, .. },
            ..
        }) => vec![store.clone()],
        Some(WarehouseSource {
            route: WarehouseRoute::Query { .. },
            ..
        })
        | None => Vec::new(),
    };
    let route = spec.warehouse_source.as_ref().map(|source| &source.route);
    let unselected = match route {
        Some(WarehouseRoute::Query {
            same_connection: true,
        }) => needs_loader
            .clone()
            .or_else(|| {
                (!spec.masked.columns.is_empty()).then(|| "the table masks columns".to_owned())
            })
            .or_else(|| select_problem(&selected_columns(spec), &spec.pinned)),
        _ => None,
    };
    let selected_by_destination = spec.masked.columns.is_empty()
        && matches!(
            route,
            Some(
                WarehouseRoute::Unload {
                    same_connection: true,
                    ..
                } | WarehouseRoute::Query {
                    same_connection: true
                }
            )
        )
        && unselected.is_none();
    let direct_blocked = match unload_to.is_empty() {
        true => direct_blocked.or(unselected),
        false => unload_blocked(
            spec.warehouse,
            (!spec.masked.columns.is_empty(), &spec.source_table.columns),
            route,
            stage,
        ),
    };
    ReaderOffer {
        arrow: unload_to.is_empty(),
        existing_files,
        unload_to,
        estimated_bytes: match u64::try_from(spec.source_table.estimated_bytes) {
            Ok(bytes) => Some(bytes),
            Err(_) => None,
        },
        direct_blocked,
        needs_loader,
        copy_to_internal_stage: spec
            .files
            .as_ref()
            .is_some_and(|files| files.copy_to_internal_stage),
        out_of_reach: spec
            .files
            .as_ref()
            .is_some_and(|files| stage_misses(stage, &files.location)),
        selected_by_destination,
    }
}

/// One commit per file, in the order planned: a files source's merge under `on_duplicate_keys = "fail"`, which refuses a key repeated within one file but not across files, checks each file on its own; and a `delete_insert` by `replace_key` under `on_overlapping_files = "last_wins"` without `_sqlload_source_row`, whose rows of one file a later file of a batch replaces can't be told apart from its other rows by number.
fn one_file_each(count: usize) -> Vec<FileGroup> {
    (0..count)
        .map(|index| FileGroup {
            files: vec![index],
            values: Vec::new(),
        })
        .collect()
}

/// The route a table's data takes into `destination`; `read` is a files table's planned read, and `narrowed` the columns whose values SQLLoad checks against their narrower live columns ([`SchemaPlan::narrowed`](crate::schema_plan::models::SchemaPlan::narrowed)), which SQLLoad must read itself, so the destination neither reads the files nor selects the rows. For files in S3, or an unload to S3, that nothing sends through SQLLoad, it first checks that the destination reaches them (Databricks' external locations, MotherDuck's servers).
pub(crate) async fn table_route(
    spec: &TableSpec,
    (read, narrowed): (Option<&FilesRead>, &[(String, LiveColumn, bool)]),
    stage: Option<&StageRoute>,
    destination: &Destination,
) -> Result<Route, String> {
    let mut reader = reader_offer(spec, read, stage);
    reader.needs_loader = reader.needs_loader.or(narrowed_route_problem(narrowed));
    let refused =
        unload_refused(destination, &reader.unload_to).or_else(|| in_place_refused(destination));
    reader.direct_blocked = reader.direct_blocked.or(refused);
    let in_place = reader.needs_loader.is_none() && reader.direct_blocked.is_none();
    let in_place_only = spec.files.as_ref().is_some_and(|files| files.in_place_only);
    if in_place {
        check_reach(destination, (spec.files.as_ref(), &reader.unload_to), read)
            .await
            .map_err(|problem| not_in_place(in_place_only, problem))?;
    }
    plan_route(
        &reader,
        &writer_accepts(destination, stage),
        RouteOverrides::default(),
    )
    .map_err(|error| unroutable(in_place_only, error))
}

/// What decides one table's read window.
pub(crate) struct WindowRequest<'a> {
    pub(crate) spec: &'a TableSpec,
    pub(crate) destination: &'a Destination,
    pub(crate) table_exists: bool,
    pub(crate) cursor_type: Option<&'a ColumnType>,
    /// The cursor's select expression in the source, which filters compare against.
    pub(crate) cursor_expression: Option<&'a str>,
    pub(crate) options: &'a PlanOptions,
    /// What fixes a table that has rows but no cursor value.
    pub(crate) cursorless_fix: &'a str,
}

/// The source filter, the write mode and a note for `plan`.
pub(crate) struct Window {
    pub(crate) filter: Option<String>,
    /// The values bound to `filter`'s `?` placeholders, in order: an ODBC source's cursor bounds.
    pub(crate) parameters: Vec<BoundParameter>,
    /// The cursor range read: `from <= cursor < to`, each open when `None`.
    pub(crate) bounds: (Option<String>, Option<String>),
    pub(crate) mode: WriteMode,
    pub(crate) note: Option<String>,
    /// Whether the lower bound itself is read.
    pub(crate) inclusive: bool,
    /// The destination's cursor maximum, without lookback, when it was read.
    pub(crate) maximum: Option<String>,
}

/// Whether `--reload` rebuilds `spec`'s table: on every warehouse but one that keeps its tables (Postgres), where it empties and refills the table in place, adding the columns the load needs, as `replace` does.
fn rebuilds_on_reload(spec: &TableSpec, options: &PlanOptions) -> bool {
    options.reload && !sql_adapter(spec.warehouse).keeps_tables()
}

/// The write mode of `spec`'s table: `--reload` rebuilds it, or on a warehouse that keeps its tables empties and refills it in one transaction, except that a files source's merge keeps merging, file by file, into the table it swaps in at the end.
fn write_mode(
    spec: &TableSpec,
    reload: bool,
    from: Option<String>,
    to: Option<String>,
) -> WriteMode {
    let merges_files = spec.files.is_some() && spec.strategy == WriteStrategy::Merge;
    let keeps_tables = sql_adapter(spec.warehouse).keeps_tables();
    match (reload && !merges_files, spec.strategy) {
        (true, _) if keeps_tables => WriteMode::Replace,
        (true, _) => WriteMode::Recreate,
        (false, WriteStrategy::Append) => WriteMode::Append,
        (false, WriteStrategy::Replace) => WriteMode::Replace,
        (false, WriteStrategy::Merge) => WriteMode::Merge {
            unique_key: spec.unique_key.clone(),
            not_null_keys: spec.not_null_keys.clone(),
            dedupe: (spec.on_duplicate_keys == OnDuplicateKeys::Dedupe).then(|| MergeDedupe {
                ordinal: MERGE_ROW_COLUMN.to_owned(),
                newest_by: spec.newest_by.clone(),
            }),
        },
        (false, WriteStrategy::DeleteInsert) => WriteMode::DeleteInsert {
            cursor_column: spec.cursor.as_ref().map(|cursor| cursor.column.clone()),
            from,
            to,
            values: Vec::new(),
            null_cursors: false,
            replace_key: spec.replace_key.clone(),
            not_null_keys: spec.not_null_keys.clone(),
        },
    }
}

/// The source expression of `spec`'s cursor among `read_columns`, as its filter compares it: a coalesced cursor's columns in `COALESCE`, as the destination's maximum reads them; a text cursor bytewise, in code point order, in the source's own dialect (`render_binary_text`), as the destination's maximum is read, whatever collation the source column has; any other cursor, and a source no filter reaches, as it is. `None` when a cursor column is not read.
pub(crate) fn source_cursor(
    spec: &TableSpec,
    read_columns: &[ReadColumn],
    cursor_type: Option<&ColumnType>,
) -> Option<String> {
    let mut expressions: Vec<&str> = Vec::new();
    for name in spec.cursor.as_ref()?.columns() {
        let read = read_columns
            .iter()
            .find(|column| column.name.eq_ignore_ascii_case(name))?;
        expressions.push(read.expression.as_str());
    }
    let coalesced = match expressions.as_slice() {
        [one] => (*one).to_owned(),
        many => format!("COALESCE({})", many.join(", ")),
    };
    let expression = coalesced.as_str();
    let text = matches!(cursor_type, Some(ColumnType::Text | ColumnType::Varchar(_)));
    let dialect = match (text, &spec.warehouse_source) {
        (false, _) => None,
        (true, Some(source)) => source_dialect(source.system),
        (true, None) => {
            (spec.python.is_none() && spec.files.is_none()).then_some(Warehouse::Postgres)
        }
    };
    Some(dialect.map_or_else(
        || expression.to_owned(),
        |dialect| sql_adapter(dialect).render_binary_text(expression),
    ))
}

/// `filter` widened to the rows whose cursor `expression` is NULL too, which no bound selects (`null_cursor = "include"`); no filter stays none, which reads them already.
pub(crate) fn with_null_cursors(filter: Option<String>, expression: &str) -> Option<String> {
    filter.map(|filter| format!("(({filter}) OR {expression} IS NULL)"))
}

/// `column >= 'from' AND column < 'to'`, from the bounds that are set, and the values bound to its `?` placeholders, in order, as literals of the source's `dialect` (Postgres's when `None`): a numeric cursor's plain-number bounds as numbers (`render_cursor_number`), as BigQuery compares a number with no string; a text, date or wall-clock timestamp cursor's bounds as `binding` writes them: by default an ODBC source's as `?` placeholders bound as their type (no literal reads alike everywhere, since some databases read a backslash in a string as an escape, OpenEdge compares no string with a timestamp, and SQL Server's `{ts}` escape is a `datetime` that rounds milliseconds), or as ODBC escapes for a driver that refuses a bound value; a timestamp bound is written with its column's fractional digits when the source describes them and the bound has no more, else with every digit it has, never rounded, since a driver may describe fewer digits than its values hold; any other bound as the dialect's string literal, so a value holding a quote or a backslash stays one string.
pub(crate) fn source_filter(
    column: &str,
    (cursor_type, dialect): (Option<&ColumnType>, Option<Warehouse>),
    (lower, upper): (Option<(&str, &str)>, Option<&str>),
    binding: CursorBinding,
) -> (Option<String>, Vec<BoundParameter>) {
    let adapter = sql_adapter(dialect.unwrap_or(Warehouse::Postgres));
    let mut parameters: Vec<BoundParameter> = Vec::new();
    let mut literal = |value: &str| {
        if let Some(cursor_type) =
            cursor_type.filter(|cursor_type| numeric_cursor(cursor_type) && is_number(value))
        {
            return adapter.render_cursor_number(value, cursor_type);
        }
        let digits = match binding {
            CursorBinding::Literals => return adapter.render_loader_value_literal(value),
            CursorBinding::Parameters(digits) | CursorBinding::Escapes(digits) => digits,
        };
        let parameter = cursor_type
            .and_then(|cursor_type| bound_parameter(value, cursor_type))
            .map(|parameter| with_digits(parameter, digits));
        match (binding, parameter) {
            (CursorBinding::Parameters(_), Some(parameter)) => {
                parameters.push(parameter);
                "?".to_owned()
            }
            (_, Some(parameter)) => escape_literal(&parameter),
            (_, None) => adapter.render_loader_value_literal(value),
        }
    };
    let mut bounds: Vec<String> = Vec::new();
    if let Some((operator, value)) = lower {
        bounds.push(format!("{column} {operator} {}", literal(value)));
    }
    if let Some(value) = upper {
        bounds.push(format!("{column} < {}", literal(value)));
    }
    (
        (!bounds.is_empty()).then(|| bounds.join(" AND ")),
        parameters,
    )
}

/// `parameter` with `digits`, its column's fractional digits, when it is a timestamp with no more digits than that; a finer timestamp keeps every digit, never rounded.
fn with_digits(parameter: BoundParameter, digits: Option<u16>) -> BoundParameter {
    match parameter {
        BoundParameter::Timestamp(time, _) => {
            let unit = |digits: u16| 10u32.pow(9u32.saturating_sub(u32::from(digits)));
            let fits = digits.filter(|digits| time.nanosecond() % unit(*digits) == 0);
            BoundParameter::Timestamp(time, fits)
        }
        other => other,
    }
}

/// How `spec`'s cursor bounds are written into its source filter: on a source that binds them (ODBC), as parameters of the cursor's type, or as ODBC escapes under `cursor_bounds = "literals"` (`escapes` overrides the setting), either with the cursor column's fractional digits; as literals otherwise, and when the cursor column is pinned to a type other than text, which may not be the source column's own (a `varchar` read as a timestamp), so its bounds stay literals the database converts; text binds as text whatever the column, as a literal would convert, without a database reading its backslashes.
pub(crate) fn cursor_binding(spec: &TableSpec, escapes: Option<bool>) -> CursorBinding {
    let Some(cursor) = spec.cursor.as_ref() else {
        return CursorBinding::Literals;
    };
    let pinned_other = spec.pinned.iter().any(|(name, column_type)| {
        cursor.names(name) && !matches!(column_type, ColumnType::Text | ColumnType::Varchar(_))
    });
    let binds = spec
        .warehouse_source
        .as_ref()
        .is_some_and(|source| source_binds_text(source.system));
    let digits = spec
        .source_table
        .columns
        .iter()
        .find(|column| column.name.eq_ignore_ascii_case(&cursor.column))
        .and_then(|column| fraction_digits(&column.postgres_type));
    match (binds && !pinned_other, escapes.unwrap_or(cursor.literals)) {
        (false, _) => CursorBinding::Literals,
        (true, false) => CursorBinding::Parameters(digits),
        (true, true) => CursorBinding::Escapes(digits),
    }
}

/// The fractional digits of a timestamp column an ODBC source describes as `source_type` (its Arrow type): 3 for milliseconds, 6 for microseconds; `None` for seconds, which a driver may report for a column with digits (MySQL's for `DATETIME(3)`), for nanoseconds, which no ODBC timestamp holds all of, and for any other type.
fn fraction_digits(source_type: &str) -> Option<u16> {
    [(TimeUnit::Millisecond, 3), (TimeUnit::Microsecond, 6)]
        .into_iter()
        .find(|(unit, _)| DataType::Timestamp(*unit, None).to_string() == source_type)
        .map(|(_, digits)| digits)
}

/// Whether a cursor of `column_type` compares as a number.
fn numeric_cursor(column_type: &ColumnType) -> bool {
    matches!(
        column_type,
        ColumnType::SmallInt
            | ColumnType::Int32
            | ColumnType::Int
            | ColumnType::Decimal { .. }
            | ColumnType::Float
    )
}

/// Whether `value` is a plain decimal number (a sign, digits with at most one point, and an optional exponent), safe to write unquoted.
fn is_number(value: &str) -> bool {
    let digits = |text: &str| text.chars().all(|character| character.is_ascii_digit());
    let unsigned = value.strip_prefix(['-', '+']).unwrap_or(value);
    let (mantissa, exponent) = unsigned.split_once(['e', 'E']).unwrap_or((unsigned, "0"));
    let exponent = exponent.strip_prefix(['-', '+']).unwrap_or(exponent);
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    !(whole.is_empty() && fraction.is_empty())
        && digits(whole)
        && digits(fraction)
        && !exponent.is_empty()
        && digits(exponent)
}

/// Where an integer cursor's read starts under `lookback = units`: the destination's `maximum` minus `units`, but never below the smallest value `cursor_type` holds (`smallint` is 16-bit, `int32` 32-bit, `int` 64-bit), which the read's bound must fit.
pub(crate) fn lookback_start(
    maximum: &str,
    units: i64,
    cursor_type: &ColumnType,
) -> Result<String, String> {
    let lowest = match cursor_type {
        ColumnType::SmallInt => i64::from(i16::MIN),
        ColumnType::Int32 => i64::from(i32::MIN),
        _ => i64::MIN,
    };
    match maximum.trim().parse::<i64>() {
        Ok(value) => Ok(value.saturating_sub(units).max(lowest).to_string()),
        Err(_) => Err(format!(
            "cursor maximum {maximum:?} is not an integer, so lookback = {units} can't count back from it"
        )),
    }
}

/// Where a read starts, why, and the destination's maximum (without lookback) when it was read.
type LowerBound = (Option<String>, String, Option<String>);

/// Where the read starts, and why: a `--start-cursor`, the destination's maximum (read after it by `append` from a database or Python source, unless `append_cursor_inclusive`; a files source reads from it, skipping files already loaded), `cursor_start`, or nothing; with the destination's maximum (without lookback) when it was read. A table holding rows but no cursor value stops an `append` or a cursor `delete_insert` from a database or Python source that sets no start, which would read every row again beside them.
async fn lower_bound(
    request: &WindowRequest<'_>,
    cursor: &CursorSpec,
    cursor_type: &ColumnType,
    start_flag: Option<&str>,
) -> Result<Result<LowerBound, String>, LoaderError> {
    let options = request.options;
    if let Some(start) = start_flag {
        return Ok(Ok((
            Some(start.to_owned()),
            format!(
                "{} from {start} ({})",
                cursor.label(),
                options.range_flags.start
            ),
            None,
        )));
    }
    let cursor_start = match cursor
        .start
        .as_deref()
        .map(|start| cursor_text(start, cursor_type, request.spec.zone()))
    {
        Some(Ok(start)) => Some(start),
        Some(Err(problem)) => return Ok(Err(format!("cursor_start: {problem}"))),
        None => None,
    };
    if cursor.from_now && !options.reload {
        let lookback = cursor.lookback.unwrap_or_default();
        let from = match cursor_from_now(chrono::Utc::now(), cursor_type, NowShift::Back(lookback))
        {
            Ok(from) => from,
            Err(problem) => return Ok(Err(problem)),
        };
        let note = format!(
            "{} from {from} (now minus lookback {})",
            cursor.label(),
            humantime::format_duration(lookback)
        );
        return Ok(Ok((Some(from), note, None)));
    }
    if options.reload || !request.table_exists {
        let label = if options.reload {
            "reload"
        } else {
            "first run"
        };
        return Ok(Ok(match &cursor_start {
            Some(start) => (
                Some(start.clone()),
                format!("{} {label}, from cursor_start {start}", cursor.label()),
                None,
            ),
            None => (
                None,
                format!("{} {label}, everything", cursor.label()),
                None,
            ),
        }));
    }
    let spec = request.spec;
    let query = sql_adapter(spec.warehouse).render_max_cursor(&CursorQuery {
        table: &spec.destination,
        column: &cursor.column,
        coalesce: &cursor.coalesce,
        column_type: cursor_type,
        lookback: cursor.lookback,
        scope: match spec.shared_destination {
            true => &spec.constants,
            false => &[],
        },
        layout: &spec.layout,
    });
    let Some(query) = query else {
        return Ok(Err(format!(
            "lookback needs a timestamp or date cursor, but {} is {cursor_type}",
            cursor.label()
        )));
    };
    let lookback = cursor
        .lookback
        .map(|lookback| format!(" minus lookback {}", humantime::format_duration(lookback)))
        .unwrap_or_default();
    let read = single_text(request.destination, query.sql)
        .await?
        .unwrap_or_default();
    let (rows, raw) = read
        .split_once(',')
        .map_or((read.as_str(), None), |(n, raw)| (n, Some(raw)));
    let empty = match rows.trim().parse::<u64>() {
        Ok(rows) => rows == 0,
        Err(_) => return Ok(Err(format!("the table's row count {rows:?} does not read"))),
    };
    let raw = raw.filter(|_| !empty);
    let ranged = spec.strategy == WriteStrategy::DeleteInsert && spec.replace_key.is_empty();
    let duplicates = (spec.strategy == WriteStrategy::Append || ranged) && spec.files.is_none();
    if !empty && raw.is_none() && cursor_start.is_none() && duplicates {
        return Ok(Err(format!(
            "the table has rows but no {} value, so this load would read every row again and duplicate the rows already there; {}",
            cursor.label(),
            request.cursorless_fix
        )));
    }
    let bounds = raw.map(|raw| {
        Ok::<(String, String), String>((
            cursor_bound(raw, query.value, cursor.lookback)?,
            cursor_bound(raw, query.value, None)?,
        ))
    });
    let (maximum, data_maximum) = match bounds {
        Some(Ok((bound, data))) => (Some(bound), Some(data)),
        Some(Err(problem)) => return Ok(Err(problem)),
        None => (None, None),
    };
    let (maximum, lookback) = match (maximum, cursor.lookback_units) {
        (Some(maximum), Some(units)) => match lookback_start(&maximum, units, cursor_type) {
            Ok(start) => (Some(start), format!(" {maximum} minus lookback {units}")),
            Err(problem) => return Ok(Err(problem)),
        },
        (maximum, _) => (maximum, lookback),
    };
    let unread = match empty {
        true => "empty table",
        false => "no cursor value in the table",
    };
    Ok(Ok(match (maximum, &cursor_start) {
        (Some(maximum), _) => {
            let bound = match request.spec.strategy == WriteStrategy::Append
                && !cursor.inclusive
                && request.spec.files.is_none()
            {
                true => "after",
                false => "from",
            };
            let note = format!(
                "{} {bound} {maximum} (destination maximum{lookback})",
                cursor.label()
            );
            (Some(maximum), note, data_maximum)
        }
        (None, Some(start)) => (
            Some(start.clone()),
            format!("{} {unread}, from cursor_start {start}", cursor.label()),
            None,
        ),
        (None, None) => (
            None,
            format!("{} {unread}, everything", cursor.label()),
            None,
        ),
    }))
}

/// The read window for one table, or why it cannot be read as asked.
pub(crate) async fn cursor_window(
    request: &WindowRequest<'_>,
) -> Result<Result<Window, String>, LoaderError> {
    let spec = request.spec;
    let options = request.options;
    let (Some(cursor), Some(cursor_type)) = (&spec.cursor, request.cursor_type) else {
        if options.ranged() {
            return Ok(Err(RANGE_NEEDS_CURSOR.to_owned()));
        }
        return Ok(Ok(Window {
            filter: None,
            parameters: Vec::new(),
            bounds: (None, None),
            mode: write_mode(spec, options.reload, None, None),
            note: None,
            inclusive: true,
            maximum: None,
        }));
    };
    let flag = |value: &Option<String>| {
        value
            .as_deref()
            .map(|text| cursor_text(text, cursor_type, spec.zone()))
            .transpose()
    };
    let (start_flag, to) = match (flag(&options.start_cursor), flag(&options.end_cursor)) {
        (Ok(start), Ok(end)) => (start, end),
        (Err(problem), _) | (_, Err(problem)) => return Ok(Err(problem)),
    };
    let (from, note, maximum) =
        match lower_bound(request, cursor, cursor_type, start_flag.as_deref()).await? {
            Ok(bound) => bound,
            Err(problem) => return Ok(Err(problem)),
        };
    let inclusive = match (spec.strategy, &options.start_cursor) {
        (WriteStrategy::Append, None) => cursor.inclusive || maximum.is_none(),
        _ => true,
    };
    let operator = match inclusive {
        true => ">=",
        false => ">",
    };
    let ahead = match (&to, cursor.lookahead) {
        (None, Some(lookahead)) => {
            match cursor_from_now(chrono::Utc::now(), cursor_type, NowShift::Ahead(lookahead)) {
                Ok(end) => Some((end, lookahead)),
                Err(problem) => return Ok(Err(problem)),
            }
        }
        _ => None,
    };
    let (to, note) = match (to, ahead) {
        (Some(end), _) => (
            Some(end.clone()),
            format!("{note}, below {end} ({})", options.range_flags.end),
        ),
        (None, Some((end, lookahead))) => (
            Some(end.clone()),
            format!(
                "{note}, below {end} (now plus lookahead {})",
                humantime::format_duration(lookahead)
            ),
        ),
        (None, None) => (None, note),
    };
    let source = request.spec.warehouse_source.as_ref();
    let binding = cursor_binding(spec, None);
    let text = matches!(
        request.cursor_type,
        Some(ColumnType::Text | ColumnType::Varchar(_))
    );
    if let Some(bound) = [from.as_deref(), to.as_deref()]
        .into_iter()
        .flatten()
        .find(|bound| text && bound.contains('\\'))
        .filter(|_| matches!(binding, CursorBinding::Escapes(_)))
    {
        return Ok(Err(format!(
            "the text cursor bound {bound:?} holds a backslash, which some databases (MySQL by default) read as an escape in a quoted literal, so under cursor_bounds = \"literals\" it could select other rows; bind it as a parameter (cursor_bounds = \"parameters\"), or start past it with --start-cursor"
        )));
    }
    let expression = request.cursor_expression.unwrap_or_default();
    let (filter, parameters) = source_filter(
        expression,
        (
            request.cursor_type,
            source.and_then(|source| source_dialect(source.system)),
        ),
        (from.as_deref().map(|from| (operator, from)), to.as_deref()),
        binding,
    );
    let filter = match cursor.null_cursor {
        NullCursor::Include => with_null_cursors(filter, expression),
        NullCursor::Fail | NullCursor::Ignore => filter,
    };
    Ok(Ok(Window {
        filter,
        parameters,
        bounds: (from.clone(), to.clone()),
        mode: write_mode(spec, options.reload, from, to),
        note: Some(note),
        inclusive,
        maximum,
    }))
}

/// What decides how a table's rows are cut into commits.
pub(crate) struct CommitRequest<'a> {
    pub(crate) spec: &'a TableSpec,
    pub(crate) window: Option<&'a ReadWindow>,
    pub(crate) cursor_type: Option<&'a ColumnType>,
    pub(crate) read_columns: &'a [ReadColumn],
    pub(crate) files: Option<&'a FilesRead>,
    pub(crate) mode: &'a WriteMode,
    /// The columns the table writes, which say whether a files source's rows carry their number in their file.
    pub(crate) write_columns: &'a [DesiredColumn],
}

/// The commits of a table's load: a files source's batches of whole partitions; a cursor table's `batch_size` windows; an ordered Postgres read (an index leads with a non-text cursor) committing along the way; the whole read for any other cursor table, since committing part of an unordered read could skip rows the next run never reads, for `batch_size = "none"`, and for `append` without a cursor or logged state, which would have nowhere to resume from; about every 1 GB for other tables without a cursor.
pub(crate) fn commit_rule(request: &CommitRequest<'_>) -> Result<CommitRule, String> {
    let spec = request.spec;
    let keyed = matches!(request.mode, WriteMode::DeleteInsert { replace_key, .. } if !replace_key.is_empty());
    if let Some(files) = request.files {
        let by_value = match request.mode {
            WriteMode::DeleteInsert {
                cursor_column: Some(cursor_column),
                ..
            } => Some(cursor_column.as_str()),
            _ => None,
        };
        let numbered = request
            .write_columns
            .iter()
            .any(|column| column.name == SOURCE_ROW_COLUMN);
        let unbatched_last_wins = keyed
            && spec.on_overlapping_files == OnOverlappingFiles::LastWins
            && !(numbered && sql_adapter(spec.warehouse).deletes_superseded_rows());
        if matches!(request.mode, WriteMode::Merge { dedupe: None, .. }) || unbatched_last_wins {
            return Ok(CommitRule::FileGroups(one_file_each(files.files.len())));
        }
        if matches!(request.mode, WriteMode::Merge { .. }) || keyed {
            return Ok(CommitRule::FileGroups(ordered_groups(&files.files)));
        }
        return Ok(CommitRule::FileGroups(file_groups(&files.files, by_value)));
    }
    if keyed {
        return Ok(CommitRule::Whole(WholeReason::ReplaceKey));
    }
    if spec.batch == Some(BatchStep::Whole) {
        return Ok(CommitRule::Whole(WholeReason::Chosen));
    }
    let Some(cursor) = &spec.cursor else {
        return Ok(match request.mode {
            WriteMode::Append if !spec.logged => {
                CommitRule::Whole(WholeReason::AppendWithoutCursor)
            }
            _ => crate::loader::_helpers::specs::sized_commits(spec),
        });
    };
    if let (Some(step), Some(window)) = (spec.batch, request.window) {
        let to = match (&window.to, &spec.source_end) {
            (Some(to), _) => Some(to.as_str()),
            (None, Some(SourceEnd::Maximum { end, .. })) => Some(end.as_str()),
            (None, Some(SourceEnd::Empty)) => window.from.as_deref(),
            (None, None) => None,
        };
        let windows = split_windows(&WindowSplit {
            from: window.from.as_deref(),
            to,
            inclusive: window.inclusive,
            step,
            cursor_type: request
                .cursor_type
                .filter(|known| spec.python.is_none() || **known != ColumnType::Text),
            now: chrono::Utc::now(),
            zone: spec.zone(),
            most: spec.most_windows(),
        })?;
        return Ok(CommitRule::Windows(windows));
    }
    let plain_column = request
        .read_columns
        .iter()
        .find(|column| column.name == cursor.column)
        .is_some_and(|column| column.expression == quoted(&column.name));
    let indexed = spec.python.is_none()
        && plain_column
        && cursor.coalesce.is_empty()
        && cursor.null_cursor != NullCursor::Include
        && spec.source_table.indexed_columns.contains(&cursor.column);
    let ordered_mode = matches!(
        request.mode,
        WriteMode::Append | WriteMode::Merge { .. } | WriteMode::DeleteInsert { .. }
    );
    match (indexed && ordered_mode, request.cursor_type) {
        (true, Some(ColumnType::Text | ColumnType::Varchar(_))) => {
            Ok(CommitRule::Whole(WholeReason::TextCursor))
        }
        (true, Some(cursor_type)) => Ok(CommitRule::Ordered {
            column: cursor.column.clone(),
            cursor_type: cursor_type.clone(),
        }),
        _ => Ok(CommitRule::Whole(WholeReason::Unordered)),
    }
}

/// `name` as Postgres quotes an identifier.
fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// The cursor's type, and why the table's strategy and cursor do not suit its path; a captured table's path is checked by [`files_target_problems`] instead.
pub(crate) fn check_output(
    spec: &TableSpec,
    path: &TablePath,
    desired: &[DesiredColumn],
) -> (Option<ColumnType>, Vec<String>) {
    let cursor_name = spec.cursor.as_ref().map(|cursor| cursor.column.as_str());
    let cursor_type = desired
        .iter()
        .find(|column| cursor_name.is_some_and(|name| column.name.eq_ignore_ascii_case(name)))
        .map(|column| column.column_type.clone());
    let problems = match spec.cdc {
        Some(_) => Vec::new(),
        None => output_problems(&OutputCheck {
            strategy: spec.strategy,
            cursor_column: cursor_name,
            cursor_type: cursor_type.as_ref(),
            partition: path.partition.as_ref(),
        }),
    };
    (cursor_type, problems)
}

/// Why a table cannot load into its files target: a captured table's changes are one changelog, which partition folders by a cursor would split, and `--reload` would leave as it is (`--resnapshot` copies it again); a files source's `in_place_only` cannot hold, as SQLLoad writes every file.
pub(crate) fn files_target_problems(
    spec: &TableSpec,
    path: &TablePath,
    options: &PlanOptions,
) -> Vec<String> {
    let captured = spec.cdc.is_some();
    [
        (captured && path.partition.is_some(), CDC_PARTITION_PROBLEM),
        (captured && options.reload, CDC_RELOAD_PROBLEM),
        (
            spec.files.as_ref().is_some_and(|files| files.in_place_only),
            FILES_TARGET_IN_PLACE,
        ),
    ]
    .into_iter()
    .filter(|(applies, _)| *applies)
    .map(|(_, problem)| problem.to_owned())
    .collect()
}

/// A files table's schema with what `--resnapshot` does among its warnings, and its read columns, cut to those it writes when captured.
pub(crate) fn captured_columns(
    spec: &TableSpec,
    options: &PlanOptions,
    mut schema: SchemaPlan,
    read: Vec<ReadColumn>,
) -> (SchemaPlan, Vec<ReadColumn>) {
    schema.warnings.extend(resnapshot_warning(spec, options));
    let read = match spec.cdc {
        Some(_) => captured_read(spec, read, &schema),
        None => read,
    };
    (schema, read)
}

/// `planned`, each table blocked whose cursor bounds its ODBC source's driver refuses (see [`refused_bounds`]).
#[cfg(feature = "odbc")]
pub(crate) async fn block_refused_bounds(
    project: &crate::project::models::ProjectConfig,
    (source_name, source): (&str, &crate::project::models::SourceConfig),
    planned: &mut [TablePlan],
) -> Result<(), LoaderError> {
    let reader = crate::odbc_source::main::source_reader::source_reader(project, source)
        .map_err(LoaderError::Invalid)?;
    for table in planned
        .iter_mut()
        .filter(|table| table.schema.blocked.is_none())
    {
        let (spec, read_columns) = (&table.spec, &table.read_columns);
        let run = async |filter: String, parameters: Vec<BoundParameter>| {
            let filter = spec.read_filter(Some(filter));
            let request = crate::odbc_source::models::OdbcReadRequest {
                table: &spec.source_table,
                sql: spec
                    .warehouse_source
                    .as_ref()
                    .and_then(|source| source.sql.as_deref()),
                columns: read_columns,
                filter: filter.as_deref(),
                parameters: &parameters,
                batch_rows: 1,
                memory_budget: crate::odbc_source::constants::DEFAULT_BATCH_MEMORY,
            };
            crate::odbc_source::main::run_query::run_query(&reader, &request)
                .await
                .map_err(|error| error.to_string())
        };
        if let Some(problem) = refused_bounds(table, source_name, run).await {
            table.schema = blocked_plan(vec![problem]);
        }
    }
    Ok(())
}

/// Why `table`'s cursor query fails on its ODBC source `source_name`, or `None` when it runs: `run` executes the table's read with a filter and its bound values, here bounds that select no rows (`cursor > v AND cursor < v AND 1 = 0`, `v` the planned lower bound, else the upper, else a value of the cursor's type; `1 = 0` lets the database skip the scan an unindexed cursor would take), first as the table writes them and, when that fails, the other way. When only the other way runs, and the table's own way fails again (so a passing failure gives no advice), the problem names the `cursor_bounds` that fixes it; when both fail, it shows both errors. Only a text, date or timestamp cursor whose bounds bind is checked, since a number, or a bound of a pinned type, is the same literal either way.
#[cfg(feature = "odbc")]
pub(crate) async fn refused_bounds(
    table: &TablePlan,
    source_name: &str,
    mut run: impl AsyncFnMut(String, Vec<BoundParameter>) -> Result<(), String>,
) -> Option<String> {
    let cursor = table.spec.cursor.as_ref()?;
    let column = table
        .read_columns
        .iter()
        .find(|column| column.name.eq_ignore_ascii_case(&cursor.column))?;
    let sentinel = match column.output {
        ColumnType::TimestampNtz => "2000-01-01 00:00:00",
        ColumnType::Date => "2000-01-01",
        ColumnType::Text | ColumnType::Varchar(_) => "",
        _ => return None,
    };
    let value = table
        .window
        .as_ref()
        .and_then(|window| window.from.as_deref().or(window.to.as_deref()))
        .unwrap_or(sentinel);
    let mut attempt = async |escapes: bool| {
        let binding = cursor_binding(&table.spec, Some(escapes));
        if binding == CursorBinding::Literals {
            return None;
        }
        let expression = source_cursor(&table.spec, &table.read_columns, Some(&column.output))?;
        let (filter, parameters) = source_filter(
            &expression,
            (Some(&column.output), None),
            (
                Some((crate::loader::constants::EXCLUSIVE_BOUND, value)),
                Some(value),
            ),
            binding,
        );
        Some(run(format!("{} AND 1 = 0", filter?), parameters).await)
    };
    let error = attempt(cursor.literals).await?.err()?;
    let (written, other) = match cursor.literals {
        true => ("ODBC escapes", "parameters"),
        false => ("parameters", "ODBC escapes"),
    };
    let other_way = match attempt(!cursor.literals).await {
        Some(Ok(())) => match attempt(cursor.literals).await? {
            Ok(()) => return None,
            Err(_) => Some(Ok(())),
        },
        other => other,
    };
    Some(match (cursor.literals, other_way) {
        (false, Some(Ok(()))) => format!(
            "the ODBC driver refuses the cursor {}'s bounds as {written} ({error}) but takes them as {other}; set cursor_bounds = \"literals\" on source {source_name} or its table entry",
            cursor.column
        ),
        (true, Some(Ok(()))) => format!(
            "the ODBC driver refuses the cursor {}'s bounds as {written} ({error}) but takes them as {other}; remove cursor_bounds = \"literals\" from source {source_name} and its table entry",
            cursor.column
        ),
        (_, Some(Err(other_error))) => format!(
            "the cursor {}'s query fails with its bounds as {written} ({error}) and as {other} ({other_error})",
            cursor.column
        ),
        (_, None) => format!("the cursor {}'s query fails: {error}", cursor.column),
    })
}

/// The plan with each files table that has nothing new to read moved to `skipped`, so `load` reads nothing for it (see [`up_to_date`]); `ranged` when the run has `--start-cursor` or `--end-cursor`.
pub(crate) fn skip_up_to_date(mut plan: ProjectPlan, ranged: bool) -> ProjectPlan {
    let (current, tables): (Vec<TablePlan>, Vec<TablePlan>) = std::mem::take(&mut plan.tables)
        .into_iter()
        .partition(|table| table.schema.blocked.is_none() && up_to_date(table, ranged).is_some());
    plan.tables = tables;
    plan.skipped
        .extend(current.iter().map(|table| SkippedTable {
            source_name: table.spec.source_name.clone(),
            source_table: table.spec.source_table.qualified_name(),
            destination: display_name(table.spec.warehouse, &table.spec.destination),
            reason: up_to_date(table, ranged).unwrap_or_default(),
        }));
    plan
}
