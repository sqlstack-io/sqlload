//! Plan every selected table of a project against its live source and destination.

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;

use crate::adapters::dispatch::main::session::source_text_rows::source_text_rows;
use crate::adapters::dispatch::models::Destination;
use crate::adapters::files::main::folder_conflict::folder_conflict;
use crate::adapters::files::models::FolderClaim;
use crate::loader::_helpers::destination::{
    block_shared_destinations, mark_shared_destinations, unknown_sharing,
};
use crate::loader::_helpers::python::python_table;
use crate::loader::_helpers::resolve::spec_selected;
use crate::loader::_helpers::resolve::{
    admit_tables, ambiguous_selectors, block_failing_reads, destination_names, planned_into,
    unmatched_selectors,
};
#[cfg(feature = "odbc")]
use crate::loader::_helpers::sources::with_fetch_memory;
use crate::loader::_helpers::sources::{PLANNED_SOURCES, open_source, source_ends};
use crate::loader::_helpers::specs::found_plan;
use crate::loader::_helpers::specs::{Landing, landing, listed_tables};
use crate::loader::_helpers::table_plan::{blocked_plan, read_columns, source_cursor};
use crate::loader::_helpers::table_queue::{cancellable_plan, finished_plan};
use crate::loader::constants::NO_DELETES_TABLES;
use crate::loader::errors::LoaderError;
use crate::loader::main::_mixed_cursors::block_mixed_cursors;
use crate::loader::models::{
    FilesSource, FoundSource, PlanOptions, ProjectPlan, SourceNewest, SourceReader, TablePlan,
    TableSpec,
};
use crate::project::models::{ProjectConfig, SourceConfig, SourceKind, WriteStrategy};
use crate::row_deletes::main::link_tombstones::link_tombstones;

/// The plan: what `apply` would change and what `load` would move, read fresh from every system. Given a shared memory budget its project reserved none from yet, a `memory_limit` set too, or a run whose least plan the budget can never hold, is a problem of the plan; the load reserves its memory from the budget as it starts. Under `options.cancel`, a cancel stops the statements its Postgres sources' own sessions run, and once it is cancelled, a step of the plan that failed or a plan with problems is the error [`LOAD_CANCELLED`](crate::load_cancel::constants::LOAD_CANCELLED), never a problem of one source (see [`cancellable_plan`] and [`finished_plan`]); a plan without problems is returned, its tables then loading as cancelled.
pub async fn plan_project(
    project: &ProjectConfig,
    destinations: &BTreeMap<String, Destination>,
    options: &PlanOptions,
) -> Result<ProjectPlan, LoaderError> {
    PLANNED_SOURCES.store(0, Ordering::Relaxed);
    let found =
        cancellable_plan(&options.cancel, found_plan(project, destinations, options)).await?;
    let (mut plan, claims, configured) = (found.plan, found.claims, found.configured);
    let (unresolved, drained) = (found.unresolved, found.drained);
    PLANNED_SOURCES.store(
        project.sources.len() - found.sources.len(),
        Ordering::Relaxed,
    );
    for FoundSource {
        name: source_name,
        source,
        mut resolved,
        files,
    } in found.sources
    {
        if !resolved.problems.is_empty() {
            plan.failed_sources.insert(source_name.clone());
        }
        plan.problems.extend(resolved.problems);
        plan.problem_names.extend(resolved.problem_names);
        plan.problem_places.extend(resolved.problem_places);
        plan.warnings.extend(resolved.warnings);
        plan.skipped.extend(resolved.skipped);
        let unknown = !unresolved.is_empty() && files.is_none();
        let shared =
            mark_shared_destinations(std::mem::take(&mut resolved.specs), &configured, unknown);
        if let Some(sharing) = unknown_sharing(&shared, &configured, &unresolved) {
            plan.warnings.push(sharing.warning.clone());
            plan.unread_sharing.push(sharing);
        }
        let tables = planned_tables(
            project,
            (source_name, source, files),
            shared,
            (destinations, options),
        );
        let (planned, unselected) = cancellable_plan(&options.cancel, tables).await?;
        let admitted = admit_tables(
            plan,
            (source_name, source),
            (planned, &unselected),
            (destinations, options),
        );
        plan = cancellable_plan(&options.cancel, admitted).await?;
        PLANNED_SOURCES.fetch_add(1, Ordering::Relaxed);
    }
    let ranged = options.ranged();
    finished_plan(
        &options.cancel,
        block_conflicts(plan, (&claims, &configured, &drained), (project, options)),
        ranged,
    )
}

/// One source's `shared` specs, their cursor ends read (see [`source_ends`]): the selected ones (with the tombstone table of each selected `deletes_from`) planned against their destinations (into a table the destination already has under the name the source spells, see [`planned_into`]) and tied to their tombstone tables, with each table blocked whose `where` fails on the source, or whose cursor bounds its ODBC driver refuses, and the others.
async fn planned_tables(
    project: &ProjectConfig,
    (source_name, source, files): (&str, &SourceConfig, Option<FilesSource>),
    shared: Vec<TableSpec>,
    (destinations, options): (&BTreeMap<String, Destination>, &PlanOptions),
) -> Result<(Vec<TablePlan>, Vec<TableSpec>), LoaderError> {
    let specs = source_ends(project, (source_name, source), shared, options).await?;
    let specs = session_newest(project, (source_name, source), specs, options).await?;
    let module = project.python_modules.get(source_name);
    let paths = project.python_http_paths.get(source_name);
    let mut planned: Vec<TablePlan> = Vec::new();
    let mut unselected: Vec<TableSpec> = Vec::new();
    let landings: Vec<Landing<'_>> = specs.iter().map(landing).collect();
    let listed = listed_tables((source_name, source), &landings, destinations).await?;
    let chosen: Vec<String> = specs
        .iter()
        .filter(|spec| spec_selected(options, (source_name, spec)))
        .map(|spec| spec.source_table.qualified_name())
        .collect();
    for mut spec in specs {
        spec.files = files.clone();
        spec.python = module.map(|module| python_table(module, &spec.source_table, paths));
        if let Some(deletes) = &mut spec.deletes {
            deletes.scan = options.sync_deletes;
        }
        let tombstones = spec.tombstones_of.as_ref();
        if !spec_selected(options, (source_name, &spec))
            && !tombstones.is_some_and(|main| chosen.contains(main))
        {
            unselected.push(spec);
            continue;
        }
        let destination = destinations.get(&spec.target).ok_or_else(|| {
            LoaderError::Invalid(format!("target {:?} is not connected", spec.target))
        })?;
        let table = (source_name, source, &listed);
        planned.push(Box::pin(planned_into(project, table, spec, (destination, options))).await?);
    }
    link_tombstones(&mut planned);
    planned = block_failing_reads(project, (source_name, source), planned).await?;
    #[cfg(feature = "odbc")]
    if source.kind == SourceKind::Odbc {
        planned = with_fetch_memory(project, source, planned).await?;
    }
    Ok((planned, unselected))
}

/// `specs` with `source_newest` read for each selected table of a `session` source whose query a cursor `delete_insert` without `replace_key` reads from its table's newest value (no `--start-cursor`, no `--reload`, no lookback from now): the query's newest cursor value, `SELECT MAX(<cursor>) FROM (<sql>)` narrowed by its `where`, one query per table on the caller's session, which is opened only when one needs it.
async fn session_newest(
    project: &ProjectConfig,
    (source_name, source): (&str, &SourceConfig),
    mut specs: Vec<TableSpec>,
    options: &PlanOptions,
) -> Result<Vec<TableSpec>, LoaderError> {
    let started = options.start_cursor.is_some()
        || options.typed_cursors.start_ts.is_some()
        || options.typed_cursors.start_int.is_some();
    if source.kind != SourceKind::Session || options.reload || started {
        return Ok(specs);
    }
    let mut reader: Option<SourceReader> = None;
    for spec in &mut specs {
        let ranged = spec.strategy == WriteStrategy::DeleteInsert && spec.replace_key.is_empty();
        let reads_newest = spec.cursor.as_ref().is_some_and(|cursor| !cursor.from_now);
        let (Some(sql), true) = (
            spec.query_sql().map(str::to_owned),
            ranged && reads_newest && spec_selected(options, (source_name, spec)),
        ) else {
            continue;
        };
        let Some(cursor) = read_columns(spec)
            .ok()
            .and_then(|columns| source_cursor(spec, &columns, None))
        else {
            continue;
        };
        if reader.is_none() {
            reader = Some(open_source(project, source, 1).await?);
        }
        let Some(SourceReader::Session(session)) = &reader else {
            continue;
        };
        let narrowed = spec
            .row_filter
            .as_deref()
            .map(|condition| format!(" WHERE ({condition}\n)"))
            .unwrap_or_default();
        let query = format!("SELECT MAX({cursor}) FROM ({sql}\n) AS sqlload_source{narrowed}");
        let answers = source_text_rows(session, vec![query])
            .await
            .map_err(|(_, error)| *error)?;
        let newest = answers
            .first()
            .and_then(|rows| rows.first())
            .and_then(|row| row.first().cloned().flatten());
        spec.source_newest = Some(match newest {
            Some(value) => SourceNewest::Value(value),
            None => SourceNewest::Empty,
        });
    }
    Ok(specs)
}

/// The plan with a warning for each selector matching none of the `configured` tables, a problem when `--sync-deletes` selects no table with `deletes`, every selected files table blocked whose folder clashes with any other configured table's, every selected table blocked whose destination table it shares with configured tables it could remove or overwrite rows of (see [`block_shared_destinations`]), and every cursor table blocked when a cursor range meets cursors of different kinds.
fn block_conflicts(
    mut plan: ProjectPlan,
    (claims, configured, drained): (&[FolderClaim], &[TableSpec], &[String]),
    (project, options): (&ProjectConfig, &PlanOptions),
) -> ProjectPlan {
    let mut names = destination_names(configured);
    names.extend(drained.iter().cloned());
    plan.warnings
        .extend(unmatched_selectors(project, options, (&names, configured)));
    plan.problems
        .extend(ambiguous_selectors(options, configured));
    let scans = plan.tables.iter().any(|table| table.spec.deletes.is_some());
    if options.sync_deletes && !scans {
        plan.problems.push(NO_DELETES_TABLES.to_owned());
    }
    #[cfg(feature = "odbc")]
    {
        let fetches: Vec<(usize, &str)> = plan
            .tables
            .iter()
            .filter(|table| table.schema.blocked.is_none())
            .filter_map(|table| {
                let fetch = table.fetch_memory.as_ref()?;
                Some((fetch.estimate?, table.spec.source_name.as_str()))
            })
            .collect();
        let share = project.memory.budget.map(|budget| budget.table_share);
        plan.warnings
            .extend(crate::odbc_source::main::memory_warning::memory_warning(
                &fetches, share,
            ));
    }
    let mut plan = block_shared_destinations(plan, configured);
    for table in plan
        .tables
        .iter_mut()
        .filter(|table| table.output.is_some())
    {
        let id = format!(
            "{}.{}",
            table.spec.source_name,
            table.spec.source_table.qualified_name()
        );
        let own = claims.iter().find(|claim| claim.id == id);
        if let Some(problem) = own.and_then(|own| folder_conflict(own, claims)) {
            table.schema = blocked_plan(vec![problem]);
        }
    }
    block_mixed_cursors(plan, options)
}
