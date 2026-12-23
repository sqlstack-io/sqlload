//! What the merge loader tests share: a Postgres table with repeated keys loaded into any target.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};

use sqlload::adapters::dispatch::main::session::execute::execute;
use sqlload::adapters::dispatch::main::session::single_text::single_text;
use sqlload::adapters::dispatch::models::Destination;
use sqlload::loader::main::apply_project::apply_project;
use sqlload::loader::main::connect_targets::connect_targets;
use sqlload::loader::main::load_tables::load_tables;
use sqlload::loader::main::plan_project::plan_project;
use sqlload::loader::main::render_plan::render_plan;
use sqlload::loader::models::{LoadRun, PlanOptions};
use sqlload::project::models::ProjectConfig;
use sqlload_testkit::postgres::constants::{PASSWORD, USER};

use crate::helpers::{described_project, load_selected, words};
use crate::test_types::{
    DedupeRule, DedupeTargetTestCase, FileBatchTestCase, FilesMergeTestCase, ManyFilesTestCase,
    MergeFile, MergeStep, NullKeyTargetTestCase, ReplaceKeyTargetTestCase, SyncDeletesTestCase,
};

/// Every row as `id:v`, a NULL id as `NULL`, then how many merged files the run log records.
pub(crate) const NULL_MERGE_CHECK: &str = "SELECT (SELECT COALESCE(string_agg(COALESCE(CAST(id AS VARCHAR), 'NULL') || ':' || v, ',' ORDER BY id NULLS LAST), '') FROM raw.scores) || '|' || (SELECT CAST(count(*) AS VARCHAR) FROM raw._sqlload_runs WHERE table_name = 'scores' AND event = 'run')";

pub(crate) const NULL_FAIL_SETTINGS: &str =
    "write_strategy = \"merge\"\nunique_key = [\"id\"]\nnull_keys = \"fail\"\n";

pub(crate) const MERGE_SETTINGS: &str = "write_strategy = \"merge\"\nunique_key = [\"id\"]\n";

pub(crate) const MERGE_FAIL_SETTINGS: &str =
    "write_strategy = \"merge\"\nunique_key = [\"id\"]\non_duplicate_keys = \"fail\"\n";

/// Every row as `id:v`, the run log's events in order (each run with its file), and how many staging or build tables are left.
pub(crate) const RELOAD_CHECK: &str = "SELECT (SELECT string_agg(CAST(id AS VARCHAR) || ':' || v, ',' ORDER BY id) FROM raw.scores) || '|' || (SELECT string_agg(event || coalesce(':' || nullif(array_to_string(list_transform(json_extract_string(record_json, '$.files[*]'), lambda file: regexp_extract(file, '([a-z]+[.]csv)', 1)), '+'), ''), ''), ',' ORDER BY recorded_at) FROM raw._sqlload_runs WHERE table_name = 'scores') || '|' || (SELECT CAST(count(*) AS VARCHAR) FROM information_schema.tables WHERE table_name LIKE '%sqlload_staging%')";

pub(crate) const UNORDERED_MERGE_SETTINGS: &str = "write_strategy = \"merge\"\nunique_key = [\"id\"]\nexclude_columns = [\"_sqlload_source_row\"]\n";

/// `public.readings`: `s1` and `s2` repeat with their `seen_at` order unlike their `reading_id` order, `s2`'s last row has no `seen_at`, and two rows have no sensor (nor `seen_at`), a repeated NULL key.
pub(crate) const READINGS_SETUP: &str = "
CREATE TABLE public.readings (reading_id int8 PRIMARY KEY, sensor text, amount int8, seen_at timestamptz, meta jsonb);
CREATE TABLE public.visits (visit_id int8 PRIMARY KEY, sensor text);
INSERT INTO public.readings VALUES
  (1, 's1', 10, '2026-11-01 00:00:00+00'),
  (2, 's1', 30, '2026-11-03 00:00:00+00'),
  (3, 's1', 20, '2026-11-02 00:00:00+00'),
  (4, 's2', 5, '2026-11-01 00:00:00+00'),
  (5, 's2', 1, NULL),
  (6, NULL, 7, NULL),
  (7, NULL, 8, NULL),
  (8, 's3', 4, '2026-11-01 00:00:00+00');
";

/// Every row as `id:v:discount`, a NULL discount as `NULL`, then the number of files each run record names, in order.
pub(crate) const CARRIED_CHECK: &str = "SELECT (SELECT string_agg(CAST(id AS VARCHAR) || ':' || v || ':' || COALESCE(CAST(discount AS VARCHAR), 'NULL'), ',' ORDER BY id) FROM raw.scores) || '|' || (SELECT string_agg(CAST(json_array_length(record_json, '$.files') AS VARCHAR), '+' ORDER BY recorded_at) FROM raw._sqlload_runs WHERE table_name = 'scores' AND event = 'run')";

/// January's orders: 1001 with a discount.
const JANUARY: MergeFile = MergeFile {
    key: "jan.csv",
    contents: "id,v,discount\n1001,new,5\n",
    modified_secs: 1_000,
};

/// February's orders, without a discount column: 1001 shipped, and a new 1002.
const FEBRUARY: MergeFile = MergeFile {
    key: "feb.csv",
    contents: "id,v\n1001,shipped\n1002,new\n",
    modified_secs: 2_000,
};

/// January's orders, then February's in a later load.
pub(crate) const CARRIED_LATER_LOAD: &[MergeStep] = &[
    load_step(&[JANUARY], "", ""),
    load_step(&[FEBRUARY], "", ""),
];

/// January's and February's orders in one load.
pub(crate) const CARRIED_ONE_LOAD: &[MergeStep] = &[load_step(&[JANUARY, FEBRUARY], "", "")];

/// January's orders, then February's holding the discount column with no value.
pub(crate) const CARRIED_EMPTY_VALUE: &[MergeStep] = &[
    load_step(&[JANUARY], "", ""),
    load_step(
        &[MergeFile {
            key: "feb.csv",
            contents: "id,v,discount\n1001,shipped,\n",
            modified_secs: 2_000,
        }],
        "",
        "",
    ),
];

/// January's and February's orders by day, February's without a discount.
pub(crate) const CARRIED_NEWEST_BY: &[MergeStep] = &[load_step(
    &[
        MergeFile {
            key: "jan.csv",
            contents: "id,v,day,discount\n1001,new,2026-01-05,5\n",
            modified_secs: 1_000,
        },
        MergeFile {
            key: "feb.csv",
            contents: "id,v,day\n1001,shipped,2026-02-01\n",
            modified_secs: 2_000,
        },
    ],
    "",
    "",
)];

/// January's orders, then February's and March's, neither with a discount, in one load.
pub(crate) const CARRIED_SHARED_LACK: &[MergeStep] = &[
    load_step(&[JANUARY], "", ""),
    load_step(
        &[
            FEBRUARY,
            MergeFile {
                key: "mar.csv",
                contents: "id,v\n1001,done\n",
                modified_secs: 3_000,
            },
        ],
        "",
        "",
    ),
];

/// What a merge keeps of `public.readings` by each repeated-key rule, the same on every target.
const RULES: [DedupeRule; 4] = [
    DedupeRule {
        description: "by default the last row read of each repeated key wins, rows without a sensor included, and plan says NULLs in the key match",
        settings: "",
        expected_error: "",
        expected_plan: "merge (unique_key: sensor; NULLs in keys match)",
    },
    DedupeRule {
        description: "newest_by keeps the latest seen_at, a NULL seen_at losing, and plan says so",
        settings: "newest_by = \"seen_at\"",
        expected_error: "",
        expected_plan: "merge (unique_key: sensor; newest by seen_at; NULLs in keys match)",
    },
    DedupeRule {
        description: "newest_by across commits: a later window's older s1 row and NULL seen_at s2 row leave the rows an earlier window loaded, while two NULL seen_at rows tie, so the later overwrites",
        settings: "newest_by = \"seen_at\"\nbatch_size = 2\ncursor_start = \"1\"",
        expected_error: "",
        expected_plan: "merge (unique_key: sensor; newest by seen_at; NULLs in keys match)",
    },
    DedupeRule {
        description: "on_duplicate_keys = \"fail\" refuses the load, naming the repeated keys, and merges nothing",
        settings: "on_duplicate_keys = \"fail\"",
        expected_error: "the loaded rows repeat its unique_key: 3 values of (sensor) appear in more than one row",
        expected_plan: "",
    },
];

/// Load `public.readings` from Postgres on `postgres_port` into the `target` connection (its TOML lines) under `schema` as `test_case` says, after the `reset` statements on the target: the table's rows as `check_query` renders them, once the error and plan matched.
pub(crate) async fn run_dedupe_case(
    (target, schema): (&str, &str),
    postgres_port: u16,
    (reset, check_query): (&[&str], &str),
    test_case: &DedupeRule,
) -> Result<Option<String>, String> {
    let text = format!(
        "[connections.app_pg]\nkind = \"postgres\"\nhost = \"127.0.0.1\"\nport = {postgres_port}\nuser = \"{USER}\"\npassword = \"{PASSWORD}\"\ndbname = \"app\"\n\n[connections.target]\n{target}\n\n[targets.dev]\nconnection = \"target\"\nloader_schema = \"{schema}\"\n\n[sources.app]\nkind = \"postgres\"\nconnection = \"app_pg\"\ninclude = [\"public.readings\"]\n\n[sources.app.tables.\"public.readings\"]\nwrite_strategy = \"merge\"\nunique_key = [\"sensor\"]\ncursor_column = \"reading_id\"\n{}\n",
        test_case.settings
    );
    let project = described_project(&text).await?;
    let destinations = connect_targets(&project)
        .await
        .map_err(|error| error.to_string())?;
    let destination = destinations
        .get("dev")
        .ok_or_else(|| "no dev destination".to_owned())?;
    execute(
        destination,
        reset.iter().map(|sql| (*sql).to_owned()).collect(),
    )
    .await
    .map_err(|error| error.to_string())?;
    let outcome = load_selected(&project, &destinations, &[]).await;
    let (plan, error) = (
        outcome.clone().unwrap_or_default(),
        outcome.err().unwrap_or_default(),
    );
    assert!(
        error.contains(test_case.expected_error)
            && error.is_empty() == test_case.expected_error.is_empty(),
        "{}: {error}",
        test_case.description
    );
    assert!(
        plan.contains(test_case.expected_plan),
        "{}: {plan}",
        test_case.description
    );
    single_text(destination, check_query.to_owned())
        .await
        .map_err(|error| error.to_string())
}

/// `public.stock`, keyed by `(company, item, site)` with no constraint: one key whole, one without a site, one without an item or a site, and one whose item and site are empty, which must not match the NULLs.
const STOCK_SETUP: &str = "
CREATE TABLE public.stock (company text, item text, site text, qty int8);
INSERT INTO public.stock VALUES ('acme', 'bolt', 's1', 1), ('acme', 'bolt', NULL, 2), ('acme', NULL, NULL, 3), ('acme', '', '', 4);
";

/// The change made to `public.stock` after each load: every row's `qty` grows by 10.
const STOCK_CHANGE: &str = "UPDATE public.stock SET qty = qty + 10";

/// Merge `public.stock` from Postgres on `postgres_port` (reached by `source`) into `target` on `(company, item, site)` three times, the source's rows changed after each load: the rows `target.check_query` returns after each load, or the first load's error.
pub(crate) async fn run_null_key_loads(
    target: &NullKeyTargetTestCase,
    (source, postgres_port): (&tokio_postgres::Client, u16),
) -> Result<Vec<String>, String> {
    let text = format!(
        "[connections.app_pg]\nkind = \"postgres\"\nhost = \"127.0.0.1\"\nport = {postgres_port}\nuser = \"{USER}\"\npassword = \"{PASSWORD}\"\ndbname = \"app\"\n\n[connections.target]\n{}\n\n[targets.dev]\nconnection = \"target\"\nloader_schema = \"{}\"\n\n[sources.app]\nkind = \"postgres\"\nconnection = \"app_pg\"\ninclude = [\"public.stock\"]\n\n[sources.app.tables.\"public.stock\"]\nwrite_strategy = \"merge\"\nunique_key = [\"company\", \"item\", \"site\"]\n",
        target.connection, target.schema
    );
    let project = described_project(&text).await?;
    let destinations = connect_targets(&project)
        .await
        .map_err(|error| error.to_string())?;
    let destination = destinations
        .get("dev")
        .ok_or_else(|| "no dev destination".to_owned())?;
    execute(
        destination,
        target.reset.iter().map(|sql| (*sql).to_owned()).collect(),
    )
    .await
    .map_err(|error| error.to_string())?;
    source
        .batch_execute(STOCK_SETUP)
        .await
        .map_err(|error| error.to_string())?;
    let rows = loaded_rows(&project, &destinations, (target.check_query, source)).await;
    source
        .batch_execute("DROP TABLE public.stock")
        .await
        .map_err(|error| error.to_string())?;
    rows
}

/// Load `project` into its `dev` target three times, `public.stock` changed on `source` after each: what `check_query` returns after each load, or the first load's error.
async fn loaded_rows(
    project: &ProjectConfig,
    destinations: &BTreeMap<String, Destination>,
    (check_query, source): (&str, &tokio_postgres::Client),
) -> Result<Vec<String>, String> {
    let destination = destinations
        .get("dev")
        .ok_or_else(|| "no dev destination".to_owned())?;
    let mut rows = Vec::new();
    for _ in 0..3 {
        load_selected(project, destinations, &[]).await?;
        rows.push(
            single_text(destination, check_query.to_owned())
                .await
                .map_err(|error| error.to_string())?
                .unwrap_or_default(),
        );
        source
            .batch_execute(STOCK_CHANGE)
            .await
            .map_err(|error| error.to_string())?;
    }
    Ok(rows)
}

/// `public.estimates`: version P00 read long ago, P01's lines A, B and C, a line without a version, then P02, the newest `updated_at`.
const ESTIMATES_SETUP: &str = "
CREATE TABLE public.estimates (le_version text, line text, amount int8, updated_at timestamptz NOT NULL);
INSERT INTO public.estimates VALUES
  ('LE-FY27-P00', 'Z', 0, '2026-01-01'),
  ('LE-FY27-P01', 'A', 1, '2026-02-01'), ('LE-FY27-P01', 'B', 2, '2026-02-01'), ('LE-FY27-P01', 'C', 3, '2026-02-01'),
  (NULL, 'N', 7, '2026-02-15'),
  ('LE-FY27-P02', 'X', 10, '2026-03-01');
";

/// P01 sent again after the first load, without line C and with new amounts, and the line without a version replaced by another.
const ESTIMATES_CHANGE: &str = "
DELETE FROM public.estimates WHERE line IN ('C', 'N');
UPDATE public.estimates SET amount = amount * 100, updated_at = '2026-04-01' WHERE le_version = 'LE-FY27-P01';
INSERT INTO public.estimates VALUES (NULL, 'M', 9, '2026-04-01');
";

/// A project loading `public.estimates` from Postgres on `postgres_port` into the target `connection` (schema `schema`) by `delete_insert` with `replace_key = ["le_version"]` and `settings` added.
pub(crate) fn estimates_project(
    (connection, schema): (&str, &str),
    postgres_port: u16,
    settings: &str,
) -> String {
    format!(
        "[connections.app_pg]\nkind = \"postgres\"\nhost = \"127.0.0.1\"\nport = {postgres_port}\nuser = \"{USER}\"\npassword = \"{PASSWORD}\"\ndbname = \"app\"\n\n[connections.target]\n{connection}\n\n[targets.dev]\nconnection = \"target\"\nloader_schema = \"{schema}\"\n\n[sources.app]\nkind = \"postgres\"\nconnection = \"app_pg\"\ninclude = [\"public.estimates\"]\n\n[sources.app.tables.\"public.estimates\"]\nwrite_strategy = \"delete_insert\"\nreplace_key = [\"le_version\"]\n{settings}\n"
    )
}

/// Load `public.estimates` from Postgres on `postgres_port` (reached by `source`) into `target` by `delete_insert` with `replace_key = ["le_version"]` and no cursor, so each load reads the whole table, then again after [`ESTIMATES_CHANGE`]: what `target.check_query` returns after each load, or the first error; each load's plan must show `target.expected_plan`.
pub(crate) async fn run_replace_key_loads(
    target: &ReplaceKeyTargetTestCase,
    (source, postgres_port): (&tokio_postgres::Client, u16),
) -> Result<Vec<String>, String> {
    let text = estimates_project((&target.connection, target.schema), postgres_port, "");
    let project = described_project(&text).await?;
    let destinations = connect_targets(&project)
        .await
        .map_err(|error| error.to_string())?;
    let destination = destinations
        .get("dev")
        .ok_or_else(|| "no dev destination".to_owned())?;
    execute(
        destination,
        target.reset.iter().map(|sql| (*sql).to_owned()).collect(),
    )
    .await
    .map_err(|error| error.to_string())?;
    source
        .batch_execute(ESTIMATES_SETUP)
        .await
        .map_err(|error| error.to_string())?;
    let mut rows = Vec::new();
    for change in [ESTIMATES_CHANGE, ""] {
        let plan = load_selected(&project, &destinations, &[]).await?;
        assert!(
            words(&plan).contains(target.expected_plan),
            "{}: {plan}",
            target.description
        );
        rows.push(
            single_text(destination, target.check_query.to_owned())
                .await
                .map_err(|error| error.to_string())?
                .unwrap_or_default(),
        );
        source
            .batch_execute(change)
            .await
            .map_err(|error| error.to_string())?;
    }
    source
        .batch_execute("DROP TABLE public.estimates")
        .await
        .map_err(|error| error.to_string())?;
    Ok(rows)
}

/// The rows `target.check_query` returns after each rule of `RULES`, loaded from Postgres on `postgres_port` into `target`, each from a fresh table; `""` where it returns none.
pub(crate) async fn run_dedupe_rules(
    target: &DedupeTargetTestCase,
    postgres_port: u16,
) -> Result<Vec<String>, String> {
    let mut rows = Vec::new();
    for rule in &RULES {
        let found = run_dedupe_case(
            (&target.connection, target.schema),
            postgres_port,
            (&[target.reset], target.check_query),
            rule,
        )
        .await?;
        rows.push(found.unwrap_or_default());
    }
    Ok(rows)
}

/// Run `test_case` against the target connection `target` (its TOML body), with a `loader_schema` of `schema`: CSV files written to a fresh folder with their modified times, loaded step by step; the check query's result.
pub(crate) async fn run_merge_case(
    (target, schema): (&str, &str),
    test_case: &FilesMergeTestCase,
) -> Result<Option<String>, String> {
    let directory = tempfile::tempdir().map_err(|error| error.to_string())?;
    let root = directory.path().display().to_string();
    let text = format!(
        "[connections.files]\nkind = \"filesystem\"\nroot = \"{root}\"\n\n[connections.target]\n{target}\n\n[targets.dev]\nconnection = \"target\"\nloader_schema = \"{schema}\"\n\n[sources.scores]\nkind = \"files\"\ndescription = \"Test table.\"\nconnection = \"files\"\npath = \"drop/\"\n{}{}\n",
        match test_case.settings.contains("format = ") {
            true => "",
            false => "format = \"csv\"\n",
        },
        test_case.settings
    );
    let project = described_project(&text).await?;
    let destinations = connect_targets(&project)
        .await
        .map_err(|error| error.to_string())?;
    let destination = destinations
        .get("dev")
        .ok_or_else(|| "no dev destination".to_owned())?;
    std::fs::create_dir_all(directory.path().join("drop")).map_err(|error| error.to_string())?;
    for (index, step) in test_case.steps.iter().enumerate() {
        execute(
            destination,
            step.before.iter().map(|sql| (*sql).to_owned()).collect(),
        )
        .await
        .map_err(|error| error.to_string())?;
        for key in step.removed {
            std::fs::remove_file(directory.path().join("drop").join(key))
                .map_err(|error| error.to_string())?;
        }
        for file in step.files {
            let path = directory.path().join("drop").join(file.key);
            std::fs::create_dir_all(path.parent().unwrap_or(directory.path()))
                .map_err(|error| error.to_string())?;
            std::fs::write(&path, file.contents).map_err(|error| error.to_string())?;
            let modified =
                std::time::UNIX_EPOCH + std::time::Duration::from_secs(file.modified_secs);
            std::fs::File::options()
                .write(true)
                .open(&path)
                .and_then(|opened| opened.set_modified(modified))
                .map_err(|error| error.to_string())?;
        }
        let outcome = run_step(&text, &destinations, (step.loads, step.reload)).await;
        let (plan, error) = (
            outcome
                .clone()
                .unwrap_or_default()
                .replace(&format!("{root}/"), ""),
            outcome.err().unwrap_or_default(),
        );
        assert!(
            words(&error).contains(&words(step.expected_error))
                && error.is_empty() == step.expected_error.is_empty(),
            "{} step {}: {error}",
            test_case.description,
            index + 1
        );
        assert!(
            plan.contains(step.expected_plan),
            "{} step {}: {plan}",
            test_case.description,
            index + 1
        );
    }
    single_text(destination, test_case.check_query.to_owned())
        .await
        .map_err(|error| error.to_string())
}

/// Plan and apply once (with `--reload` when `reload`), then load only when `loads` (otherwise as `sqlload apply`): the rendered plan, each table's load note and its result's warnings (as `result: ...`), one per line, or the error text.
async fn run_step(
    project_text: &str,
    destinations: &BTreeMap<String, Destination>,
    (loads, reload): (bool, bool),
) -> Result<String, String> {
    let project = described_project(project_text).await?;
    let options = PlanOptions {
        reload,
        ..PlanOptions::default()
    };
    let mut plan = plan_project(&project, destinations, &options)
        .await
        .map_err(|error| error.to_string())?;
    let (lines, ok) = render_plan(&plan, true);
    ok.then_some(()).ok_or_else(|| lines.join("\n"))?;
    apply_project(&plan, destinations)
        .await
        .map_err(|error| error.to_string())?;
    plan.tables.retain(|_| loads);
    let run = LoadRun {
        project: &project,
        destinations,
        host: None,
        options: &options,
    };
    let mut said = lines;
    for outcome in load_tables(&run, &plan, None, (None, None)).await {
        let loaded = outcome.loaded?;
        said.push(loaded.note.unwrap_or_default());
        said.extend(
            loaded
                .warnings
                .iter()
                .map(|warning| format!("result: {warning}")),
        );
    }
    Ok(said.join("\n"))
}

/// `public.items`, five items, each updated at its own time.
const ITEMS_SETUP: &str = "
DROP TABLE IF EXISTS public.items;
CREATE TABLE public.items (id int8 PRIMARY KEY, qty int8, updated_at timestamptz NOT NULL);
INSERT INTO public.items SELECT id, id * 10, TIMESTAMPTZ '2026-11-01 00:00:00+00' + id * INTERVAL '1 hour' FROM generate_series(1, 5) AS id;
";

/// The key scan steps, each the source's change, the target's (`{schema}` its schema), and whether the load runs with `--sync-deletes`: a first load; item 2 deleted at the source and scanned; a row a later load wrote (its `_sqlload_loaded_at` after the scan's read started), whose key the source never held, left alone by the next scan; item 2 back at the source, merged by a load without a scan; every item deleted at the source, more than the scan may mark, so it marks none; and three items back, so it marks the other two.
const SYNC_STEPS: [(&str, &str, bool); 6] = [
    ("", "", false),
    ("DELETE FROM public.items WHERE id = 2", "", true),
    (
        "",
        "INSERT INTO {schema}.app__items (id, qty, updated_at, _sqlload_load_id, _sqlload_loaded_at) VALUES (9, 90, TIMESTAMPTZ '2026-11-01 09:00:00+00', 'later', TIMESTAMPTZ '2100-01-01 00:00:00+00')",
        true,
    ),
    (
        "INSERT INTO public.items VALUES (2, 21, '2026-11-02 00:00:00+00')",
        "DELETE FROM {schema}.app__items WHERE id = 9",
        false,
    ),
    ("DELETE FROM public.items", "", true),
    (
        "INSERT INTO public.items VALUES (1, 11, '2026-11-03 00:00:00+00'), (2, 22, '2026-11-03 00:00:00+00'), (3, 33, '2026-11-03 00:00:00+00')",
        "",
        true,
    ),
];

/// Run [`SYNC_STEPS`] on `target`, merging `public.items` from Postgres on `postgres_port` (reached by `source`) by `coalesce(updated_at, created_at)` with `target.deletes`, the scan marking at most half the table: after each step, `target.check_query`'s rows, then ` | ` and the scan's note, or the load's error.
pub(crate) async fn run_sync_deletes(
    target: &SyncDeletesTestCase,
    (source, postgres_port): (&tokio_postgres::Client, u16),
) -> Result<Vec<String>, String> {
    let text = format!(
        "[connections.app_pg]\nkind = \"postgres\"\nhost = \"127.0.0.1\"\nport = {postgres_port}\nuser = \"{USER}\"\npassword = \"{PASSWORD}\"\ndbname = \"app\"\n\n[connections.target]\n{}\n\n[targets.dev]\nconnection = \"target\"\nloader_schema = \"{}\"\n\n[sources.app]\nkind = \"postgres\"\nconnection = \"app_pg\"\ninclude = [\"public.items\"]\n\n[sources.app.tables.\"public.items\"]\nwrite_strategy = \"merge\"\nunique_key = [\"id\"]\ncursor_column = \"updated_at\"\ndeletes = \"{}\"\nchecks = {{ max_row_drop = \"50%\" }}\n",
        target.connection, target.schema, target.deletes
    );
    let project = described_project(&text).await?;
    let destinations = connect_targets(&project)
        .await
        .map_err(|error| error.to_string())?;
    let destination = destinations
        .get("dev")
        .ok_or_else(|| "no dev destination".to_owned())?;
    let run_target = |sql: &[&str]| {
        execute(
            destination,
            sql.iter()
                .filter(|sql| !sql.is_empty())
                .map(|sql| sql.replace("{schema}", target.schema))
                .collect(),
        )
    };
    run_target(target.reset)
        .await
        .map_err(|error| error.to_string())?;
    source
        .batch_execute(ITEMS_SETUP)
        .await
        .map_err(|error| error.to_string())?;
    let mut steps = Vec::new();
    for (source_change, target_change, sync_deletes) in SYNC_STEPS {
        source
            .batch_execute(source_change)
            .await
            .map_err(|error| error.to_string())?;
        run_target(&[target_change])
            .await
            .map_err(|error| error.to_string())?;
        let options = PlanOptions {
            sync_deletes,
            ..PlanOptions::default()
        };
        let plan = plan_project(&project, &destinations, &options)
            .await
            .map_err(|error| error.to_string())?;
        let (lines, ok) = render_plan(&plan, true);
        ok.then_some(()).ok_or_else(|| lines.join("\n"))?;
        let scan = format!(
            "then a full key scan of public.items {} the rows of keys it no longer holds (at most 50% of the table)",
            target.marks
        );
        assert_eq!(
            words(&lines.join("\n")).contains(&scan),
            sync_deletes,
            "{}: {lines:?}",
            target.description
        );
        apply_project(&plan, &destinations)
            .await
            .map_err(|error| error.to_string())?;
        let run = LoadRun {
            project: &project,
            destinations: &destinations,
            host: None,
            options: &options,
        };
        let said = load_tables(&run, &plan, None, (None, None))
            .await
            .pop()
            .ok_or_else(|| "no table loaded".to_owned())?
            .loaded
            .map_or_else(|error| error, |loaded| loaded.note.unwrap_or_default());
        let rows = single_text(destination, target.check_query.to_owned())
            .await
            .map_err(|error| error.to_string())?
            .unwrap_or_default();
        steps.push(format!("{rows} | {said}"));
    }
    source
        .batch_execute("DROP TABLE public.items")
        .await
        .map_err(|error| error.to_string())?;
    Ok(steps)
}

/// The plan of `public.estimates` from Postgres on `postgres_port` (reached by `source`) into an in-memory DuckDB by `delete_insert` with `settings` added, with `--sync-deletes` when `sync_deletes`.
pub(crate) async fn sync_deletes_plan(
    (source, postgres_port): (&tokio_postgres::Client, u16),
    (settings, sync_deletes): (&str, bool),
) -> Result<String, String> {
    let text = estimates_project(
        ("kind = \"duckdb\"\ndatabase = \":memory:\"", "raw"),
        postgres_port,
        settings,
    );
    source
        .batch_execute(ESTIMATES_SETUP)
        .await
        .map_err(|error| error.to_string())?;
    let project = described_project(&text).await?;
    let destinations = connect_targets(&project)
        .await
        .map_err(|error| error.to_string())?;
    let options = PlanOptions {
        sync_deletes,
        ..PlanOptions::default()
    };
    let plan = plan_project(&project, &destinations, &options)
        .await
        .map_err(|error| error.to_string())?;
    source
        .batch_execute("DROP TABLE public.estimates")
        .await
        .map_err(|error| error.to_string())?;
    Ok(render_plan(&plan, true).0.join("\n"))
}

/// The key scan refusing to mark every row: more than the table's `max_row_drop` of 50%.
const REFUSED: &str = "checks.max_row_drop failed: the key scan would mark 5 of the table's 5 rows deleted, more than 50%, so it marks none. Fix: check that the source still lists every row (an empty view or a changed permission reads fewer keys), or raise checks.max_row_drop";

/// What each of [`SYNC_STEPS`] leaves under `deletes = "soft"`: item 2 marked, the row a later load wrote left alone, item 2 back, nothing marked when every key is gone, then items 4 and 5 marked.
pub(crate) fn soft_steps() -> Vec<String> {
    [
        "1:live,2:live,3:live,4:live,5:live | ",
        "1:live,2:deleted,3:live,4:live,5:live | (key scan of 4 keys: 1 row soft-deleted)",
        "1:live,2:deleted,3:live,4:live,5:live,9:live | (key scan of 4 keys: 0 rows soft-deleted)",
        "1:live,2:live,3:live,4:live,5:live | ",
        &format!("1:live,2:live,3:live,4:live,5:live | {REFUSED}"),
        "1:live,2:live,3:live,4:deleted,5:deleted | (key scan of 3 keys: 2 rows soft-deleted)",
    ]
    .map(str::to_owned)
    .to_vec()
}

/// What each of [`SYNC_STEPS`] leaves under `deletes = "hard"`: the same rows removed rather than marked.
pub(crate) fn hard_steps() -> Vec<String> {
    [
        "1,2,3,4,5 | ",
        "1,3,4,5 | (key scan of 4 keys: 1 row deleted)",
        "1,3,4,5,9 | (key scan of 4 keys: 0 rows deleted)",
        "1,2,3,4,5 | ",
        &format!("1,2,3,4,5 | {REFUSED}"),
        "1,2,3 | (key scan of 3 keys: 2 rows deleted)",
    ]
    .map(str::to_owned)
    .to_vec()
}

/// `public.items`, five items each created and updated at its own time, and `audit.deleted_items`, where the source records the items it deleted, empty.
const TOMBSTONES_SETUP: &str = "
DROP TABLE IF EXISTS public.items;
DROP SCHEMA IF EXISTS audit CASCADE;
CREATE SCHEMA audit;
CREATE TABLE public.items (id int8 PRIMARY KEY, qty int8, updated_at timestamptz, created_at timestamptz NOT NULL);
CREATE TABLE audit.deleted_items (id int8, reason text, deleted_at timestamptz NOT NULL);
INSERT INTO public.items SELECT id, id * 10, at, at FROM (SELECT id, TIMESTAMPTZ '2026-11-01 00:00:00+00' + id * INTERVAL '1 hour' AS at FROM generate_series(1, 5) AS id) AS times;
";

/// The tombstone steps, each the source's change: a first load; item 2 deleted and its tombstone recorded, read and applied in the same run; nothing new, so applying every tombstone again changes nothing; item 2 created again after its tombstone, never updated, so only its `created_at` (the coalesced cursor's second column) is after the tombstone, and it stays; a tombstone for item 6, which the table doesn't hold yet; item 6 arriving late, updated before its tombstone, so the next load marks it; nothing new, so the merge reads item 6 again at the cursor's maximum and it is marked again the same; and a tombstone for item 3 that becomes visible after item 6's later one loaded, which the day of `lookback` reads.
const TOMBSTONE_STEPS: [&str; 8] = [
    "",
    "DELETE FROM public.items WHERE id = 2; INSERT INTO audit.deleted_items VALUES (2, 'gone', '2026-11-02 00:00:00+00')",
    "",
    "INSERT INTO public.items VALUES (2, 21, NULL, '2026-11-03 00:00:00+00')",
    "INSERT INTO audit.deleted_items VALUES (6, 'gone', '2026-11-05 00:00:00+00')",
    "INSERT INTO public.items VALUES (6, 60, '2026-11-04 00:00:00+00', '2026-11-04 00:00:00+00')",
    "",
    "INSERT INTO audit.deleted_items VALUES (3, 'late', '2026-11-04 12:00:00+00')",
];

/// A project merging `public.items` from Postgres on `postgres_port` into `connection`'s `schema` by `coalesce(updated_at, created_at)` with `deletes` and `deletes_from` its tombstones in `audit.deleted_items`, by `deleted_at` with `lookback` (a TOML fragment such as `, lookback = "1d"`, or empty).
pub(crate) fn tombstones_project(
    (connection, schema): (&str, &str),
    postgres_port: u16,
    (deletes, lookback): (&str, &str),
) -> String {
    format!(
        "[connections.app_pg]\nkind = \"postgres\"\nhost = \"127.0.0.1\"\nport = {postgres_port}\nuser = \"{USER}\"\npassword = \"{PASSWORD}\"\ndbname = \"app\"\n\n[connections.target]\n{}\n\n[targets.dev]\nconnection = \"target\"\nloader_schema = \"{}\"\n\n[sources.app]\nkind = \"postgres\"\nconnection = \"app_pg\"\ninclude = [\"public.items\"]\n\n[sources.app.tables.\"public.items\"]\nwrite_strategy = \"merge\"\nunique_key = [\"id\"]\ncursor_column = [\"updated_at\", \"created_at\"]\ndeletes = \"{}\"\ndeletes_from = {{ table = \"audit.deleted_items\", cursor_column = \"deleted_at\"{} }}\n",
        connection, schema, deletes, lookback
    )
}

/// The plan of [`tombstones_project`] into DuckDB with `deletes`, its tombstones' `deleted_at` of `deleted_at_type`.
pub(crate) async fn tombstones_plan(
    (source, postgres_port): (&tokio_postgres::Client, u16),
    (deletes, deleted_at_type): (&str, &str),
) -> Result<String, String> {
    source
        .batch_execute(&format!(
            "{TOMBSTONES_SETUP} ALTER TABLE audit.deleted_items ALTER COLUMN deleted_at TYPE {deleted_at_type} USING NULL;"
        ))
        .await
        .map_err(|error| error.to_string())?;
    let text = tombstones_project(
        ("kind = \"duckdb\"\ndatabase = \":memory:\"", "raw"),
        postgres_port,
        (deletes, ""),
    );
    let project = described_project(&text).await?;
    let destinations = connect_targets(&project)
        .await
        .map_err(|error| error.to_string())?;
    let plan = plan_project(&project, &destinations, &PlanOptions::default())
        .await
        .map_err(|error| error.to_string())?;
    source
        .batch_execute("DROP TABLE public.items; DROP SCHEMA audit CASCADE")
        .await
        .map_err(|error| error.to_string())?;
    Ok(render_plan(&plan, true).0.join("\n"))
}

/// Run [`TOMBSTONE_STEPS`] on `target`, merging `public.items` from Postgres on `postgres_port` (reached by `source`) by `coalesce(updated_at, created_at)` with `target.deletes` and `deletes_from` its tombstones in `audit.deleted_items`: after each step, `target.check_query`'s rows, then ` | ` and the items load's note, or its error.
pub(crate) async fn run_tombstones(
    target: &SyncDeletesTestCase,
    (source, postgres_port): (&tokio_postgres::Client, u16),
) -> Result<Vec<String>, String> {
    let text = tombstones_project(
        (&target.connection, target.schema),
        postgres_port,
        (target.deletes, ", lookback = \"1d\""),
    );
    let project = described_project(&text).await?;
    let destinations = connect_targets(&project)
        .await
        .map_err(|error| error.to_string())?;
    let destination = destinations
        .get("dev")
        .ok_or_else(|| "no dev destination".to_owned())?;
    execute(
        destination,
        target.reset.iter().map(|sql| (*sql).to_owned()).collect(),
    )
    .await
    .map_err(|error| error.to_string())?;
    source
        .batch_execute(TOMBSTONES_SETUP)
        .await
        .map_err(|error| error.to_string())?;
    let note = format!(
        "then {} the rows whose key audit.deleted_items lists deleted at or after the row's coalesce(updated_at, created_at) (its tombstones load first)",
        target.marks
    );
    let mut steps = Vec::new();
    for source_change in TOMBSTONE_STEPS {
        source
            .batch_execute(source_change)
            .await
            .map_err(|error| error.to_string())?;
        let options = PlanOptions::default();
        let plan = plan_project(&project, &destinations, &options)
            .await
            .map_err(|error| error.to_string())?;
        let (lines, ok) = render_plan(&plan, true);
        let shown = words(&lines.join("\n"));
        ok.then_some(()).ok_or_else(|| lines.join("\n"))?;
        assert!(
            shown.contains(&note) && shown.contains("app__items__sqlload_deletes"),
            "{}: {lines:?}",
            target.description
        );
        apply_project(&plan, &destinations)
            .await
            .map_err(|error| error.to_string())?;
        let run = LoadRun {
            project: &project,
            destinations: &destinations,
            host: None,
            options: &options,
        };
        let said = load_tables(&run, &plan, None, (None, None))
            .await
            .into_iter()
            .find(|outcome| !outcome.table.contains("delete"))
            .ok_or_else(|| "public.items did not load".to_owned())?
            .loaded
            .map_or_else(|error| error, |loaded| loaded.note.unwrap_or_default());
        let rows = single_text(destination, target.check_query.to_owned())
            .await
            .map_err(|error| error.to_string())?
            .unwrap_or_default();
        steps.push(format!("{rows} | {said}"));
    }
    let kept = format!(
        "SELECT string_agg(column_name, ',' ORDER BY column_name) FROM information_schema.columns WHERE table_schema = '{}' AND table_name = 'app__items__sqlload_deletes' AND column_name NOT LIKE '\\_sqlload%' ESCAPE '\\'",
        target.schema
    );
    let kept = single_text(destination, kept)
        .await
        .map_err(|error| error.to_string())?
        .unwrap_or_default();
    steps.push(format!("tombstone columns: {kept}"));
    source
        .batch_execute("DROP TABLE public.items; DROP SCHEMA audit CASCADE")
        .await
        .map_err(|error| error.to_string())?;
    Ok(steps)
}

/// What each of [`TOMBSTONE_STEPS`] leaves under `deletes = "soft"`, each mark shown as its UTC date, then the tombstone table's own columns: item 2 marked with its tombstone's time in the run that read it, nothing more on the next, item 2 back, the late item 6 marked once it arrives, and marked again with the same time when read again, then item 3 marked by a tombstone visible late.
pub(crate) fn soft_tombstone_steps() -> Vec<String> {
    [
        "1:live,2:live,3:live,4:live,5:live | (tombstones: 0 rows soft-deleted)",
        "1:live,2:2026-11-02,3:live,4:live,5:live | (tombstones: 1 row soft-deleted)",
        "1:live,2:2026-11-02,3:live,4:live,5:live | (tombstones: 0 rows soft-deleted)",
        "1:live,2:live,3:live,4:live,5:live | (tombstones: 0 rows soft-deleted)",
        "1:live,2:live,3:live,4:live,5:live | (tombstones: 0 rows soft-deleted)",
        "1:live,2:live,3:live,4:live,5:live,6:2026-11-05 | (tombstones: 1 row soft-deleted)",
        "1:live,2:live,3:live,4:live,5:live,6:2026-11-05 | (tombstones: 1 row soft-deleted)",
        "1:live,2:live,3:2026-11-04,4:live,5:live,6:2026-11-05 | (tombstones: 2 rows soft-deleted)",
        "tombstone columns: deleted_at,id",
    ]
    .map(str::to_owned)
    .to_vec()
}

/// What each of [`TOMBSTONE_STEPS`] leaves under `deletes = "hard"`: the same rows removed rather than marked.
pub(crate) fn hard_tombstone_steps() -> Vec<String> {
    [
        "1,2,3,4,5 | (tombstones: 0 rows deleted)",
        "1,3,4,5 | (tombstones: 1 row deleted)",
        "1,3,4,5 | (tombstones: 0 rows deleted)",
        "1,2,3,4,5 | (tombstones: 0 rows deleted)",
        "1,2,3,4,5 | (tombstones: 0 rows deleted)",
        "1,2,3,4,5 | (tombstones: 1 row deleted)",
        "1,2,3,4,5 | (tombstones: 1 row deleted)",
        "1,2,4,5 | (tombstones: 2 rows deleted)",
        "tombstone columns: deleted_at,id",
    ]
    .map(str::to_owned)
    .to_vec()
}

/// One load of a files merge case with `files` written first, no SQL before it and nothing removed, expecting `expected_error` (empty for none) and `expected_plan` in its plan.
pub(crate) const fn load_step(
    files: &'static [MergeFile],
    expected_error: &'static str,
    expected_plan: &'static str,
) -> MergeStep {
    MergeStep {
        before: &[],
        files,
        removed: &[],
        loads: true,
        reload: false,
        expected_error,
        expected_plan,
    }
}

/// The `(id, v, seen)` rows of file `index` of [`run_many_files_case`]: its first and last rows share an id, which other files hold too, and `bad` gives its second row a `seen` that isn't a number.
fn generated_rows(index: usize, bad: bool) -> Vec<(i64, String, String)> {
    let at = i64::try_from(index).unwrap_or(i64::MAX);
    [(at * 3) % 50, (at * 7 + 1) % 50, (at * 3) % 50]
        .into_iter()
        .enumerate()
        .map(|(row, id)| {
            let seen = [at.to_string(), "oops".to_owned()];
            let seen = seen[usize::from(bad && row == 1)].clone();
            (id, format!("f{index}r{row}"), seen)
        })
        .collect()
}

/// Write `rows` as `folder/key.<format>`, modified at `modified_secs`.
fn write_batch_file(
    folder: &Path,
    (format, key): (&str, &str),
    rows: &[(i64, String, String)],
    modified_secs: u64,
) -> Result<(), String> {
    let path = folder.join(format!("{key}.{format}"));
    let writers: [(&str, FileBytes); 2] = [("parquet", parquet_bytes), ("csv", csv_bytes)];
    let (_, writer) = writers
        .iter()
        .find(|(name, _)| *name == format)
        .ok_or_else(|| format!("no writer for {format} files"))?;
    let bytes = writer(rows)?;
    std::fs::write(&path, bytes).map_err(|error| error.to_string())?;
    let modified = std::time::UNIX_EPOCH + std::time::Duration::from_secs(modified_secs);
    std::fs::File::options()
        .write(true)
        .open(&path)
        .and_then(|opened| opened.set_modified(modified))
        .map_err(|error| error.to_string())
}

/// Writes a batched test file's rows as one format's bytes.
type FileBytes = fn(&[(i64, String, String)]) -> Result<Vec<u8>, String>;

/// `rows` as one Parquet file of `id` and `seen` integers and `v` text.
fn parquet_bytes(rows: &[(i64, String, String)]) -> Result<Vec<u8>, String> {
    let seen: Vec<i64> = rows
        .iter()
        .map(|row| row.2.parse::<i64>().map_err(|error| error.to_string()))
        .collect::<Result<_, _>>()?;
    let columns: Vec<(&str, ArrayRef)> = vec![
        (
            "id",
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
        ),
        (
            "v",
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|row| row.1.as_str()),
            )),
        ),
        ("seen", Arc::new(Int64Array::from(seen))),
    ];
    let batch = RecordBatch::try_from_iter(columns).map_err(|error| error.to_string())?;
    let mut buffer: Vec<u8> = Vec::new();
    let mut writer = parquet::arrow::ArrowWriter::try_new(&mut buffer, batch.schema(), None)
        .map_err(|error| error.to_string())?;
    writer.write(&batch).map_err(|error| error.to_string())?;
    writer.close().map_err(|error| error.to_string())?;
    Ok(buffer)
}

/// `rows` as a CSV file with a header line.
fn csv_bytes(rows: &[(i64, String, String)]) -> Result<Vec<u8>, String> {
    let lines: Vec<String> = rows
        .iter()
        .map(|(id, v, seen)| format!("{id},{v},{seen}\n"))
        .collect();
    Ok(format!("id,v,seen\n{}", lines.concat()).into_bytes())
}

/// A project whose files connection is rooted at `root`, loading into `target` (its TOML lines) under `schema`, with one files source per `(name, folder, settings)`.
fn batch_project(
    root: &Path,
    (target, schema): (&str, &str),
    format: &str,
    sources: &[(&str, &str, &str)],
) -> String {
    let sources: Vec<String> = sources
        .iter()
        .map(|(name, folder, settings)| {
            format!(
                "[sources.{name}]\nkind = \"files\"\ndescription = \"Test table.\"\nconnection = \"files\"\npath = \"{folder}/\"\nformat = \"{format}\"\n{}\n",
                settings.replace("{name}", name)
            )
        })
        .collect();
    format!(
        "[connections.files]\nkind = \"filesystem\"\nroot = \"{}\"\n\n[connections.target]\n{target}\n\n[targets.dev]\nconnection = \"target\"\nloader_schema = \"{schema}\"\n\n{}",
        root.display(),
        sources.concat()
    )
}

/// How many `run` records the run log under `schema` holds for `table`, as text.
fn commits(schema: &str, table: &str) -> String {
    format!(
        "(SELECT CAST(count(*) AS VARCHAR) FROM {schema}._sqlload_runs WHERE table_name = '{table}' AND event = 'run')"
    )
}

/// The rows of `left` not in `right` (each a query of the same columns), counted, as text.
fn missing(left: &str, right: &str) -> String {
    format!("CAST((SELECT count(*) FROM ({left} EXCEPT ALL {right}) AS missing) AS VARCHAR)")
}

/// Load `test_case.files` into `target` under `schema` as table `batched` in one run, then into table `single` one file per run; the comparison its `expected_result` describes.
pub(crate) async fn run_batch_case(
    (target, schema): (&str, &str),
    test_case: &FileBatchTestCase,
) -> Result<Option<String>, String> {
    let directory = tempfile::tempdir().map_err(|error| error.to_string())?;
    let text = batch_project(
        directory.path(),
        (target, schema),
        test_case.format,
        &[
            ("batched", "all", test_case.settings),
            ("single", "one", test_case.settings),
        ],
    );
    let project = described_project(&text).await?;
    let destinations = connect_targets(&project)
        .await
        .map_err(|error| error.to_string())?;
    let destination = destinations
        .get("dev")
        .ok_or_else(|| "no dev destination".to_owned())?;
    for folder in ["all", "one"] {
        std::fs::create_dir_all(directory.path().join(folder))
            .map_err(|error| error.to_string())?;
    }
    let rows_of = |rows: &[(i64, &str, i64)]| -> Vec<(i64, String, String)> {
        rows.iter()
            .map(|(id, v, seen)| (*id, (*v).to_owned(), seen.to_string()))
            .collect()
    };
    for file in test_case.files {
        write_batch_file(
            &directory.path().join("all"),
            (test_case.format, file.key),
            &rows_of(file.rows),
            file.modified_secs,
        )?;
    }
    load_selected(&project, &destinations, &["batched"]).await?;
    for file in test_case.files {
        write_batch_file(
            &directory.path().join("one"),
            (test_case.format, file.key),
            &rows_of(file.rows),
            file.modified_secs,
        )?;
        load_selected(&project, &destinations, &["single"]).await?;
    }
    let rows = |table: &str| {
        format!(
            "SELECT id, v, seen, regexp_replace(_sqlload_source_file, '^.*/', '') FROM {schema}.{table}"
        )
    };
    let (batched, single) = (rows("batched"), rows("single"));
    let query = format!(
        "SELECT {} || '|' || {} || '|' || (SELECT string_agg(CAST(id AS VARCHAR) || ':' || CAST(v AS VARCHAR), ',' ORDER BY id, v) FROM {schema}.batched) || '|' || {} || '|' || {}",
        missing(&batched, &single),
        missing(&single, &batched),
        commits(schema, "batched"),
        commits(schema, "single")
    );
    single_text(destination, query)
        .await
        .map_err(|error| error.to_string())
}

/// Load `test_case.files` generated files into DuckDB as table `batched` (with a bad file first, then fixed, when it has one; after the failed load, the files its run log records) and once more with nothing new, then as table `appended`, every row; the two checks its expected fields describe.
pub(crate) async fn run_many_files_case(
    test_case: &ManyFilesTestCase,
) -> Result<(String, Option<String>), String> {
    let directory = tempfile::tempdir().map_err(|error| error.to_string())?;
    let folder = directory.path().join("all");
    std::fs::create_dir_all(&folder).map_err(|error| error.to_string())?;
    let text = batch_project(
        directory.path(),
        ("kind = \"duckdb\"\ndatabase = \":memory:\"", "raw"),
        test_case.format,
        &[
            ("batched", "all", test_case.settings),
            ("appended", "all", "write_strategy = \"append\""),
        ],
    );
    let project = described_project(&text).await?;
    let destinations = connect_targets(&project)
        .await
        .map_err(|error| error.to_string())?;
    let destination = destinations
        .get("dev")
        .ok_or_else(|| "no dev destination".to_owned())?;
    let write = |index: usize, bad: bool| {
        write_batch_file(
            &folder,
            (test_case.format, &format!("f{index:05}")),
            &generated_rows(index, bad),
            1_000_000 + index as u64,
        )
    };
    for index in 0..test_case.files {
        write(index, test_case.bad_files.contains(&index))?;
    }
    let mut after_error = String::new();
    for bad in test_case.bad_files {
        let error = load_selected(&project, &destinations, &["batched"])
            .await
            .err()
            .unwrap_or_default();
        assert!(
            error.contains(test_case.expected_error),
            "{}: {error}",
            test_case.description
        );
        let state = format!(
            "SELECT (SELECT CAST(sum(json_array_length(record_json, '$.files')) AS VARCHAR) FROM raw._sqlload_runs WHERE table_name = 'batched' AND event = 'run') || '|' || {}",
            commits("raw", "batched")
        );
        after_error = single_text(destination, state)
            .await
            .map_err(|error| error.to_string())?
            .unwrap_or_default();
        write(*bad, false)?;
    }
    load_selected(&project, &destinations, &["batched"]).await?;
    load_selected(&project, &destinations, &["batched"]).await?;
    load_selected(&project, &destinations, &["appended"]).await?;
    let merged = "SELECT id, v, seen FROM raw.batched";
    let oracle = "SELECT id, v, seen FROM (SELECT id, v, seen, row_number() OVER (PARTITION BY id ORDER BY _sqlload_source_file DESC, _sqlload_source_row DESC) AS newest FROM raw.appended) AS ranked WHERE newest = 1";
    let query = format!(
        "SELECT {} || '|' || {} || '|' || (SELECT CAST(count(*) AS VARCHAR) FROM raw.batched) || '|' || {} || '|' || (SELECT CAST(sum(CAST(row_count AS BIGINT)) AS VARCHAR) FROM raw._sqlload_runs WHERE table_name = 'batched' AND event = 'run')",
        missing(merged, oracle),
        missing(oracle, merged),
        commits("raw", "batched")
    );
    let result = single_text(destination, query)
        .await
        .map_err(|error| error.to_string())?;
    Ok((after_error, result))
}

/// Rows of key 1 with `k` 5; then, in one load, a file without `k` updating key 1, and a file whose first batch (65,536 rows, as SQLLoad reads a file) lacks `k` and whose last row has it.
pub(crate) fn widening_steps() -> &'static [MergeStep] {
    let mut widening: String = (10..65_546)
        .map(|id| format!("{{\"id\":{id},\"v\":\"b\"}}\n"))
        .collect();
    widening.push_str("{\"id\":99999999,\"v\":\"b\",\"k\":7}\n");
    let files: &'static [MergeFile] = Box::leak(Box::new([
        MergeFile {
            key: "a.ndjson",
            contents: "{\"id\":1,\"v\":\"a\",\"k\":5}\n",
            modified_secs: 1_000,
        },
        MergeFile {
            key: "b.ndjson",
            contents: "{\"id\":1,\"v\":\"x\"}\n",
            modified_secs: 2_000,
        },
        MergeFile {
            key: "c.ndjson",
            contents: Box::leak(widening.into_boxed_str()),
            modified_secs: 3_000,
        },
    ]));
    Box::leak(Box::new([
        load_step(&files[..1], "", ""),
        load_step(&files[1..], "", ""),
    ]))
}
