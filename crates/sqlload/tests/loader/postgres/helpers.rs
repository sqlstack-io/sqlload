use std::collections::BTreeMap;

use sqlload::adapters::dispatch::models::Destination;
use sqlload::loader::main::apply_project::apply_project;
use sqlload::loader::main::connect_targets::connect_targets;
use sqlload::loader::main::load_tables::load_tables;
use sqlload::loader::main::plan_project::plan_project;
use sqlload::loader::main::render_plan::render_plan;
use sqlload::loader::models::{LoadRun, PlanOptions};
use sqlload::project::models::ProjectConfig;
use sqlload_testkit::pgbouncer::main::start_pgbouncer::start_pgbouncer;
use sqlload_testkit::postgres::constants::{DATABASE, PASSWORD, USER};
use sqlload_testkit::postgres::main::connect::connect;
use sqlload_testkit::postgres::main::start_postgres::start_postgres;
use sqlload_testkit::postgres::main::start_postgres_version::start_postgres_version;
use sqlload_testkit::postgres::models::Postgres;
use sqlload_testkit::ssh::main::behind_bastion::behind_bastion;
use sqlload_testkit::ssh::main::start_bastion::start_bastion;
use tokio_postgres::Client;

use crate::helpers::{
    cdc_project, described_project, duckdb_text, run_async, run_sqlload, ssh_settings, step,
};
use crate::test_types::{CdcScenarioTestCase, CdcStep};

/// A `public.shops` source, and a `mart.shops` target holding one row, owned by the role `Loader Team` the signed-in user is in, whose trigger holds each write asleep for five minutes. `public.await_asleep()` waits up to a minute for another session's statement to sleep, returning whether one did.
const SLOW_TARGET_SETUP: &str = "
CREATE TABLE public.shops (code text, city text);
INSERT INTO public.shops VALUES ('L1', 'Leeds');
CREATE SCHEMA mart;
CREATE TABLE mart.shops (code text, city text);
INSERT INTO mart.shops VALUES ('OLD', 'Nowhere');
CREATE FUNCTION mart.slow_write() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(300); RETURN NULL; END $$;
CREATE TRIGGER slow_write BEFORE INSERT ON mart.shops FOR EACH STATEMENT EXECUTE FUNCTION mart.slow_write();
CREATE ROLE \"Loader Team\";
GRANT \"Loader Team\" TO sqlload;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO \"Loader Team\";
GRANT USAGE, CREATE ON SCHEMA mart TO \"Loader Team\";
ALTER TABLE mart.shops OWNER TO \"Loader Team\";
CREATE FUNCTION public.await_asleep() RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
  FOR i IN 1..600 LOOP
    PERFORM pg_stat_clear_snapshot();
    IF EXISTS (SELECT 1 FROM pg_stat_activity WHERE wait_event = 'PgSleep' AND pid <> pg_backend_pid()) THEN
      RETURN true;
    END IF;
    PERFORM pg_sleep(0.1);
  END LOOP;
  RETURN false;
END $$;
";

/// How many statements are asleep in `pg_sleep`.
const ASLEEP: &str =
    "SELECT CAST(count(*) AS VARCHAR) FROM pg_stat_activity WHERE wait_event = 'PgSleep'";

/// The project: the test database's `public` tables loaded into its `mart` schema, through a Postgres target on the same connection.
pub(crate) fn project_text(port: u16) -> String {
    format!(
        r#"
[connections.app_pg]
kind = "postgres"
host = "127.0.0.1"
port = {port}
user = "sqlload"
password = "sqlload"
dbname = "app"

[targets.mart]
connection = "app_pg"
loader_schema = "mart"

[sources.app]
kind = "postgres"
connection = "app_pg"
include = ["public.*"]
table_name = "{{table}}"

[sources.app.tables."public.accounts"]
description = "Test accounts."
write_strategy = "merge"
unique_key = "{{primary_key}}"
cursor_column = "updated_at"

[sources.app.tables."public.events"]
description = "Test events."
write_strategy = "delete_insert"
cursor_column = "at"

[sources.app.tables."public.visits"]
description = "Test visits."
write_strategy = "append"
cursor_column = "at"
append_cursor_inclusive = false

[sources.app.tables."public.stores"]
description = "Test stores."
write_strategy = "replace"

[sources.app.tables."public.keys_src"]
description = "Test text cursor, ICU-collated in the source."
write_strategy = "append"
cursor_column = "k"
append_cursor_inclusive = false

[sources.app.tables."public.keys_dst"]
description = "Test text cursor, ICU-collated in the target."
write_strategy = "append"
cursor_column = "k"
append_cursor_inclusive = false
"#
    )
}

/// Plan, apply and load once with `options`: `ok` or the first failed table's error; the plan's lines when it fails, as the error.
pub(crate) async fn load_once(
    project: &ProjectConfig,
    destinations: &BTreeMap<String, Destination>,
    options: &PlanOptions,
) -> Result<String, String> {
    let plan = plan_project(project, destinations, options)
        .await
        .map_err(|error| error.to_string())?;
    let (lines, ok) = render_plan(&plan, true);
    ok.then_some(()).ok_or_else(|| lines.join("\n"))?;
    apply_project(&plan, destinations)
        .await
        .map_err(|error| error.to_string())?;
    let run = LoadRun {
        project,
        destinations,
        host: None,
        options,
    };
    let failures: Vec<String> = load_tables(&run, &plan, None, (None, None))
        .await
        .into_iter()
        .filter_map(|outcome| outcome.loaded.err())
        .collect();
    Ok(failures.first().cloned().unwrap_or_else(|| "ok".to_owned()))
}

/// The single text value `query` returns, `NULL` for NULL.
pub(crate) async fn text(client: &Client, query: &str) -> Result<String, String> {
    client
        .query_one(query, &[])
        .await
        .and_then(|row| row.try_get::<_, Option<String>>(0))
        .map(|value| value.unwrap_or_else(|| "NULL".to_owned()))
        .map_err(|error| format!("{query}: {error}"))
}

/// The test database's `public` tables loaded through `target`'s connection into its `mart` schema, each with checks.
pub(crate) fn checks_project_text(port: u16, target: &str) -> String {
    format!(
        r#"
[connections.app_pg]
kind = "postgres"
host = "127.0.0.1"
port = {port}
user = "sqlload"
password = "sqlload"
dbname = "app"

[connections.local]
kind = "duckdb"
database = ":memory:"

[targets.out]
connection = "{target}"
loader_schema = "mart"

[sources.app]
kind = "postgres"
connection = "app_pg"
include = ["public.*"]
table_name = "{{table}}"

[sources.app.tables."public.customers"]
write_strategy = "replace"
checks = {{ unique = ["ID"], not_null = ["EMAIL"], min_rows = 1, max_row_drop = "50%" }}

[sources.app.tables."public.events"]
write_strategy = "append"
cursor_column = "at"
append_cursor_inclusive = false
checks = {{ unique = ["event_id"], not_null = ["kind"] }}

[sources.app.tables."public.tags"]
write_strategy = "replace"
checks = {{ min_rows = 5, warn = ["min_rows"] }}
"#
    )
}

/// Run `test_case` in a fresh Postgres server of its version set up by `setup`, each step against the DuckDB file, and return its check query's result.
pub(crate) fn run_cdc_scenario(
    test_case: &CdcScenarioTestCase,
    setup: &str,
) -> Result<String, String> {
    let mut observed = String::new();
    let result = &mut observed;
    run_async(|| async move {
        let postgres = start_postgres_version(test_case.tag).await?;
        let client = connect(&postgres).await?;
        client
            .batch_execute(setup)
            .await
            .map_err(|error| error.to_string())?;
        let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
        let database = folder.path().join("out.duckdb");
        let config = folder.path().join("sqlload.toml");
        let project = cdc_project(postgres.port, &database)
            + &test_case
                .extra_config
                .replace("{port}", &postgres.port.to_string());
        std::fs::write(&config, project).map_err(|error| error.to_string())?;
        for (index, step) in test_case.steps.iter().enumerate() {
            client
                .batch_execute(step.source_change)
                .await
                .map_err(|error| error.to_string())?;
            let (success, output) =
                run_sqlload(&config, step.args, (step.crash_at, test_case.spill_bytes))?;
            assert_eq!(
                success, step.expected_success,
                "{}: step {index} {:?}\n{output}",
                test_case.description, step.args
            );
            assert!(
                output.contains(step.expected_output),
                "{}: step {index} {:?} output lacks {:?}\n{output}",
                test_case.description,
                step.args,
                step.expected_output
            );
        }
        *result = duckdb_text(&database, test_case.check_query)?;
        Ok(())
    })?;
    Ok(observed)
}

/// A source capturing `crm."Contacts"` under dlt's names, so its columns `ContactID`, `Full Name` and `IsActive` load as `contact_id`, `full_name` and `is_active`.
pub(crate) const DLT_CRM_SOURCE: &str = r#"
[sources.crm]
kind = "postgres_cdc"
connection = "pg"
include = ["crm.*"]
compat = "dlt"
"#;

const CRM: &[&str] = &["load", "crm"];

/// The table, its snapshot, then a transaction inserting, updating and deleting a contact, and a re-run of nothing.
pub(crate) const DLT_CRM: [CdcStep; 3] = [
    step(
        r#"
CREATE SCHEMA crm;
CREATE TABLE crm."Contacts" ("ContactID" int8 PRIMARY KEY, "Full Name" text, "IsActive" boolean);
INSERT INTO crm."Contacts" VALUES (1, 'Ann', true), (2, 'Bo', true);
"#,
        CRM,
        "",
        (true, "loaded"),
    ),
    step(
        r#"
BEGIN;
INSERT INTO crm."Contacts" VALUES (3, 'Cy', false);
UPDATE crm."Contacts" SET "Full Name" = 'Ann B' WHERE "ContactID" = 1;
DELETE FROM crm."Contacts" WHERE "ContactID" = 2;
COMMIT;
"#,
        CRM,
        "",
        (true, "Completed"),
    ),
    step("", CRM, "", (true, "0 rows")),
];

/// Each contact under its loaded names, with its last change and whether it is deleted.
pub(crate) const DLT_CRM_CHECK: &str = "SELECT string_agg(contact_id || ':' || full_name || ':' || is_active || ':' || _sqlload_op || ':' || (_sqlload_deleted_at IS NOT NULL), ',' ORDER BY contact_id) FROM raw.crm__contacts";

/// Sources beside the `postgres_cdc` ones that `load --follow` must refuse to follow with: a source read whole, one with no `write_strategy`, and a `postgres_cdc` source with a table that does not plan.
pub(crate) const PLAIN_SOURCE: &str = r#"
[sources.plain]
kind = "postgres"
connection = "pg"
include = ["public.items"]
write_strategy = "replace"

[sources.plain.tables."public.items"]
description = "Items, read whole."

[sources.unset]
kind = "postgres"
connection = "pg"
include = ["public.orders"]

[sources.half]
kind = "postgres_cdc"
connection = "pg"
include = ["public.items", "public.orders"]
publication = "half_pub"

[sources.half.tables."public.orders"]
description = "Orders, captured."
columns = { tags = "text" }

[sources.half.tables."public.items"]
description = "Items, keyed by a column outside the primary key."
unique_key = ["name"]
"#;

/// Each way `load --follow` refuses to start, and a `--max-duration` without it.
pub(crate) const FOLLOW_REFUSED: [CdcStep; 6] = [
    step(
        "",
        &["load", "app", "unset", "--follow", "--max-duration", "3s"],
        "",
        (
            false,
            "since the replication slot would move past the changes of one left out; fix the errors above, or leave them out to follow the rest: --exclude unset",
        ),
    ),
    step(
        "",
        &["load", "half", "--follow", "--max-duration", "3s"],
        "",
        (
            false,
            "fix the errors above, or leave them out to follow the rest: the failing tables of half in exclude under [sources.half]",
        ),
    ),
    step(
        "",
        &["load", "app", "log", "--follow"],
        "",
        (
            false,
            "load --follow follows one postgres_cdc source per process",
        ),
    ),
    step(
        "",
        &["load", "app", "plain", "--follow"],
        "",
        (
            false,
            "plain__items is not captured, so load them without --follow, or leave them out: --exclude plain__items",
        ),
    ),
    step(
        "",
        &["plan", "app", "--follow"],
        "",
        (false, "--follow and --max-duration apply to load only"),
    ),
    step(
        "",
        &["load", "app", "--max-duration", "3s"],
        "",
        (false, "--follow"),
    ),
];

/// A Postgres server that accepts each connection and answers nothing, closing it after `held`: a source whose connection is slow, then fails. Returns its port.
pub(crate) fn silent_server(held: std::time::Duration) -> Result<u16, String> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").map_err(|error| error.to_string())?;
    let port = listener
        .local_addr()
        .map_err(|error| error.to_string())?
        .port();
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            std::thread::spawn(move || {
                std::thread::sleep(held);
                drop(stream);
            });
        }
    });
    Ok(port)
}

/// Three tables on each of [`two_servers`], every row naming its server.
const HOST_TABLES: &str = "
CREATE TABLE public.items (id int8 PRIMARY KEY, server text);
INSERT INTO public.items SELECT i, '{server}' FROM generate_series(1, 3) AS s(i);
CREATE TABLE public.extras (id int8 PRIMARY KEY, server text);
INSERT INTO public.extras SELECT * FROM public.items;
CREATE TABLE public.more (id int8 PRIMARY KEY, server text);
INSERT INTO public.more SELECT * FROM public.items;
";

/// The servers a [`hosts_project`] load read its three tables from, comma-separated.
const SERVERS_LOADED: &str = "SELECT string_agg(DISTINCT server, ',' ORDER BY server) FROM (SELECT server FROM raw.app__items UNION ALL SELECT server FROM raw.app__extras UNION ALL SELECT server FROM raw.app__more)";

/// Two servers, `a` and `b`, each holding [`HOST_TABLES`] with its own name.
pub(crate) async fn two_servers() -> Result<[sqlload_testkit::postgres::models::Postgres; 2], String>
{
    let servers = [
        sqlload_testkit::postgres::main::start_postgres::start_postgres().await?,
        sqlload_testkit::postgres::main::start_postgres::start_postgres().await?,
    ];
    for (postgres, name) in servers.iter().zip(["a", "b"]) {
        connect(postgres)
            .await?
            .batch_execute(&HOST_TABLES.replace("{server}", name))
            .await
            .map_err(|error| error.to_string())?;
    }
    Ok(servers)
}

/// A project reading `kind` source `app` with `source_settings` from both `servers` as `host = "a,b"`, with the connection's `settings`, into the DuckDB file `database`, three tables at once.
pub(crate) fn hosts_project(
    servers: &[sqlload_testkit::postgres::models::Postgres; 2],
    (kind, source_settings): (&str, &str),
    settings: &str,
    database: &std::path::Path,
) -> String {
    format!(
        r#"
concurrency = 3

[connections.app_pg]
kind = "postgres"
host = "a,b"
hostaddr = "127.0.0.1,127.0.0.1"
port = "{a},{b}"
{settings}
user = "sqlload"
password = "{password}"
dbname = "app"

[connections.local]
kind = "duckdb"
database = "{database}"

[targets.dev]
connection = "local"
loader_schema = "raw"

[sources.app]
kind = "{kind}"
connection = "app_pg"
include = ["public.*"]
{source_settings}
"#,
        a = servers[0].port,
        b = servers[1].port,
        password = sqlload_testkit::postgres::constants::PASSWORD,
        database = database.display(),
    )
}

/// The servers a [`hosts_project`] load into `database` read from, comma-separated; empty when it loaded nothing.
pub(crate) fn servers_loaded(database: &std::path::Path) -> String {
    duckdb_text(database, SERVERS_LOADED).unwrap_or_default()
}

/// Which of [`two_servers`] hold a replication slot, by name, comma-separated.
pub(crate) async fn slot_servers(clients: &[Client]) -> Result<String, String> {
    let mut named: Vec<String> = Vec::new();
    for (client, name) in clients.iter().zip(["a", "b"]) {
        let count = text(client, "SELECT count(*)::text FROM pg_replication_slots").await?;
        named.extend((count != "0").then(|| name.to_owned()));
    }
    Ok(named.join(","))
}

/// Drop every replication slot on the servers `clients` are on.
pub(crate) async fn drop_slots(clients: &[Client]) -> Result<(), String> {
    for client in clients {
        client
            .batch_execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots")
            .await
            .map_err(|error| error.to_string())?;
    }
    Ok(())
}

/// A load appending `public.shops` into `mart.shops`, whose trigger holds each write asleep for five minutes, with the connection's `settings`, cancelled once its write is asleep: whether it was cancelled asleep; the load's outcome and the codes `mart.shops` holds, as `outcome / codes`; whether it ended within a minute; and how many statements are still asleep.
pub(crate) async fn cancelled_slow_write(
    settings: &str,
) -> Result<(bool, String, bool, String), String> {
    use sqlload::load_cancel::models::LoadCancel;
    use std::time::{Duration, Instant};
    let postgres = start_postgres().await?;
    let client = connect(&postgres).await?;
    client
        .batch_execute(SLOW_TARGET_SETUP)
        .await
        .map_err(|error| error.to_string())?;
    let connections = project_text(postgres.port).replacen(
        "dbname = \"app\"\n",
        &format!("dbname = \"app\"\n{settings}"),
        1,
    );
    let connections = connections
        .split("[sources.app]")
        .next()
        .unwrap_or_default();
    let project = described_project(&format!(
        "{connections}[sources.app]\nkind = \"postgres\"\nconnection = \"app_pg\"\ninclude = [\"public.shops\"]\ntable_name = \"{{table}}\"\nwrite_strategy = \"append\"\n"
    ))
    .await?;
    let destinations = connect_targets(&project)
        .await
        .map_err(|error| error.to_string())?;
    let cancel = LoadCancel::default();
    let options = PlanOptions {
        cancel: Some(cancel.clone()),
        ..PlanOptions::default()
    };
    let watcher = connect(&postgres).await?;
    let canceller = tokio::spawn(async move {
        let asleep = text(&watcher, "SELECT CAST(public.await_asleep() AS VARCHAR)").await;
        cancel.cancel();
        asleep
    });
    let started = Instant::now();
    let loaded = load_once(&project, &destinations, &options).await?;
    let stopped_soon = started.elapsed() < Duration::from_secs(60);
    let cancelled_asleep = canceller.await.map_err(|error| error.to_string())??;
    let codes = text(
        &client,
        "SELECT string_agg(code, ',' ORDER BY code) FROM mart.shops",
    )
    .await?;
    Ok((
        cancelled_asleep == "true",
        format!("{loaded} / {codes}"),
        stopped_soon,
        text(&client, ASLEEP).await?,
    ))
}

/// `public.await_waiting()` waits up to a minute for another session's statement to sleep or wait on a lock, returning whether one did.
const AWAIT_WAITING_SETUP: &str = "
CREATE TABLE public.shops (code text, city text);
INSERT INTO public.shops VALUES ('L1', 'Leeds');
CREATE FUNCTION public.await_waiting() RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
  FOR i IN 1..600 LOOP
    PERFORM pg_stat_clear_snapshot();
    IF EXISTS (SELECT 1 FROM pg_stat_activity WHERE (wait_event = 'PgSleep' OR wait_event_type = 'Lock') AND pid <> pg_backend_pid()) THEN
      RETURN true;
    END IF;
    PERFORM pg_sleep(0.1);
  END LOOP;
  RETURN false;
END $$;
";

/// A role, `Loader Team`, the signed-in user is in, that may read `public.shops`.
pub(crate) const LOADER_TEAM: &str = "CREATE ROLE \"Loader Team\"; GRANT \"Loader Team\" TO sqlload; GRANT SELECT ON public.shops TO \"Loader Team\";";

/// The name the server has on the bastion's network, which only the bastion resolves.
const BASTION_HOST: &str = "db-cancel";

/// What a cancelled load's outcome says.
const LOAD_CANCELLED: &str = "the load was cancelled";

/// How many statements are asleep in `pg_sleep` or waiting on a lock.
const WAITING: &str = "SELECT CAST(count(*) AS VARCHAR) FROM pg_stat_activity WHERE wait_event = 'PgSleep' OR wait_event_type = 'Lock'";

/// A load appending the Postgres source table `table` after `setup` (`public.shops` is there), with the connection's `settings`, while another session stays in `lock`, cancelled once a statement of it sleeps or waits on a lock: as [`cancelled_read_on`] reports it.
pub(crate) async fn cancelled_slow_read(
    setup: &str,
    settings: &str,
    lock: &str,
    table: &str,
) -> Result<(String, String), String> {
    let postgres = start_postgres().await?;
    let connections = project_text(postgres.port).replacen(
        "dbname = \"app\"\n",
        &format!("dbname = \"app\"\n{settings}"),
        1,
    );
    cancelled_read_on(&postgres, &connections, (setup, lock, table)).await
}

/// [`cancelled_slow_read`] of a server the load reaches only through a bastion, with the connection's `settings` (its `ssh`, `SSH_PORT` and `KEYS` standing for the bastion's port and key folder, see [`ssh_settings`]), no other session holding a lock.
pub(crate) async fn cancelled_read_through_bastion(
    setup: &str,
    settings: &str,
    table: &str,
) -> Result<(String, String), String> {
    let bastion = start_bastion().await?;
    let postgres = start_postgres().await?;
    behind_bastion(&bastion, postgres.container.id(), BASTION_HOST)?;
    let connections = project_text(postgres.port)
        .replacen(
            "dbname = \"app\"\n",
            &format!("dbname = \"app\"\n{}", ssh_settings(settings, &bastion, "")),
            1,
        )
        .replacen(
            "host = \"127.0.0.1\"",
            &format!("host = \"{BASTION_HOST}\""),
            1,
        )
        .replacen(&format!("port = {}", postgres.port), "port = 5432", 1);
    cancelled_read_on(&postgres, &connections, (setup, "SELECT 1", table)).await
}

/// `public.shops`, the view `public.slow_shops` whose rows each sleep five minutes, and `public.await_sleeping(n)`, which waits up to a minute for `n` other sessions' statements to sleep, returning whether they did.
const POOLED_SETUP: &str = "
CREATE TABLE public.shops (code text, city text);
INSERT INTO public.shops VALUES ('L1', 'Leeds');
CREATE VIEW public.slow_shops AS SELECT code, city FROM public.shops CROSS JOIN LATERAL (SELECT pg_sleep(300)) AS s;
CREATE FUNCTION public.await_sleeping(n int) RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
  FOR i IN 1..600 LOOP
    PERFORM pg_stat_clear_snapshot();
    IF (SELECT count(*) FROM pg_stat_activity WHERE wait_event = 'PgSleep' AND pid <> pg_backend_pid()) >= n THEN
      RETURN true;
    END IF;
    PERFORM pg_sleep(0.1);
  END LOOP;
  RETURN false;
END $$;
";

/// A load appending `public.slow_shops` through PgBouncer in `pool_mode`, while another client of the same PgBouncer, signed in as the same user, sleeps in its own statement, cancelled once both statements sleep: whether the load's outcome is exactly the cancel, whether it ended within a minute, whether the other client's statement still runs, and how many statements still sleep; and the load's whole outcome.
pub(crate) async fn cancelled_read_beside_pooled(
    pool_mode: &str,
) -> Result<(String, String), String> {
    use sqlload::load_cancel::models::LoadCancel;
    use std::time::Duration;
    let postgres = start_postgres().await?;
    let pooler = start_pgbouncer(&postgres, pool_mode).await?;
    let client = connect(&postgres).await?;
    client
        .batch_execute(POOLED_SETUP)
        .await
        .map_err(|error| error.to_string())?;
    let (other, connection) = tokio_postgres::connect(
        &format!(
            "host=127.0.0.1 port={} user={USER} password={PASSWORD} dbname={DATABASE}",
            pooler.port
        ),
        tokio_postgres::NoTls,
    )
    .await
    .map_err(|error| error.to_string())?;
    tokio::spawn(connection);
    let other_sleep =
        tokio::spawn(async move { other.simple_query("SELECT pg_sleep(120)").await.is_ok() });
    let connections = project_text(pooler.port);
    let connections = connections
        .split("[sources.app]")
        .next()
        .unwrap_or_default();
    let project = described_project(&format!(
        "{connections}[sources.app]\nkind = \"postgres\"\nconnection = \"app_pg\"\ninclude = [\"public.slow_shops\"]\ntable_name = \"{{table}}\"\nwrite_strategy = \"append\"\n"
    ))
    .await?;
    let destinations = connect_targets(&project)
        .await
        .map_err(|error| error.to_string())?;
    let cancel = LoadCancel::default();
    let options = PlanOptions {
        cancel: Some(cancel.clone()),
        ..PlanOptions::default()
    };
    let watcher = connect(&postgres).await?;
    let canceller = tokio::spawn(async move {
        let sleeping = text(&watcher, "SELECT CAST(public.await_sleeping(2) AS VARCHAR)").await;
        cancel.cancel();
        sleeping
    });
    let loaded = tokio::time::timeout(
        Duration::from_secs(60),
        load_once(&project, &destinations, &options),
    )
    .await
    .map(|loaded| loaded.unwrap_or_else(|outcome| outcome));
    let stopped_soon = loaded.is_ok();
    let outcome = loaded.unwrap_or_else(|_| "still running after a minute".to_owned());
    let both_slept = canceller.await.map_err(|error| error.to_string())??;
    let other_running = !other_sleep.is_finished();
    let sleeping = text(&client, WAITING).await?;
    let reported = outcome == LOAD_CANCELLED;
    drop(postgres);
    drop(pooler);
    let result = format!(
        "both slept: {both_slept}, reported the cancel: {reported}, within a minute: {stopped_soon}, other client still running: {other_running}, still sleeping: {sleeping}"
    );
    Ok((result, outcome))
}

/// `public.slow_items`, a view of `public.items` whose rows each sleep five minutes once the sequence `public.armed` is past 1, and `public.await_waiting()` (see [`AWAIT_WAITING_SETUP`]).
const KEY_SCAN_SETUP: &str = "
CREATE TABLE public.items (id int PRIMARY KEY, name text, updated_at timestamptz);
INSERT INTO public.items VALUES (1, 'one', '2026-01-01'), (2, 'two', '2026-01-02');
CREATE SEQUENCE public.armed;
CREATE VIEW public.slow_items AS SELECT id, name, updated_at FROM public.items CROSS JOIN LATERAL (SELECT CASE WHEN (SELECT last_value FROM public.armed) > 1 THEN pg_sleep(300) END) AS s;
";

/// Arms `public.armed` whenever rows land in `mart.slow_items`; sequences are not transactional, so the source sees it at once.
const ARM_ON_MERGE: &str = "
CREATE FUNCTION mart.arm() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM setval('public.armed', 2); RETURN NULL; END $$;
CREATE TRIGGER arm AFTER INSERT OR UPDATE ON mart.slow_items FOR EACH STATEMENT EXECUTE FUNCTION mart.arm();
INSERT INTO public.items VALUES (3, 'three', '2026-01-03');
";

/// A `--sync-deletes` merge of `public.slow_items` into `mart.slow_items`, after a first load made the table, whose key scan sleeps (the merge arms the view, see [`ARM_ON_MERGE`]), cancelled once it sleeps: whether it was cancelled sleeping, whether the outcome is exactly the cancel, whether it ended within a minute, and how many statements still sleep; and the load's whole outcome. A load still running after a minute is dropped, so a cancel that misses the scan fails the test rather than hanging it.
pub(crate) async fn cancelled_key_scan() -> Result<(String, String), String> {
    use sqlload::load_cancel::models::LoadCancel;
    use std::time::Duration;
    let postgres = start_postgres().await?;
    let client = connect(&postgres).await?;
    client
        .batch_execute(&format!("{AWAIT_WAITING_SETUP}{KEY_SCAN_SETUP}"))
        .await
        .map_err(|error| error.to_string())?;
    let connections = project_text(postgres.port);
    let connections = connections
        .split("[sources.app]")
        .next()
        .unwrap_or_default();
    let project = described_project(&format!(
        "{connections}[sources.app]\nkind = \"postgres\"\nconnection = \"app_pg\"\ninclude = [\"public.slow_items\"]\ntable_name = \"{{table}}\"\n\n[sources.app.tables.\"public.slow_items\"]\nwrite_strategy = \"merge\"\nunique_key = [\"id\"]\ncursor_column = \"updated_at\"\ndeletes = \"hard\"\n"
    ))
    .await?;
    let destinations = connect_targets(&project)
        .await
        .map_err(|error| error.to_string())?;
    let first = load_once(&project, &destinations, &PlanOptions::default()).await?;
    client
        .batch_execute(ARM_ON_MERGE)
        .await
        .map_err(|error| format!("after the first load ({first}): {error}"))?;
    let cancel = LoadCancel::default();
    let options = PlanOptions {
        cancel: Some(cancel.clone()),
        sync_deletes: true,
        ..PlanOptions::default()
    };
    let watcher = connect(&postgres).await?;
    let canceller = tokio::spawn(async move {
        let waiting = text(&watcher, "SELECT CAST(public.await_waiting() AS VARCHAR)").await;
        cancel.cancel();
        waiting
    });
    let loaded = tokio::time::timeout(
        Duration::from_secs(60),
        load_once(&project, &destinations, &options),
    )
    .await
    .map(|loaded| loaded.unwrap_or_else(|outcome| outcome));
    let stopped_soon = loaded.is_ok();
    let outcome = loaded.unwrap_or_else(|_| "still running after a minute".to_owned());
    let cancelled_waiting = canceller.await.map_err(|error| error.to_string())??;
    let waiting = text(&client, WAITING).await?;
    let reported = outcome == LOAD_CANCELLED;
    let result = format!(
        "cancelled while waiting: {cancelled_waiting}, reported the cancel: {reported}, within a minute: {stopped_soon}, still waiting: {waiting}"
    );
    Ok((result, outcome))
}

/// A load appending `postgres`'s source table `table` after `setup`, through `connections` (a project's connections, whose `app_pg` reaches `postgres`), while another session stays in `lock`, cancelled once a statement of it sleeps or waits on a lock: whether it was cancelled waiting, whether the load's outcome is exactly the cancel (a plan it stopped is that error too), whether it ended within a minute, and how many statements still sleep or wait; and the load's whole outcome. A load still running after a minute is dropped, so a cancel that misses fails the test rather than hanging it.
async fn cancelled_read_on(
    postgres: &Postgres,
    connections: &str,
    (setup, lock, table): (&str, &str, &str),
) -> Result<(String, String), String> {
    use sqlload::load_cancel::models::LoadCancel;
    use std::time::Duration;
    let client = connect(postgres).await?;
    client
        .batch_execute(&format!("{AWAIT_WAITING_SETUP}{setup}"))
        .await
        .map_err(|error| error.to_string())?;
    let locker = connect(postgres).await?;
    locker
        .batch_execute(lock)
        .await
        .map_err(|error| error.to_string())?;
    let connections = connections
        .split("[sources.app]")
        .next()
        .unwrap_or_default();
    let project = described_project(&format!(
        "{connections}[sources.app]\nkind = \"postgres\"\nconnection = \"app_pg\"\ninclude = [\"{table}\"]\ntable_name = \"{{table}}\"\nwrite_strategy = \"append\"\n"
    ))
    .await?;
    let destinations = connect_targets(&project)
        .await
        .map_err(|error| error.to_string())?;
    let cancel = LoadCancel::default();
    let options = PlanOptions {
        cancel: Some(cancel.clone()),
        ..PlanOptions::default()
    };
    let watcher = connect(postgres).await?;
    let canceller = tokio::spawn(async move {
        let waiting = text(&watcher, "SELECT CAST(public.await_waiting() AS VARCHAR)").await;
        cancel.cancel();
        waiting
    });
    let loaded = tokio::time::timeout(
        Duration::from_secs(60),
        load_once(&project, &destinations, &options),
    )
    .await
    .map(|loaded| loaded.unwrap_or_else(|outcome| outcome));
    let stopped_soon = loaded.is_ok();
    let outcome = loaded.unwrap_or_else(|_| "still running after a minute".to_owned());
    let cancelled_waiting = canceller.await.map_err(|error| error.to_string())??;
    let waiting = text(&client, WAITING).await?;
    drop(locker);
    let reported = outcome == LOAD_CANCELLED;
    let result = format!(
        "cancelled while waiting: {cancelled_waiting}, reported the cancel: {reported}, within a minute: {stopped_soon}, still waiting: {waiting}"
    );
    Ok((result, outcome))
}
