use sqlload::loader::main::connect_targets::connect_targets;
use sqlload::loader::models::PlanOptions;
use sqlload_testkit::postgres::constants::PASSWORD;
use sqlload_testkit::postgres::main::connect::connect;
use sqlload_testkit::postgres::main::start_postgres::start_postgres;
use sqlload_testkit::postgres::main::start_postgres_tls::start_postgres_tls;

use crate::helpers::{described_project, run_async, run_sqlload, words};
use crate::merge_helpers::run_merge_case;
use crate::merge_helpers::{MERGE_FAIL_SETTINGS, MERGE_SETTINGS};
use crate::postgres_helpers::{cancelled_slow_write, load_once, project_text, text};
use crate::test_files_to_duckdb::{MERGE_CHECK, MERGE_SORT_SETTINGS, MONDAY};
use crate::test_types::{FilesMergeTestCase, MergeFile, MergeStep};
use crate::test_types::{PostgresTargetTestCase, TargetRoleTestCase, TargetTlsTestCase};

const SETUP: &str = "
CREATE TABLE public.accounts (id int8 PRIMARY KEY, name text, balance numeric(12,2), tags text[], updated_at timestamptz NOT NULL);
CREATE TABLE public.events (event_id int8, kind text, at timestamptz NOT NULL);
CREATE TABLE public.visits (visit_id int8, at timestamptz NOT NULL);
CREATE TABLE public.stores (code text, city text, extra int);
INSERT INTO public.accounts VALUES
  (1, 'Acme', 10.50, '{a,b}', '2026-11-01 10:00:00+00'),
  (2, 'Beta', 20.00, NULL, '2026-11-02 10:00:00+00');
INSERT INTO public.events VALUES (1, 'open', '2026-11-01 09:00:00+00'), (2, 'close', '2026-11-02 09:00:00+00');
INSERT INTO public.visits VALUES (1, '2026-11-01 09:00:00+00');
INSERT INTO public.stores VALUES ('L1', 'Leeds', 1), ('Y1', 'York', 2);
CREATE TABLE public.keys_src (id int8, k text COLLATE \"und-x-icu\" NOT NULL);
CREATE TABLE public.keys_dst (id int8, k text NOT NULL);
INSERT INTO public.keys_src VALUES (1, 'B1'), (2, 'a9');
INSERT INTO public.keys_dst VALUES (1, 'B1'), (2, 'a9');
CREATE SCHEMA mart;
CREATE TABLE mart.stores (id bigserial PRIMARY KEY, code varchar(5) NOT NULL, city text, note text DEFAULT 'none');
CREATE VIEW mart.store_codes AS SELECT code, city FROM mart.stores;
INSERT INTO mart.stores (code, city) VALUES ('OLD', 'Nowhere');
CREATE ROLE reader;
GRANT SELECT ON mart.stores TO reader;
";

const RELOAD_SETUP: &str = "
CREATE TABLE public.parts (id int8, v text);
CREATE TABLE public.items (id int8);
CREATE TABLE public.other_items (id int8);
INSERT INTO public.parts VALUES (1, 'a'), (2, 'b');
INSERT INTO public.items VALUES (1);
INSERT INTO public.other_items VALUES (1);
CREATE SCHEMA mart;
";

const RELOAD_SOURCES: &str = r#"
[sources.app]
kind = "postgres"
connection = "app_pg"
include = ["public.parts", "public.items"]
table_name = "{table}"

[sources.app.tables."public.parts"]
write_strategy = "merge"
unique_key = ["id"]
null_keys = "fail"

[sources.app.tables."public.items"]
write_strategy = "append"
constant_columns = { tenant_id = "a" }

[sources.other]
kind = "postgres"
connection = "app_pg"
include = ["public.other_items"]
write_strategy = "append"
constant_columns = { tenant_id = "b" }

[sources.other.tables."public.other_items"]
name = "items"
"#;

const THEIR_TABLE_SETUP: &str = "
CREATE TABLE public.shops (code text, city text, region text);
INSERT INTO public.shops VALUES ('L1', 'Leeds', 'North');
CREATE SCHEMA mart;
CREATE TABLE mart.shops (code text, city text);
INSERT INTO mart.shops VALUES ('OLD', 'Nowhere');
CREATE ROLE owner_team;
CREATE ROLE \"Loader Team\";
GRANT \"Loader Team\" TO sqlload;
ALTER TABLE mart.shops OWNER TO owner_team;
GRANT SELECT, INSERT, DELETE ON mart.shops TO \"Loader Team\";
GRANT USAGE, CREATE ON SCHEMA mart TO \"Loader Team\";
CREATE TABLE public.orders (id int8, region text, note text);
INSERT INTO public.orders VALUES (1, 'north', 'a');
CREATE TABLE mart.orders (id int8, region text) PARTITION BY LIST (region);
CREATE TABLE mart.orders_north PARTITION OF mart.orders FOR VALUES IN ('north');
ALTER TABLE mart.orders OWNER TO \"Loader Team\";
ALTER TABLE mart.orders_north OWNER TO owner_team;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO \"Loader Team\";
";

#[test]
fn given_postgres_tables_when_loading_repeatedly_into_a_postgres_target_then_each_strategy_keeps_the_table_right()
-> Result<(), String> {
    run_async(|| async move {
        let postgres = start_postgres().await?;
        let client = connect(&postgres).await?;
        client
            .batch_execute(SETUP)
            .await
            .map_err(|error| error.to_string())?;
        let project = described_project(&project_text(postgres.port)).await?;
        let destinations = connect_targets(&project)
            .await
            .map_err(|error| error.to_string())?;
        let test_cases = [
            PostgresTargetTestCase {
                description: "the first load creates the new tables with the load's metadata, and a unique index for merge",
                source_change: "",
                options: PlanOptions::default(),
                expected_load: "ok",
                check_query: "SELECT string_agg(indexdef, ',') FROM pg_indexes WHERE schemaname = 'mart' AND tablename = 'accounts'",
                expected_result: "CREATE UNIQUE INDEX accounts_sqlload_key ON mart.accounts USING btree (id)",
            },
            PostgresTargetTestCase {
                description: "an array arrives as jsonb, and every column has its portable type",
                source_change: "",
                options: PlanOptions::default(),
                expected_load: "ok",
                check_query: "SELECT string_agg(column_name || ' ' || data_type, ',' ORDER BY ordinal_position) || ' / ' || (SELECT tags::text FROM mart.accounts WHERE id = 1) FROM information_schema.columns WHERE table_schema = 'mart' AND table_name = 'accounts'",
                expected_result: "id bigint,name text,balance numeric,tags jsonb,updated_at timestamp with time zone,_sqlload_load_id text,_sqlload_loaded_at timestamp with time zone / [\"a\", \"b\"]",
            },
            PostgresTargetTestCase {
                description: "replace into a table SQLLoad did not create loads the columns it has, giving the rest their defaults and sequence, and adds the source's column it lacks but no _sqlload_* columns",
                source_change: "",
                options: PlanOptions::default(),
                expected_load: "ok",
                check_query: "SELECT string_agg(code || '@' || city || '@' || note || '@' || (id > 1) || '@' || extra, ',' ORDER BY code) || ' / ' || (SELECT string_agg(column_name, ',' ORDER BY ordinal_position) FROM information_schema.columns WHERE table_schema = 'mart' AND table_name = 'stores') FROM mart.stores",
                expected_result: "L1@Leeds@none@true@1,Y1@York@none@true@2 / id,code,city,note,extra",
            },
            PostgresTargetTestCase {
                description: "merge with a cursor upserts changed rows and keeps the rest",
                source_change: "UPDATE public.accounts SET balance = 99.99, updated_at = '2026-11-03 10:00:00+00' WHERE id = 2; INSERT INTO public.accounts VALUES (3, 'Gamma', 1.00, '{}', '2026-11-03 11:00:00+00');",
                options: PlanOptions::default(),
                expected_load: "ok",
                check_query: "SELECT string_agg(id || '=' || balance, ',' ORDER BY id) FROM mart.accounts",
                expected_result: "1=10.50,2=99.99,3=1.00",
            },
            PostgresTargetTestCase {
                description: "delete_insert replaces the rows from the cursor onwards without duplicates",
                source_change: "INSERT INTO public.events VALUES (3, 'reopen', '2026-11-02 09:00:00+00');",
                options: PlanOptions::default(),
                expected_load: "ok",
                check_query: "SELECT string_agg(event_id || ':' || kind, ',' ORDER BY event_id) FROM mart.events",
                expected_result: "1:open,2:close,3:reopen",
            },
            PostgresTargetTestCase {
                description: "append adds only the rows after the cursor",
                source_change: "INSERT INTO public.visits VALUES (2, '2026-11-02 09:00:00+00');",
                options: PlanOptions::default(),
                expected_load: "ok",
                check_query: "SELECT string_agg(CAST(visit_id AS text), ',' ORDER BY visit_id) FROM mart.visits",
                expected_result: "1,2",
            },
            PostgresTargetTestCase {
                description: "replace mirrors deletes in place: the dependent view, the grant and the primary key stay",
                source_change: "DELETE FROM public.stores WHERE code = 'Y1';",
                options: PlanOptions::default(),
                expected_load: "ok",
                check_query: "SELECT (SELECT string_agg(code, ',') FROM mart.store_codes) || ' ' || has_table_privilege('reader', 'mart.stores', 'SELECT') || ' ' || (SELECT count(*) FROM pg_indexes WHERE schemaname = 'mart' AND tablename = 'stores')",
                expected_result: "L1 true 1",
            },
            PostgresTargetTestCase {
                description: "a value too long for the existing table's column fails the replace, and the table keeps its rows",
                source_change: "INSERT INTO public.stores VALUES ('TOOLONG', 'Hull', 3);",
                options: PlanOptions {
                    batch_bytes: Some(1),
                    ..PlanOptions::default()
                },
                expected_load: "Postgres query failed: value too long for type character varying(5) (SQLSTATE 22001)",
                check_query: "SELECT string_agg(code, ',' ORDER BY code) FROM mart.stores",
                expected_result: "L1",
            },
            PostgresTargetTestCase {
                description: "--reload of a table SQLLoad didn't create empties and refills it in place: the dependent view, the grant and the primary key stay",
                source_change: "DELETE FROM public.stores WHERE code = 'TOOLONG'; CREATE SCHEMA scratch; CREATE TABLE scratch.stores_before AS SELECT CAST(xmin AS text) AS version FROM mart.stores;",
                options: PlanOptions {
                    select: vec!["stores".to_owned()],
                    reload: true,
                    ..PlanOptions::default()
                },
                expected_load: "ok",
                check_query: "SELECT (SELECT string_agg(code, ',' ORDER BY code) FROM mart.store_codes) || ' ' || has_table_privilege('reader', 'mart.stores', 'SELECT') || ' ' || (SELECT count(*) FROM pg_indexes WHERE schemaname = 'mart' AND tablename = 'stores') || ' ' || ((SELECT CAST(xmin AS text) FROM mart.stores) <> (SELECT version FROM scratch.stores_before))",
                expected_result: "L1 true 1 true",
            },
            PostgresTargetTestCase {
                description: "merge into a table without a unique index on its key is refused at plan",
                source_change: "DROP INDEX mart.accounts_sqlload_key;",
                options: PlanOptions {
                    select: vec!["accounts".to_owned()],
                    ..PlanOptions::default()
                },
                expected_load: "merge upserts with INSERT ... ON CONFLICT (id), which needs a valid, non-deferrable unique index or constraint on exactly those columns, and mart.accounts has none",
                check_query: "SELECT CAST(count(*) AS text) FROM mart.accounts",
                expected_result: "3",
            },
            PostgresTargetTestCase {
                description: "a load leaves no session or temporary staging table behind",
                source_change: "CREATE UNIQUE INDEX accounts_sqlload_key ON mart.accounts (id);",
                options: PlanOptions::default(),
                expected_load: "ok",
                check_query: "SELECT CAST(count(*) AS text) FROM pg_class WHERE relpersistence = 't' AND relname LIKE '%sqlload_staging%'",
                expected_result: "0",
            },
            PostgresTargetTestCase {
                description: "a table of the user's own named like an old staging table survives a load, since Postgres staging tables are temporary",
                source_change: "CREATE TABLE mart.stores__sqlload_staging_20200101000000_keep (x int);",
                options: PlanOptions::default(),
                expected_load: "ok",
                check_query: "SELECT CAST(count(*) AS text) FROM pg_tables WHERE schemaname = 'mart' AND tablename = 'stores__sqlload_staging_20200101000000_keep'",
                expected_result: "1",
            },
            PostgresTargetTestCase {
                description: "replace into a table another table references with ON DELETE CASCADE is refused at plan, so the other table keeps its rows",
                source_change: "ALTER TABLE mart.stores ADD CONSTRAINT stores_code_key UNIQUE (code); CREATE TABLE mart.store_orders (code varchar(5) REFERENCES mart.stores (code) ON DELETE CASCADE); INSERT INTO mart.store_orders VALUES ('L1');",
                options: PlanOptions {
                    select: vec!["stores".to_owned()],
                    ..PlanOptions::default()
                },
                expected_load: "mart.store_orders references mart.stores (store_orders_code_fkey), and its ON DELETE CASCADE deletes its rows when replace deletes the rows it replaces",
                check_query: "SELECT (SELECT string_agg(code, ',') FROM mart.store_orders) || ' ' || (SELECT string_agg(code, ',') FROM mart.stores)",
                expected_result: "L1 L1",
            },
            PostgresTargetTestCase {
                description: "a column of a table SQLLoad did not create that would round the source's values is refused at plan",
                source_change: "DROP TABLE mart.store_orders; ALTER TABLE public.stores ADD COLUMN price numeric(8,2); UPDATE public.stores SET price = 1.25; ALTER TABLE mart.stores ADD COLUMN price numeric(8,1);",
                options: PlanOptions {
                    select: vec!["stores".to_owned()],
                    ..PlanOptions::default()
                },
                expected_load: "price is decimal(8,1) in the table, which SQLLoad did not create and does not alter, and decimal(8,2) values would not all load exactly there",
                check_query: "SELECT string_agg(code || '@' || coalesce(CAST(price AS text), 'none'), ',') FROM mart.stores",
                expected_result: "L1@none",
            },
            PostgresTargetTestCase {
                description: "replace into a table that references itself with ON DELETE CASCADE runs, since replace deletes every row and touches no other table",
                source_change: "ALTER TABLE mart.stores DROP COLUMN price; ALTER TABLE mart.stores ADD COLUMN price numeric(8,2), ADD COLUMN parent varchar(5) REFERENCES mart.stores (code) ON DELETE CASCADE; UPDATE mart.stores SET parent = code;",
                options: PlanOptions {
                    select: vec!["stores".to_owned()],
                    ..PlanOptions::default()
                },
                expected_load: "ok",
                check_query: "SELECT string_agg(code || '@' || price || '@' || coalesce(parent, 'none'), ',') FROM mart.stores",
                expected_result: "L1@1.25@none",
            },
            PostgresTargetTestCase {
                description: "append into a table without its cursor column is refused with advice a Postgres target can follow, not --reload",
                source_change: "ALTER TABLE mart.visits DROP COLUMN at;",
                options: PlanOptions {
                    select: vec!["visits".to_owned()],
                    ..PlanOptions::default()
                },
                expected_load: "the table has no at column yet, so this load would read every row again and duplicate the rows already there; run it once with --reload",
                check_query: "SELECT CAST(count(*) AS text) FROM mart.visits",
                expected_result: "2",
            },
            PostgresTargetTestCase {
                description: "--reload of a table SQLLoad created adds the missing cursor column and refills it in place: the table, its view, grant and trigger stay, and every row has its cursor",
                source_change: "CREATE VIEW mart.visit_ids AS SELECT visit_id FROM mart.visits; GRANT SELECT ON mart.visits TO reader; CREATE FUNCTION mart.visit_seen() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$; CREATE TRIGGER visits_seen BEFORE INSERT ON mart.visits FOR EACH ROW EXECUTE FUNCTION mart.visit_seen(); CREATE TABLE scratch.visits_oid AS SELECT 'mart.visits'::regclass::oid AS before;",
                options: PlanOptions {
                    select: vec!["visits".to_owned()],
                    reload: true,
                    ..PlanOptions::default()
                },
                expected_load: "ok",
                check_query: "SELECT (SELECT string_agg(visit_id || '@' || to_char(at AT TIME ZONE 'UTC', 'MM-DD'), ',' ORDER BY visit_id) FROM mart.visits) || ' ' || (SELECT string_agg(CAST(visit_id AS text), ',' ORDER BY visit_id) FROM mart.visit_ids) || ' ' || has_table_privilege('reader', 'mart.visits', 'SELECT') || ' ' || (SELECT count(*) FROM pg_trigger WHERE tgname = 'visits_seen') || ' ' || ((SELECT before FROM scratch.visits_oid) = 'mart.visits'::regclass::oid)",
                expected_result: "1@11-01,2@11-02 1,2 true 1 true",
            },
            PostgresTargetTestCase {
                description: "a --reload whose refill fails keeps the column it added first, in its own transaction, and the old rows, which the failed refill's DELETE and INSERT leave untouched",
                source_change: "ALTER TABLE public.visits ADD COLUMN note text; INSERT INTO public.visits VALUES (3, '2026-11-03 09:00:00+00', 'late'); ALTER TABLE mart.visits ADD CONSTRAINT visits_small CHECK (visit_id < 3);",
                options: PlanOptions {
                    select: vec!["visits".to_owned()],
                    reload: true,
                    ..PlanOptions::default()
                },
                expected_load: "violates check constraint",
                check_query: "SELECT (SELECT string_agg(visit_id || '@' || to_char(at AT TIME ZONE 'UTC', 'MM-DD'), ',' ORDER BY visit_id) FROM mart.visits) || ' ' || (SELECT count(*) FROM information_schema.columns WHERE table_schema = 'mart' AND table_name = 'visits' AND column_name = 'note')",
                expected_result: "1@11-01,2@11-02 1",
            },
            PostgresTargetTestCase {
                description: "a retry of the --reload once the refill can succeed reloads every row into the column already added",
                source_change: "ALTER TABLE mart.visits DROP CONSTRAINT visits_small;",
                options: PlanOptions {
                    select: vec!["visits".to_owned()],
                    reload: true,
                    ..PlanOptions::default()
                },
                expected_load: "ok",
                check_query: "SELECT string_agg(visit_id || '@' || coalesce(note, 'none'), ',' ORDER BY visit_id) FROM mart.visits",
                expected_result: "1@none,2@none,3@late",
            },
            PostgresTargetTestCase {
                description: "a text cursor compares by code point on both sides whatever their collations ('B1' < 'a9'): an ICU source column is filtered bytewise, and an ICU target column's maximum is read bytewise, so neither append reads a row again",
                source_change: "ALTER TABLE mart.keys_dst ALTER COLUMN k TYPE text COLLATE \"und-x-icu\"; INSERT INTO public.keys_src VALUES (3, 'c1'); INSERT INTO public.keys_dst VALUES (3, 'c1');",
                options: PlanOptions {
                    select: vec!["keys_src".to_owned(), "keys_dst".to_owned()],
                    ..PlanOptions::default()
                },
                expected_load: "ok",
                check_query: "SELECT (SELECT string_agg(k, ',' ORDER BY id) FROM mart.keys_src) || ' / ' || (SELECT string_agg(k, ',' ORDER BY id) FROM mart.keys_dst)",
                expected_result: "B1,a9,c1 / B1,a9,c1",
            },
        ];
        for test_case in test_cases {
            client
                .batch_execute(test_case.source_change)
                .await
                .map_err(|error| format!("{}: {error}", test_case.description))?;
            let loaded = load_once(&project, &destinations, &test_case.options)
                .await
                .unwrap_or_else(|error| error);
            assert!(
                words(&loaded).contains(&words(test_case.expected_load)),
                "{}: {loaded}",
                test_case.description
            );
            assert_eq!(
                text(&client, test_case.check_query).await?,
                test_case.expected_result,
                "{}",
                test_case.description
            );
        }
        // A table SQLLoad created waits for its lock only briefly too: behind a long reader the new column's ALTER times out by name and changes nothing.
        client
            .batch_execute("ALTER TABLE public.visits ADD COLUMN extra int;")
            .await
            .map_err(|error| error.to_string())?;
        let reader = connect(&postgres).await?;
        reader
            .batch_execute("BEGIN; SELECT count(*) FROM mart.visits;")
            .await
            .map_err(|error| error.to_string())?;
        let visits = PlanOptions {
            select: vec!["visits".to_owned()],
            ..PlanOptions::default()
        };
        let blocked = load_once(&project, &destinations, &visits)
            .await
            .unwrap_or_else(|error| error);
        let columns = "SELECT CAST(count(*) AS text) FROM information_schema.columns WHERE table_schema = 'mart' AND table_name = 'visits' AND column_name = 'extra'";
        let blocked_columns = text(&client, columns).await?;
        reader
            .batch_execute("COMMIT;")
            .await
            .map_err(|error| error.to_string())?;
        assert_eq!(
            (
                words(&blocked).contains(&words(
                    "SQLLoad waited 5s for the lock on mart.visits, owned by role sqlload, to change its columns, but sessions of role sqlload (pid"
                )),
                blocked_columns,
            ),
            (true, "0".to_owned()),
            "the lock timeout on a table SQLLoad created: {blocked}"
        );
        Ok(())
    })
}

#[test]
fn given_merge_and_shared_tables_when_reloading_a_postgres_target_then_the_reload_keeps_their_guarantees()
-> Result<(), String> {
    run_async(|| async move {
        let postgres = start_postgres().await?;
        let client = connect(&postgres).await?;
        client
            .batch_execute(RELOAD_SETUP)
            .await
            .map_err(|error| error.to_string())?;
        let base = project_text(postgres.port);
        let connection = base
            .split("[sources.app]")
            .next()
            .ok_or("the project has no sources")?;
        let project = described_project(&format!("{connection}{RELOAD_SOURCES}")).await?;
        let destinations = connect_targets(&project)
            .await
            .map_err(|error| error.to_string())?;
        let reload = |table: &str| PlanOptions {
            select: vec![table.to_owned()],
            reload: true,
            ..PlanOptions::default()
        };
        let parts = "SELECT string_agg(COALESCE(CAST(id AS text), 'NULL') || ':' || v, ',' ORDER BY id NULLS LAST) || ' ' || (SELECT count(*) FROM pg_indexes WHERE schemaname = 'mart' AND tablename = 'parts') FROM mart.parts";
        let test_cases = [
            PostgresTargetTestCase {
                description: "the first load creates the merge table with its key index and both sources' rows in the shared table",
                source_change: "",
                options: PlanOptions::default(),
                expected_load: "ok",
                check_query: "SELECT (SELECT string_agg(tenant_id, ',' ORDER BY tenant_id) FROM mart.items) || ' ' || (SELECT count(*) FROM pg_indexes WHERE schemaname = 'mart' AND tablename = 'parts')",
                expected_result: "a,b 1",
            },
            PostgresTargetTestCase {
                description: "--reload of one table in a shared destination is refused, so the other source's rows stay",
                source_change: "",
                options: reload("items"),
                expected_load: "--reload would drop the other tables' rows",
                check_query: "SELECT string_agg(tenant_id, ',' ORDER BY tenant_id) FROM mart.items",
                expected_result: "a,b",
            },
            PostgresTargetTestCase {
                description: "--reload of a merge refuses a NULL key under null_keys = \"fail\" as a merge does, and the table keeps its rows",
                source_change: "INSERT INTO public.parts VALUES (NULL, 'c');",
                options: reload("parts"),
                expected_load: "the loaded rows hold a NULL in its unique_key: 1 row(s) have no id",
                check_query: parts,
                expected_result: "1:a,2:b 1",
            },
            PostgresTargetTestCase {
                description: "--reload that creates a merge table gives it the key index merges need",
                source_change: "DELETE FROM public.parts WHERE id IS NULL; DROP TABLE mart.parts;",
                options: reload("parts"),
                expected_load: "ok",
                check_query: parts,
                expected_result: "1:a,2:b 1",
            },
            PostgresTargetTestCase {
                description: "a merge after that reload upserts through the index",
                source_change: "UPDATE public.parts SET v = 'bb' WHERE id = 2; INSERT INTO public.parts VALUES (3, 'c');",
                options: PlanOptions {
                    select: vec!["parts".to_owned()],
                    ..PlanOptions::default()
                },
                expected_load: "ok",
                check_query: parts,
                expected_result: "1:a,2:bb,3:c 1",
            },
        ];
        for test_case in test_cases {
            client
                .batch_execute(test_case.source_change)
                .await
                .map_err(|error| format!("{}: {error}", test_case.description))?;
            let loaded = load_once(&project, &destinations, &test_case.options)
                .await
                .unwrap_or_else(|error| error);
            assert!(
                words(&loaded).contains(&words(test_case.expected_load)),
                "{}: {loaded}",
                test_case.description
            );
            assert_eq!(
                text(&client, test_case.check_query).await?,
                test_case.expected_result,
                "{}",
                test_case.description
            );
        }
        Ok(())
    })
}

#[test]
fn given_a_table_sqlload_didnt_create_when_its_source_gains_a_column_then_postgres_adds_it_or_names_why_not()
-> Result<(), String> {
    run_async(|| async move {
        let postgres = start_postgres().await?;
        let client = connect(&postgres).await?;
        client
            .batch_execute(THEIR_TABLE_SETUP)
            .await
            .map_err(|error| error.to_string())?;
        let base = project_text(postgres.port);
        let connection = base
            .split("[sources.app]")
            .next()
            .ok_or("the project has no sources")?
            .replacen(
                "dbname = \"app\"\n",
                "dbname = \"app\"\nrole = \"Loader Team\"\n",
                1,
            );
        let sources = "[sources.app]\nkind = \"postgres\"\nconnection = \"app_pg\"\ninclude = [\"public.shops\", \"public.orders\"]\ntable_name = \"{table}\"\nwrite_strategy = \"replace\"\n";
        let project = described_project(&format!("{connection}{sources}")).await?;
        let destinations = connect_targets(&project)
            .await
            .map_err(|error| error.to_string())?;
        let shops = "SELECT (SELECT string_agg(concat_ws('@', code, city, region, size), ',' ORDER BY code) FROM (SELECT to_jsonb(s) ->> 'code' AS code, to_jsonb(s) ->> 'city' AS city, to_jsonb(s) ->> 'region' AS region, to_jsonb(s) ->> 'size' AS size FROM mart.shops s) t) || ' / ' || (SELECT count(*) FROM information_schema.columns WHERE table_schema = 'mart' AND table_name = 'shops' AND column_name NOT LIKE '\\_sqlload\\_%')";
        let shops_only = || PlanOptions {
            select: vec!["shops".to_owned()],
            ..PlanOptions::default()
        };
        let test_cases = [
            PostgresTargetTestCase {
                description: "a role that owns a partitioned table but not one of its partitions can't add the source's new column, so the plan refuses, naming the partition and its owner",
                source_change: "",
                options: PlanOptions {
                    select: vec!["orders".to_owned()],
                    ..PlanOptions::default()
                },
                expected_load: "the load's role is not a member of role owner_team, which owns mart.orders_north;",
                check_query: "SELECT CAST(count(*) AS text) FROM information_schema.columns WHERE table_schema = 'mart' AND table_name IN ('orders', 'orders_north')",
                expected_result: "4",
            },
            PostgresTargetTestCase {
                description: "a role that isn't the table's owner can't add the source's new column, so the plan refuses, naming the owner, and the table keeps its rows and columns",
                source_change: "",
                options: shops_only(),
                expected_load: "the table lacks region, which this load adds, and SQLLoad didn't create it: adding a column needs the owner of the table and of each of its partitions, and the load's role is not a member of role owner_team, which owns mart.shops;",
                check_query: shops,
                expected_result: "OLD@Nowhere / 2",
            },
            PostgresTargetTestCase {
                description: "once the role is a member of the owner, replace adds the new column as nullable and refills the table, adding no _sqlload_* columns",
                source_change: "GRANT owner_team TO \"Loader Team\";",
                options: shops_only(),
                expected_load: "ok",
                check_query: shops,
                expected_result: "L1@Leeds@North / 3",
            },
        ];
        for test_case in test_cases {
            client
                .batch_execute(test_case.source_change)
                .await
                .map_err(|error| format!("{}: {error}", test_case.description))?;
            let loaded = load_once(&project, &destinations, &test_case.options)
                .await
                .unwrap_or_else(|error| error);
            assert!(
                words(&loaded).contains(&words(test_case.expected_load)),
                "{}: {loaded}",
                test_case.description
            );
            assert_eq!(
                text(&client, test_case.check_query).await?,
                test_case.expected_result,
                "{}",
                test_case.description
            );
        }
        // Behind a long reader the new column waits for the table's lock only briefly: the load fails on the lock timeout, naming the table, its owner and the reader's role, and changes nothing, then adds the column once the reader is done.
        client
            .batch_execute(
                "ALTER TABLE public.shops ADD COLUMN size int; UPDATE public.shops SET size = 7;",
            )
            .await
            .map_err(|error| error.to_string())?;
        let reader = connect(&postgres).await?;
        reader
            .batch_execute("BEGIN; SELECT count(*) FROM mart.shops;")
            .await
            .map_err(|error| error.to_string())?;
        let blocked = load_once(&project, &destinations, &shops_only())
            .await
            .unwrap_or_else(|error| error);
        let blocked_rows = text(&client, shops).await?;
        reader
            .batch_execute("COMMIT;")
            .await
            .map_err(|error| error.to_string())?;
        let loaded = load_once(&project, &destinations, &shops_only())
            .await
            .unwrap_or_else(|error| error);
        assert_eq!(
            (
                words(&blocked).contains(&words("SQLLoad waited 5s for the lock on mart.shops, owned by role owner_team, to change its columns, but sessions of role sqlload (pid")),
                blocked_rows,
                loaded,
                text(&client, shops).await?
            ),
            (
                true,
                "L1@Leeds@North / 3".to_owned(),
                "ok".to_owned(),
                "L1@Leeds@North@7 / 4".to_owned()
            ),
            "the lock timeout behind a long reader: {blocked}"
        );
        // A reader of one partition holds up adding the column to the partitioned table, and the error names that partition.
        reader
            .batch_execute("BEGIN; SELECT count(*) FROM mart.orders_north;")
            .await
            .map_err(|error| error.to_string())?;
        let partition = load_once(
            &project,
            &destinations,
            &PlanOptions {
                select: vec!["orders".to_owned()],
                ..PlanOptions::default()
            },
        )
        .await
        .unwrap_or_else(|error| error);
        reader
            .batch_execute("COMMIT;")
            .await
            .map_err(|error| error.to_string())?;
        assert!(
            words(&partition).contains(&words(
                "SQLLoad waited 5s for the lock on mart.orders, owned by role \"Loader Team\", to change its columns, but sessions of role sqlload (pid"
            )) && partition.contains(") on mart.orders_north"),
            "the lock timeout behind a reader of a partition: {partition}"
        );
        Ok(())
    })
}

#[test]
fn given_a_role_when_loading_into_a_postgres_target_then_the_role_owns_the_new_table()
-> Result<(), String> {
    let test_cases = [
        TargetRoleTestCase {
            description: "a role with a capital and a space owns what the load creates",
            settings: "role = \"Loader Team\"\n",
            expected_result: "Loader Team:1",
        },
        TargetRoleTestCase {
            description: "without a role the signed-in user owns it",
            settings: "",
            expected_result: "sqlload:1",
        },
    ];
    for test_case in test_cases {
        run_async(|| async move {
            let postgres = start_postgres().await?;
            let client = connect(&postgres).await?;
            client
                .batch_execute(SETUP)
                .await
                .map_err(|error| error.to_string())?;
            client
                .batch_execute(
                    "CREATE ROLE \"Loader Team\"; GRANT \"Loader Team\" TO sqlload; \
                     GRANT SELECT ON ALL TABLES IN SCHEMA public TO \"Loader Team\"; \
                     GRANT USAGE, CREATE ON SCHEMA mart TO \"Loader Team\";",
                )
                .await
                .map_err(|error| error.to_string())?;
            let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
            let config = folder.path().join("sqlload.toml");
            let project = project_text(postgres.port).replacen(
                "dbname = \"app\"\n",
                &format!("dbname = \"app\"\n{}", test_case.settings),
                1,
            );
            std::fs::write(&config, project).map_err(|error| error.to_string())?;
            let loaded = run_sqlload(&config, &["load", "--select", "visits"], ("", ""))?;
            assert_eq!(
                (
                    loaded.0,
                    text(
                        &client,
                        "SELECT tableowner || ':' || (SELECT count(*) FROM mart.visits) FROM pg_tables \
                         WHERE schemaname = 'mart' AND tablename = 'visits'"
                    )
                    .await?
                ),
                (true, test_case.expected_result.to_owned()),
                "{}:\n{}",
                test_case.description,
                loaded.1
            );
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn given_a_tls_only_server_when_loading_into_a_postgres_target_then_the_target_checks_its_certificate_as_a_source_does()
-> Result<(), String> {
    let test_cases = [
        TargetTlsTestCase {
            description: "verify-full checks the CA and the host name",
            settings: "sslmode = \"verify-full\"\nsslrootcert = \"FILES/ca.pem\"",
            expected_debug: "TLS, CA and host name checked",
            expected_result: "L1,Y1",
        },
        TargetTlsTestCase {
            description: "require encrypts without checking the certificate",
            settings: "sslmode = \"require\"",
            expected_debug: "TLS, certificate not checked",
            expected_result: "L1,Y1",
        },
    ];
    for test_case in test_cases {
        run_async(|| async move {
            let tls = start_postgres_tls().await?;
            let client = connect(&tls.postgres).await?;
            client
                .batch_execute(SETUP)
                .await
                .map_err(|error| error.to_string())?;
            let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
            let config = folder.path().join("sqlload.toml");
            let settings = test_case
                .settings
                .replace("FILES", &tls.files.path().display().to_string());
            let project = project_text(tls.postgres.port).replacen(
                "host = \"127.0.0.1\"",
                &format!("host = \"localhost\"\n{settings}"),
                1,
            );
            std::fs::write(&config, project).map_err(|error| error.to_string())?;
            let debug = run_sqlload(&config, &["debug"], ("", ""))?;
            let loaded = run_sqlload(&config, &["load", "--select", "stores"], ("", ""))?;
            let target_line = debug
                .1
                .lines()
                .find(|line| line.contains("target mart"))
                .unwrap_or_default()
                .to_owned();
            assert_eq!(
                (
                    target_line.contains(test_case.expected_debug),
                    loaded.0,
                    text(
                        &client,
                        "SELECT string_agg(code, ',' ORDER BY code) FROM mart.stores"
                    )
                    .await?
                ),
                (true, true, test_case.expected_result.to_owned()),
                "{}:\n{}\n{}",
                test_case.description,
                debug.1,
                loaded.1
            );
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn given_csv_files_when_merging_into_postgres_then_the_newest_modified_file_wins_and_each_file_merges_once()
-> Result<(), String> {
    run_async(|| async move {
        let postgres = start_postgres().await?;
        let client = connect(&postgres).await?;
        let target = format!(
            "kind = \"postgres\"\nhost = \"127.0.0.1\"\nport = {}\nuser = \"sqlload\"\npassword = \"{PASSWORD}\"\ndbname = \"app\"",
            postgres.port
        );
        let test_cases = [
            FilesMergeTestCase {
                description: "a key repeated across files ends with the newest modified file's value, whatever the names",
                settings: MERGE_SETTINGS,
                steps: &[MergeStep {
                    before: &[],
                    files: &[
                        MergeFile {
                            key: "c.csv",
                            contents: "id,v\n1,c\n2,c\n",
                            modified_secs: 1_000,
                        },
                        MergeFile {
                            key: "a.csv",
                            contents: "id,v\n1,a\n3,a\n",
                            modified_secs: 2_000,
                        },
                        MergeFile {
                            key: "b.csv",
                            contents: "id,v\n1,b\n",
                            modified_secs: 3_000,
                        },
                    ],
                    expected_error: "",
                    removed: &[],
                    loads: true,
                    reload: false,
                    expected_plan: "3 files, 1 commit, oldest modified first (ties by path)",
                }],
                check_query: MERGE_CHECK,
                expected_result: "1:b,2:c,3:a|1",
            },
            FilesMergeTestCase {
                description: "files modified at the same time merge in path order",
                settings: MERGE_SETTINGS,
                steps: &[MergeStep {
                    before: &[],
                    files: &[
                        MergeFile {
                            key: "b.csv",
                            contents: "id,v\n1,b\n",
                            modified_secs: 1_000,
                        },
                        MergeFile {
                            key: "a.csv",
                            contents: "id,v\n1,a\n",
                            modified_secs: 1_000,
                        },
                    ],
                    expected_error: "",
                    removed: &[],
                    loads: true,
                    reload: false,
                    expected_plan: "",
                }],
                check_query: MERGE_CHECK,
                expected_result: "1:b|1",
            },
            FilesMergeTestCase {
                description: "by default a file repeating a key merges its last row of that key",
                settings: MERGE_SETTINGS,
                steps: &[MergeStep {
                    before: &[],
                    files: &[MergeFile {
                        key: "a.csv",
                        contents: "id,v\n5,b\n6,c\n5,a\n",
                        modified_secs: 1_000,
                    }],
                    removed: &[],
                    loads: true,
                    reload: false,
                    expected_error: "",
                    expected_plan: "merge (unique_key: id; NULLs in keys match)",
                }],
                check_query: MERGE_CHECK,
                expected_result: "5:a,6:c|1",
            },
            FilesMergeTestCase {
                description: "with newest_by a file repeating a key merges its newest row, and Monday's file coming back after Tuesday's, rewritten, leaves Tuesday's row, the load saying so",
                settings: MERGE_SORT_SETTINGS,
                steps: &[
                    MergeStep {
                        before: &[],
                        files: &[MergeFile {
                            key: "mon.csv",
                            contents: MONDAY,
                            modified_secs: 1_000,
                        }],
                        removed: &[],
                        loads: true,
                        reload: false,
                        expected_error: "",
                        expected_plan: "merge (unique_key: id; newest by day",
                    },
                    MergeStep {
                        before: &[],
                        files: &[MergeFile {
                            key: "tue.csv",
                            contents: "id,v,day\n42,tue,2026-11-03\n",
                            modified_secs: 2_000,
                        }],
                        removed: &[],
                        loads: true,
                        reload: false,
                        expected_error: "",
                        expected_plan: "",
                    },
                    MergeStep {
                        before: &[],
                        files: &[MergeFile {
                            key: "mon.csv",
                            contents: MONDAY,
                            modified_secs: 3_000,
                        }],
                        removed: &[],
                        loads: true,
                        reload: false,
                        expected_error: "",
                        expected_plan: "(1 older row skipped: newest_by day)",
                    },
                ],
                check_query: MERGE_CHECK,
                expected_result: "42:tue,43:a|3",
            },
            FilesMergeTestCase {
                description: "with on_duplicate_keys = \"fail\" a file repeating a key no row has yet fails before it merges, naming the key",
                settings: MERGE_FAIL_SETTINGS,
                steps: &[MergeStep {
                    before: &[],
                    files: &[MergeFile {
                        key: "a.csv",
                        contents: "id,v\n5,a\n5,b\n6,c\n",
                        modified_secs: 1_000,
                    }],
                    removed: &[],
                    loads: true,
                    reload: false,
                    expected_error: "drop/a.csv: the file repeats its unique_key: 1 value of (id) appears in more than one row, such as (5)",
                    expected_plan: "",
                }],
                check_query: "SELECT CAST(count(*) AS VARCHAR) FROM raw.scores",
                expected_result: "0",
            },
            FilesMergeTestCase {
                description: "a failure in the second file keeps the first committed, names the file, and a rerun merges from it without merging the first again; a run with nothing new merges nothing",
                settings: MERGE_FAIL_SETTINGS,
                steps: &[
                    MergeStep {
                        before: &[],
                        files: &[
                            MergeFile {
                                key: "a.csv",
                                contents: "id,v\n1,a\n2,a\n",
                                modified_secs: 1_000,
                            },
                            MergeFile {
                                key: "b.csv",
                                contents: "id,v\n1,b\n1,bb\n",
                                modified_secs: 2_000,
                            },
                            MergeFile {
                                key: "c.csv",
                                contents: "id,v\n2,c\n",
                                modified_secs: 3_000,
                            },
                        ],
                        expected_error: "drop/b.csv: the file repeats its unique_key: 1 value of (id) appears in more than one row, such as (1)",
                        removed: &[],
                        loads: true,
                        reload: false,
                        expected_plan: "",
                    },
                    MergeStep {
                        before: &[],
                        files: &[MergeFile {
                            key: "b.csv",
                            contents: "id,v\n1,b\n",
                            modified_secs: 2_000,
                        }],
                        expected_error: "",
                        removed: &[],
                        loads: true,
                        reload: false,
                        expected_plan: "2 files, one commit each",
                    },
                    MergeStep {
                        before: &[],
                        files: &[],
                        expected_error: "",
                        removed: &[],
                        loads: true,
                        reload: false,
                        expected_plan: "",
                    },
                ],
                check_query: MERGE_CHECK,
                expected_result: "1:b,2:c|3",
            },
            FilesMergeTestCase {
                description: "a merged file rewritten in place merges again, as the newest",
                settings: MERGE_SETTINGS,
                steps: &[
                    MergeStep {
                        before: &[],
                        files: &[
                            MergeFile {
                                key: "a.csv",
                                contents: "id,v\n1,a\n",
                                modified_secs: 1_000,
                            },
                            MergeFile {
                                key: "b.csv",
                                contents: "id,v\n1,b\n",
                                modified_secs: 2_000,
                            },
                        ],
                        expected_error: "",
                        removed: &[],
                        loads: true,
                        reload: false,
                        expected_plan: "",
                    },
                    MergeStep {
                        before: &[],
                        files: &[MergeFile {
                            key: "a.csv",
                            contents: "id,v\n1,a2\n",
                            modified_secs: 3_000,
                        }],
                        expected_error: "",
                        removed: &[],
                        loads: true,
                        reload: false,
                        expected_plan: "1 file, 1 commit",
                    },
                ],
                check_query: MERGE_CHECK,
                expected_result: "1:a2|2",
            },
            FilesMergeTestCase {
                description: "an existing table whose key is a NOT NULL primary key merges a files source, whose columns may all be NULL, through that primary key, without asking for an index treating NULLs as equal",
                settings: MERGE_SETTINGS,
                steps: &[
                    MergeStep {
                        before: &[
                            "CREATE SCHEMA raw",
                            "CREATE TABLE raw.scores (id int8 PRIMARY KEY, v text)",
                            "INSERT INTO raw.scores VALUES (1, 'old'), (3, 'kept')",
                        ],
                        files: &[MergeFile {
                            key: "a.csv",
                            contents: "id,v\n1,a\n2,a\n",
                            modified_secs: 1_000,
                        }],
                        expected_error: "",
                        removed: &[],
                        loads: true,
                        reload: false,
                        expected_plan: "merge (unique_key: id; NULLs in keys match)",
                    },
                    MergeStep {
                        before: &[],
                        files: &[MergeFile {
                            key: "b.csv",
                            contents: "id,v\n2,b\n",
                            modified_secs: 2_000,
                        }],
                        expected_error: "",
                        removed: &[],
                        loads: true,
                        reload: false,
                        expected_plan: "1 file, 1 commit",
                    },
                ],
                check_query: MERGE_CHECK,
                expected_result: "1:a,2:b,3:kept|2",
            },
            FilesMergeTestCase {
                description: "an existing table whose key may be NULL, unique through a constraint treating NULLs as distinct, is refused with an index to create concurrently and the constraint to drop, which DROP INDEX cannot",
                settings: MERGE_SETTINGS,
                steps: &[MergeStep {
                    before: &[
                        "CREATE SCHEMA raw",
                        "CREATE TABLE raw.scores (id int8 UNIQUE, v text)",
                    ],
                    files: &[MergeFile {
                        key: "a.csv",
                        contents: "id,v\n1,a\n",
                        modified_secs: 1_000,
                    }],
                    expected_error: "create one that treats them as equal, CREATE UNIQUE INDEX CONCURRENTLY ON \"raw\".\"scores\" (\"id\") NULLS NOT DISTINCT, then ALTER TABLE raw.scores DROP CONSTRAINT scores_id_key",
                    removed: &[],
                    loads: true,
                    reload: false,
                    expected_plan: "",
                }],
                check_query: "SELECT CAST(count(*) AS VARCHAR) FROM raw.scores",
                expected_result: "0",
            },
        ];
        for test_case in &test_cases {
            client
                .batch_execute("DROP SCHEMA IF EXISTS raw CASCADE")
                .await
                .map_err(|error| error.to_string())?;
            let result = run_merge_case((&target, "raw"), test_case).await?;
            assert_eq!(
                result.as_deref(),
                Some(test_case.expected_result),
                "{}",
                test_case.description
            );
        }
        Ok(())
    })
}

#[test]
fn given_a_write_running_on_a_postgres_target_when_its_load_is_cancelled_then_the_server_stops_it_and_the_table_keeps_its_rows()
-> Result<(), String> {
    let test_cases = [
        TargetRoleTestCase {
            description: "the signed-in user's write",
            settings: "",
            expected_result: "the load was cancelled / OLD",
        },
        TargetRoleTestCase {
            description: "a write acting as a role, which the cancel request, needing no sign-in, ignores",
            settings: "role = \"Loader Team\"\n",
            expected_result: "the load was cancelled / OLD",
        },
    ];
    for test_case in test_cases {
        run_async(|| async move {
            assert_eq!(
                cancelled_slow_write(test_case.settings).await?,
                (
                    true,
                    test_case.expected_result.to_owned(),
                    true,
                    "0".to_owned()
                ),
                "{}: the cancel reaches the write asleep in the trigger, the server stops it within a minute, and nothing stays asleep",
                test_case.description
            );
            Ok(())
        })?;
    }
    Ok(())
}
