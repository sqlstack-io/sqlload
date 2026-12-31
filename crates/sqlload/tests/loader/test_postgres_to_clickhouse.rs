use sqlload::adapters::dispatch::main::session::single_text::single_text;
use sqlload::loader::main::connect_targets::connect_targets;
use sqlload::loader::models::PlanOptions;
use sqlload_testkit::clickhouse::main::run_client::run_client;
use sqlload_testkit::clickhouse::main::start_clickhouse::start_clickhouse;
use sqlload_testkit::postgres::main::connect::connect;
use sqlload_testkit::postgres::main::start_postgres::start_postgres;

use crate::clickhouse_helpers::{
    clickhouse_project, plan_apply_load_with, run_clickhouse_stops, select_only,
};
use crate::helpers::{described_project, run_async};
use crate::test_types::{
    LoadRunTestCase, NativeColumnTestCase, RefusedRunTestCase, StoppedLoadTestCase,
};

const SETUP: &str = "
CREATE TABLE public.accounts (id int8 PRIMARY KEY, name text, balance numeric(12,2), updated_at timestamptz NOT NULL);
CREATE TABLE public.events (event_id int8, kind text, day date NOT NULL);
CREATE TABLE public.stores (code text, city text);
CREATE TABLE public.visits (id int8, day date NOT NULL);
CREATE TABLE public.views (id int8, day date NOT NULL);
CREATE TABLE public.clicks (id int8, at timestamptz);
CREATE TABLE public.pings (id int8, day date NOT NULL);
CREATE TABLE public.days (id int8, day date NOT NULL);
CREATE TABLE public.ordered_days (id int8, day date NOT NULL);
CREATE INDEX ordered_days_day ON public.ordered_days (day);
CREATE TABLE public.versions (id int8, v text, at date NOT NULL);
CREATE TABLE public.kinds (id int2, tz timestamptz, ntz timestamp, amount numeric(38,9), born date, ref uuid, doc jsonb, raw bytea, opens time, ok bool, ratio float8);
INSERT INTO public.accounts VALUES
  (1, 'Acme Ltd', 10.50, '2026-10-01 10:00:00+00'),
  (2, 'Beta Co', 20.00, '2026-11-02 10:00:00+00');
INSERT INTO public.events VALUES (1, 'open', '2026-10-20'), (2, 'close', '2026-10-30'), (3, 'open', '2026-11-03');
INSERT INTO public.stores VALUES ('L1', 'Leeds'), ('Y1', 'York');
INSERT INTO public.visits VALUES (1, '2026-10-20'), (2, '2026-10-30');
INSERT INTO public.views VALUES (1, '2026-10-20'), (2, '2026-10-30');
INSERT INTO public.clicks VALUES (1, '2026-11-01 00:00:00+00');
INSERT INTO public.kinds VALUES
  (7, '2026-03-29 01:30:00+02', '2026-03-29 01:30:00.123456', 12345678901234567890.123456789, '1960-02-29', '0f8fad5b-d9cb-469f-a165-70867728950e', '{\"a\": 1}', '\\x00ff', '13:04:05.123456', true, 0.5),
  (8, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL);
";

/// `public.views`'s table as ClickHouse holds it before the first load: with a projection, so a lightweight `DELETE` on it is refused.
const VIEWS_WITH_PROJECTION: &str = "CREATE TABLE raw.app__views (id Nullable(Int64), day Nullable(Date32), _sqlload_load_id Nullable(String), _sqlload_loaded_at Nullable(DateTime64(6, 'UTC')), PROJECTION by_day (SELECT day, count() GROUP BY day)) ENGINE = MergeTree PARTITION BY toYYYYMM(day) ORDER BY tuple() SETTINGS allow_nullable_key = 1";

/// The rows `public.views` starts with, already in its table, so the first load replaces its window there too.
const VIEWS_ROWS: &str = "INSERT INTO raw.app__views VALUES (1, '2026-10-20', NULL, NULL), (2, '2026-10-30', NULL, NULL)";

/// `1` when the loads above took the publish path the server allows: only lightweight `DELETE`s on ClickHouse 25.5 and later, only kept rows copied by `INSERT ... SELECT` before.
const PUBLISH_PATH: &str = "SELECT toString(if((toUInt32(splitByChar('.', version())[1]), toUInt32(splitByChar('.', version())[2])) >= (25, 5), deletes > 0 AND kept = 0, deletes = 0 AND kept > 0)) FROM (SELECT countIf(query LIKE 'DELETE FROM %') AS deletes, countIf(query LIKE 'INSERT INTO % SELECT * FROM `raw`.% WHERE _partition_id IN (%') AS kept FROM system.query_log WHERE type = 'QueryFinish')";

/// Whether every finished delta insert into a monthly-partitioned table was ordered by its partition key, and none into an unpartitioned one.
const SORTED_DELTAS: &str = r"SELECT toString(countIf(partitioned AND NOT sorted) = 0 AND countIf(partitioned AND sorted) > 0 AND countIf(NOT partitioned AND sorted) = 0) FROM (SELECT match(query, '^INSERT INTO `raw`.`app__(accounts|events|visits|views|pings|days|ordered_days|versions)__') AS partitioned, query LIKE '% ORDER BY toYYYYMM(%' AS sorted FROM system.query_log WHERE type = 'QueryFinish' AND query LIKE 'INSERT INTO `raw`.%\_swap` (%')";

/// What holds the widened columns' types in `keys.app__lots` beside its sorting key: a projection sorting by `qty`, which doesn't, a skip index on `a`, a projection grouping by `g` and one aggregating `s`.
const HOLDERS: &str = "ALTER TABLE keys.app__lots ADD PROJECTION by_qty (SELECT * ORDER BY qty), ADD INDEX a_range a TYPE minmax GRANULARITY 1, ADD PROJECTION by_g (SELECT g, count() GROUP BY g), ADD PROJECTION sum_s (SELECT id, sum(s) GROUP BY id)";

/// `keys.app__lots`'s data column types (without `Nullable`), rows, sorting key (without the parentheses newer ClickHouse prints around it), and projection and index counts.
const SHAPE: &str = "SELECT arrayStringConcat(groupArray(name || ' ' || replaceRegexpOne(type, '^Nullable\\((.*)\\)$', '\\1')), ', ') || ' / ' || toString((SELECT count() FROM keys.app__lots)) || ' rows / ' || (SELECT replaceRegexpOne(sorting_key, '^\\((.*)\\)$', '\\1') FROM system.tables WHERE database = 'keys' AND name = 'app__lots') || ' / ' || toString((SELECT count() FROM system.projections WHERE database = 'keys' AND table = 'app__lots')) || ' projections, ' || toString((SELECT count() FROM system.data_skipping_indices WHERE database = 'keys' AND table = 'app__lots')) || ' index' FROM (SELECT name, type FROM system.columns WHERE database = 'keys' AND table = 'app__lots' AND NOT startsWith(name, '_sqlload') ORDER BY position)";

/// The tables' settings: monthly partitions for the windowed and merged tables, a sorting key for the merged one and for an append one whose `unique_key` names no column (unused, as it has its own `order_by`), nothing for the rest.
const TABLES: &str = r#"
[sources.app.tables."public.accounts"]
write_strategy = "merge"
unique_key = "{primary_key}"
cursor_column = "updated_at"
partition_by = "toYYYYMM(updated_at)"
order_by = "id"

[sources.app.tables."public.events"]
write_strategy = "delete_insert"
cursor_column = "day"
partition_by = "toYYYYMM(day)"

[sources.app.tables."public.visits"]
write_strategy = "delete_insert"
cursor_column = "day"
partition_by = "toYYYYMM(day)"
lookback = "5d"

[sources.app.tables."public.views"]
write_strategy = "delete_insert"
cursor_column = "day"
partition_by = "toYYYYMM(day)"

[sources.app.tables."public.stores"]
write_strategy = "replace"
mask = { city = "hash" }
partition_by = "substring(code, 1, 1)"

[sources.app.tables."public.pings"]
write_strategy = "delete_insert"
cursor_column = "day"
partition_by = "toYYYYMM(day)"

[sources.app.tables."public.days"]
write_strategy = "delete_insert"
cursor_column = "day"
partition_by = "toYYYYMM(day)"
batch_size = "3d"
cursor_start = "2026-10-01"

[sources.app.tables."public.ordered_days"]
write_strategy = "delete_insert"
cursor_column = "day"
partition_by = "toYYYYMM(day)"

[sources.app.tables."public.versions"]
write_strategy = "merge"
unique_key = "id"
cursor_column = "at"
partition_by = "toYYYYMM(at)"
batch_size = "3d"
cursor_start = "2026-10-01"

[sources.app.tables."public.clicks"]
write_strategy = "append"
cursor_column = "at"
append_cursor_inclusive = false
unique_key = "click_id"
order_by = "id"

[sources.app.tables."public.kinds"]
write_strategy = "replace"

[sources.old]
kind = "postgres"
connection = "app_pg"
include = ["public.stores"]
destination_schema = "legacy"
write_strategy = "replace"

[sources.old.tables."public.stores"]
description = "Stores, in a database that cannot exchange tables."
partition_by = "substring(code, 1, 1)"
order_by = ["code", "city"]
primary_key = ["code"]
"#;

#[test]
fn given_postgres_tables_when_loading_repeatedly_into_clickhouse_then_each_strategy_keeps_the_table_right()
-> Result<(), String> {
    run_async(|| async move {
        let postgres = start_postgres().await?;
        let clickhouse = start_clickhouse().await?;
        let client = connect(&postgres).await?;
        client
            .batch_execute(SETUP)
            .await
            .map_err(|error| error.to_string())?;
        run_client(
            &clickhouse,
            "CREATE DATABASE legacy ENGINE = Ordinary",
            &["--allow_deprecated_database_ordinary=1"],
        )
        .await?;
        run_client(&clickhouse, "CREATE DATABASE raw", &[]).await?;
        run_client(&clickhouse, VIEWS_WITH_PROJECTION, &[]).await?;
        run_client(&clickhouse, VIEWS_ROWS, &[]).await?;
        let project = described_project(&clickhouse_project(
            postgres.port,
            clickhouse.port,
            "raw",
            TABLES,
        ))
        .await?;
        let destinations = connect_targets(&project)
            .await
            .map_err(|error| error.to_string())?;
        let Some(serving) = destinations.get("dev") else {
            return Err("no ClickHouse destination".to_owned());
        };
        let test_cases = [
            LoadRunTestCase {
                description: "the first load creates each table with its layout: partitions, sorting key and Nullable columns",
                source_change: "",
                check_query: "SELECT partition_key || ' / ' || trim(BOTH '()' FROM sorting_key) || ' / ' || engine FROM system.tables WHERE database = 'raw' AND name = 'app__accounts'",
                expected_result: "toYYYYMM(updated_at) / id / MergeTree",
            },
            LoadRunTestCase {
                description: "a table whose first load found no rows plans again: its empty table has no cursor maximum, so the next load reads everything",
                source_change: "INSERT INTO public.pings VALUES (1, '2026-10-20');",
                check_query: "SELECT arrayStringConcat(groupArray(toString(id) || '@' || toString(day)), ',') FROM (SELECT id, day FROM raw.app__pings ORDER BY id)",
                expected_result: "1@2026-10-20",
            },
            LoadRunTestCase {
                description: "the type matrix: each portable type in its ClickHouse column",
                source_change: "",
                check_query: "SELECT arrayStringConcat(groupArray(name || ' ' || type), ', ') FROM (SELECT name, type FROM system.columns WHERE database = 'raw' AND table = 'app__kinds' ORDER BY position)",
                expected_result: "id Nullable(Int16), tz Nullable(DateTime64(6, 'UTC')), ntz Nullable(DateTime64(6)), amount Nullable(Decimal(38, 9)), born Nullable(Date32), ref Nullable(UUID), doc Nullable(String), raw Nullable(String), opens Nullable(String), ok Nullable(Bool), ratio Nullable(Float64), _sqlload_load_id Nullable(String), _sqlload_loaded_at Nullable(DateTime64(6, 'UTC'))",
            },
            LoadRunTestCase {
                description: "the type matrix: an offset becomes its UTC instant, decimals keep every digit, dates before 1970 and NULLs stay",
                source_change: "",
                check_query: "SELECT arrayStringConcat(groupArray(row), ' | ') FROM (SELECT concat(toString(id), ';', ifNull(toString(tz), 'null'), ';', ifNull(toString(ntz), 'null'), ';', ifNull(toString(amount), 'null'), ';', ifNull(toString(born), 'null'), ';', ifNull(toString(ref), 'null'), ';', ifNull(doc, 'null'), ';', ifNull(hex(raw), 'null'), ';', ifNull(opens, 'null'), ';', ifNull(toString(ok), 'null'), ';', ifNull(toString(ratio), 'null')) AS row FROM raw.app__kinds ORDER BY id)",
                expected_result: "7;2026-03-28 23:30:00.000000;2026-03-29 01:30:00.123456;12345678901234567890.123456789;1960-02-29;0f8fad5b-d9cb-469f-a165-70867728950e;{\"a\": 1};00FF;13:04:05.123456;true;0.5 | 8;null;null;null;null;null;null;null;null;null;null",
            },
            LoadRunTestCase {
                description: "merge upserts a changed row into its own month and keeps the other month's rows",
                source_change: "UPDATE public.accounts SET balance = 99.99, updated_at = '2026-11-03 10:00:00+00' WHERE id = 2; INSERT INTO public.accounts VALUES (3, 'Gamma', 1.00, '2026-11-03 11:00:00+00');",
                check_query: "SELECT arrayStringConcat(groupArray(r), ',') FROM (SELECT toString(id) || '=' || toString(balance) AS r FROM raw.app__accounts ORDER BY id)",
                expected_result: "1=10.5,2=99.99,3=1",
            },
            LoadRunTestCase {
                description: "merge moves a row whose key changes month: the old month loses it, readers need no FINAL",
                source_change: "UPDATE public.accounts SET balance = 5.00, updated_at = '2026-12-01 00:00:00+00' WHERE id = 3;",
                check_query: "SELECT arrayStringConcat(groupArray(r), ',') FROM (SELECT toString(id) || '@' || toString(toYYYYMM(updated_at)) || '=' || toString(balance) AS r FROM raw.app__accounts ORDER BY id)",
                expected_result: "1@202610=10.5,2@202611=99.99,3@202612=5",
            },
            LoadRunTestCase {
                description: "delete_insert replaces the rows from the cursor onwards without duplicates",
                source_change: "INSERT INTO public.events VALUES (4, 'reopen', '2026-11-03');",
                check_query: "SELECT arrayStringConcat(groupArray(r), ',') FROM (SELECT toString(event_id) || ':' || kind AS r FROM raw.app__events ORDER BY event_id)",
                expected_result: "1:open,2:close,3:open,4:reopen",
            },
            LoadRunTestCase {
                description: "delete_insert empties a month whose rows the source deleted, though the copy then holds none of that partition (which ClickHouse 26.6 and later refuse to replace from)",
                source_change: "DELETE FROM public.events WHERE day >= '2026-11-01';",
                check_query: "SELECT arrayStringConcat(groupArray(r), ',') || ' / ' || toString(uniqExact(_partition_id)) FROM (SELECT toString(event_id) || ':' || kind AS r, _partition_id FROM raw.app__events ORDER BY event_id)",
                expected_result: "1:open,2:close / 1",
            },
            LoadRunTestCase {
                description: "delete_insert whose window loses its only row upstream still keeps the partition's older rows: it is replaced, not dropped",
                source_change: "DELETE FROM public.visits WHERE id = 2;",
                check_query: "SELECT arrayStringConcat(groupArray(toString(id) || '@' || toString(day)), ',') FROM (SELECT id, day FROM raw.app__visits ORDER BY id)",
                expected_result: "1@2026-10-20",
            },
            LoadRunTestCase {
                description: "delete_insert into a table with a projection, which refuses a lightweight DELETE, rewrites the window's rows instead and keeps the projection",
                source_change: "DELETE FROM public.views WHERE id = 2; INSERT INTO public.views VALUES (3, '2026-10-30');",
                check_query: "SELECT arrayStringConcat(groupArray(toString(id) || '@' || toString(day)), ',') || ' / ' || toString((SELECT count() FROM system.projections WHERE database = 'raw' AND table = 'app__views')) FROM (SELECT id, day FROM raw.app__views ORDER BY id)",
                expected_result: "1@2026-10-20,3@2026-10-30 / 1",
            },
            LoadRunTestCase {
                description: "append adds the new rows' partition and keeps the old",
                source_change: "INSERT INTO public.clicks VALUES (2, '2026-11-02 00:00:00+00');",
                check_query: "SELECT toString(count()) || '/' || toString(uniqExact(id)) FROM raw.app__clicks",
                expected_result: "2/2",
            },
            LoadRunTestCase {
                description: "an append table with its own order_by sorts by it, so its unused unique_key is not checked against its columns",
                source_change: "",
                check_query: "SELECT trim(BOTH '()' FROM sorting_key) FROM system.tables WHERE database = 'raw' AND name = 'app__clicks'",
                expected_result: "id",
            },
            LoadRunTestCase {
                description: "replace mirrors deletes in the source by exchanging a whole table in, keeps hashed values, and the rows sent unpartitioned are partitioned before the swap",
                source_change: "DELETE FROM public.stores WHERE code = 'Y1';",
                check_query: "SELECT arrayStringConcat(groupArray(r), ',') || ' / ' || (SELECT partition_key FROM system.tables WHERE database = 'raw' AND name = 'app__stores') || ' / ' || (SELECT arrayStringConcat(groupArray(partition), ',') FROM (SELECT DISTINCT partition FROM system.parts WHERE database = 'raw' AND table = 'app__stores' AND active ORDER BY partition)) FROM (SELECT code || '@' || city AS r FROM raw.app__stores ORDER BY code)",
                expected_result: "L1@8593b9db65212160979d946950601c26622a219c80f1f122679eb69ec5b96600 / substring(code, 1, 1) / L",
            },
            LoadRunTestCase {
                description: "replace into a database that cannot exchange tables swaps by renames instead, into a partitioned table with its own primary key, whose rows go straight into partitions",
                source_change: "",
                check_query: "SELECT (SELECT engine FROM system.databases WHERE name = 'legacy') || ': ' || (SELECT arrayStringConcat(groupArray(code), ',') FROM (SELECT code FROM legacy.old__stores ORDER BY code))",
                expected_result: "Ordinary: L1",
            },
            LoadRunTestCase {
                description: "a new source column is added to the table and filled",
                source_change: "ALTER TABLE public.stores ADD COLUMN opened date; UPDATE public.stores SET opened = '2020-01-02';",
                check_query: "SELECT arrayStringConcat(groupArray(code || '@' || toString(opened)), ',') FROM raw.app__stores",
                expected_result: "L1@2020-01-02",
            },
            LoadRunTestCase {
                description: "no staging, delta or copy table is left behind",
                source_change: "",
                check_query: "SELECT toString(count()) FROM system.tables WHERE database IN ('raw', 'legacy') AND name LIKE '%sqlload_staging%'",
                expected_result: "0",
            },
        ];
        for test_case in test_cases {
            client
                .batch_execute(test_case.source_change)
                .await
                .map_err(|error| error.to_string())?;
            plan_apply_load_with(&project, &destinations, &PlanOptions::default())
                .await
                .map_err(|error| format!("{}: {error}", test_case.description))?;
            let result = single_text(serving, test_case.check_query.to_owned())
                .await
                .map_err(|error| format!("{}: {error}", test_case.description))?;
            assert_eq!(
                result.as_deref(),
                Some(test_case.expected_result),
                "{}",
                test_case.description
            );
        }
        run_client(&clickhouse, "SYSTEM FLUSH LOGS", &[]).await?;
        let path = run_client(&clickhouse, PUBLISH_PATH, &[]).await?;
        assert_eq!(
            path.trim(),
            "1",
            "partitions are rebuilt by a lightweight DELETE on hard-linked parts exactly where the server can pin it (ClickHouse 25.5 and later), and from their kept rows before"
        );
        let sorted = run_client(&clickhouse, SORTED_DELTAS, &[]).await?;
        assert_eq!(
            sorted.trim(),
            "1",
            "the staged rows go into a partitioned table's delta ordered by its partition key, so each insert block fills few partitions"
        );
        Ok(())
    })
}

#[test]
fn given_a_load_stopped_at_every_statement_when_it_runs_again_then_the_table_was_never_half_published_and_converges()
-> Result<(), String> {
    run_async(|| async move {
        let postgres = start_postgres().await?;
        let clickhouse = start_clickhouse().await?;
        let client = connect(&postgres).await?;
        client
            .batch_execute(SETUP)
            .await
            .map_err(|error| error.to_string())?;
        let project = described_project(&clickhouse_project(
            postgres.port,
            clickhouse.port,
            "stops",
            TABLES,
        ))
        .await?;
        let destinations = connect_targets(&project)
            .await
            .map_err(|error| error.to_string())?;
        // Each table switches between two source states; a stopped run must leave it in one of them, and the rerun in the new one.
        let test_cases = [
            StoppedLoadTestCase {
                description: "a window with a lookahead (today−7 … today+7 style) spanning October and November, so its publish rebuilds two partitions at once, keeping the October row before the window",
                table: "app__events",
                options: PlanOptions {
                    start_cursor: Some("2026-10-25".to_owned()),
                    end_cursor: Some("2026-11-10".to_owned()),
                    ..select_only("app__events")
                },
                query: "SELECT arrayStringConcat(groupArray(r), ',') FROM (SELECT toString(event_id) || ':' || kind || '@' || toString(day) AS r FROM stops.app__events ORDER BY event_id, kind)",
                states: [
                    (
                        "DELETE FROM public.events; INSERT INTO public.events VALUES (1, 'open', '2026-10-20'), (2, 'close', '2026-10-30'), (3, 'open', '2026-11-03');",
                        "1:open@2026-10-20,2:close@2026-10-30,3:open@2026-11-03",
                    ),
                    (
                        "DELETE FROM public.events; INSERT INTO public.events VALUES (1, 'open', '2026-10-20'), (2, 'shut', '2026-10-30'), (5, 'late', '2026-11-08');",
                        "1:open@2026-10-20,2:shut@2026-10-30,5:late@2026-11-08",
                    ),
                ],
                expected_minimum_stops: 8,
            },
            StoppedLoadTestCase {
                description: "a delete_insert read in six 3-day windows across October and November, whose source changes in the first and the last, published once for the whole read",
                table: "app__days",
                options: PlanOptions {
                    start_cursor: Some("2026-10-25".to_owned()),
                    end_cursor: Some("2026-11-10".to_owned()),
                    ..select_only("app__days")
                },
                query: "SELECT arrayStringConcat(groupArray(r), ',') FROM (SELECT toString(id) || '@' || toString(day) AS r FROM stops.app__days ORDER BY id)",
                states: [
                    (
                        "DELETE FROM public.days; INSERT INTO public.days VALUES (1, '2026-10-20'), (2, '2026-10-26'), (3, '2026-11-09');",
                        "1@2026-10-20,2@2026-10-26,3@2026-11-09",
                    ),
                    (
                        "DELETE FROM public.days; INSERT INTO public.days VALUES (1, '2026-10-20'), (4, '2026-10-27'), (5, '2026-11-09');",
                        "1@2026-10-20,4@2026-10-27,5@2026-11-09",
                    ),
                ],
                expected_minimum_stops: 8,
            },
            StoppedLoadTestCase {
                description: "a delete_insert read in cursor order (an index leads with the cursor), cut at every distinct day, whose source changes at both ends, published once for the whole read",
                table: "app__ordered_days",
                options: PlanOptions {
                    start_cursor: Some("2026-10-25".to_owned()),
                    end_cursor: Some("2026-11-10".to_owned()),
                    batch_bytes: Some(1),
                    ..select_only("app__ordered_days")
                },
                query: "SELECT arrayStringConcat(groupArray(r), ',') FROM (SELECT toString(id) || '@' || toString(day) AS r FROM stops.app__ordered_days ORDER BY id)",
                states: [
                    (
                        "DELETE FROM public.ordered_days; INSERT INTO public.ordered_days VALUES (1, '2026-10-20'), (2, '2026-10-26'), (3, '2026-11-09');",
                        "1@2026-10-20,2@2026-10-26,3@2026-11-09",
                    ),
                    (
                        "DELETE FROM public.ordered_days; INSERT INTO public.ordered_days VALUES (1, '2026-10-20'), (4, '2026-10-27'), (5, '2026-11-09');",
                        "1@2026-10-20,4@2026-10-27,5@2026-11-09",
                    ),
                ],
                expected_minimum_stops: 8,
            },
            StoppedLoadTestCase {
                description: "a merge read in 3-day windows across October and November, a key read in two windows keeping the later row and moving partition, published once for the whole read",
                table: "app__versions",
                options: PlanOptions {
                    start_cursor: Some("2026-10-25".to_owned()),
                    end_cursor: Some("2026-11-10".to_owned()),
                    ..select_only("app__versions")
                },
                query: "SELECT arrayStringConcat(groupArray(r), ',') FROM (SELECT toString(id) || ':' || v || '@' || toString(at) AS r FROM stops.app__versions ORDER BY id)",
                states: [
                    (
                        "DELETE FROM public.versions; INSERT INTO public.versions VALUES (1, 'a', '2026-10-26'), (2, 'b', '2026-10-27'), (3, 'c', '2026-11-08');",
                        "1:a@2026-10-26,2:b@2026-10-27,3:c@2026-11-08",
                    ),
                    (
                        "DELETE FROM public.versions; INSERT INTO public.versions VALUES (1, 'x', '2026-10-26'), (1, 'a2', '2026-11-05'), (2, 'b', '2026-10-27'), (3, 'c2', '2026-11-09');",
                        "1:a2@2026-11-05,2:b@2026-10-27,3:c2@2026-11-09",
                    ),
                ],
                expected_minimum_stops: 8,
            },
            StoppedLoadTestCase {
                description: "a replace exchanging a whole table in, its rows sent unpartitioned and partitioned before the swap",
                table: "app__stores",
                options: select_only("app__stores"),
                query: "SELECT arrayStringConcat(groupArray(code), ',') || ' / ' || (SELECT arrayStringConcat(groupArray(partition), ',') FROM (SELECT DISTINCT partition FROM system.parts WHERE database = 'stops' AND table = 'app__stores' AND active ORDER BY partition)) FROM (SELECT code FROM stops.app__stores ORDER BY code)",
                states: [
                    (
                        "DELETE FROM public.stores; INSERT INTO public.stores VALUES ('L1', 'Leeds'), ('Y1', 'York');",
                        "L1,Y1 / L,Y",
                    ),
                    (
                        "DELETE FROM public.stores; INSERT INTO public.stores VALUES ('B1', 'Bath'), ('Y1', 'York');",
                        "B1,Y1 / B,Y",
                    ),
                ],
                expected_minimum_stops: 3,
            },
        ];
        let set_state = async |sql: &'static str| {
            client
                .batch_execute(sql)
                .await
                .map_err(|error| error.to_string())
        };
        for test_case in &test_cases {
            let unstopped =
                run_clickhouse_stops(&project, &destinations, &set_state, ("stops", test_case))
                    .await
                    .map_err(|error| format!("{}: {error}", test_case.description))?;
            assert!(
                unstopped.is_some_and(|stops| stops >= test_case.expected_minimum_stops),
                "{}: a run finished unstopped after {unstopped:?} stop points",
                test_case.description
            );
        }
        Ok(())
    })
}

#[test]
fn given_source_columns_widened_when_loading_into_clickhouse_then_columns_a_key_index_or_aggregating_projection_holds_are_refused_until_a_reload_rebuilds_them()
-> Result<(), String> {
    run_async(|| async move {
        let postgres = start_postgres().await?;
        let clickhouse = start_clickhouse().await?;
        let client = connect(&postgres).await?;
        client
            .batch_execute(
                "CREATE TABLE public.lots (id numeric(10,0), qty numeric(10,0), a numeric(10,0), g numeric(10,0), s numeric(10,0)); INSERT INTO public.lots VALUES (1, 7, 1, 1, 1);",
            )
            .await
            .map_err(|error| error.to_string())?;
        run_client(&clickhouse, "CREATE DATABASE keys", &[]).await?;
        let project = described_project(&clickhouse_project(
            postgres.port,
            clickhouse.port,
            "keys",
            "[sources.app.tables.\"public.lots\"]\nwrite_strategy = \"append\"\norder_by = \"id\"\n",
        ))
        .await?;
        let destinations = connect_targets(&project)
            .await
            .map_err(|error| error.to_string())?;
        let serving = destinations
            .get("dev")
            .ok_or_else(|| "no ClickHouse destination".to_owned())?;
        plan_apply_load_with(&project, &destinations, &PlanOptions::default()).await?;
        run_client(&clickhouse, HOLDERS, &[]).await?;
        let test_cases = [
            RefusedRunTestCase {
                description: "a widened column only a projection sorts by is widened in place",
                source_change: "ALTER TABLE public.lots ALTER COLUMN qty TYPE numeric(20,0); INSERT INTO public.lots VALUES (2, 12345678901234567890, 2, 2, 2);",
                reload: false,
                expected_refusal: "",
                check_query: SHAPE,
                expected_result: "id Decimal(10, 0), qty Decimal(20, 0), a Decimal(10, 0), g Decimal(10, 0), s Decimal(10, 0) / 3 rows / id / 3 projections, 1 index",
            },
            RefusedRunTestCase {
                description: "a widened column a skip index covers is refused at plan, naming the index",
                source_change: "ALTER TABLE public.lots ALTER COLUMN a TYPE numeric(20,0);",
                reload: false,
                expected_refusal: "a (decimal(10,0)) is in skip index a_range, and ClickHouse can't change the type of a column there, so MODIFY COLUMN `a` Nullable(Decimal(20, 0)) would fail mid-load",
                check_query: SHAPE,
                expected_result: "id Decimal(10, 0), qty Decimal(20, 0), a Decimal(10, 0), g Decimal(10, 0), s Decimal(10, 0) / 3 rows / id / 3 projections, 1 index",
            },
            RefusedRunTestCase {
                description: "a widened column a projection groups by is refused at plan, naming the projection",
                source_change: "ALTER TABLE public.lots ALTER COLUMN g TYPE numeric(20,0);",
                reload: false,
                expected_refusal: "g (decimal(10,0)) is in projection by_g, and ClickHouse can't change the type of a column there",
                check_query: SHAPE,
                expected_result: "id Decimal(10, 0), qty Decimal(20, 0), a Decimal(10, 0), g Decimal(10, 0), s Decimal(10, 0) / 3 rows / id / 3 projections, 1 index",
            },
            RefusedRunTestCase {
                description: "a widened column a projection aggregates is refused at plan, naming the projection",
                source_change: "ALTER TABLE public.lots ALTER COLUMN s TYPE numeric(20,0);",
                reload: false,
                expected_refusal: "s (decimal(10,0)) is in projection sum_s, and ClickHouse can't change the type of a column there",
                check_query: SHAPE,
                expected_result: "id Decimal(10, 0), qty Decimal(20, 0), a Decimal(10, 0), g Decimal(10, 0), s Decimal(10, 0) / 3 rows / id / 3 projections, 1 index",
            },
            RefusedRunTestCase {
                description: "a widened column in the sorting key is refused at plan, naming the MODIFY COLUMN ClickHouse would refuse mid-load and --reload, and the table keeps its types and rows",
                source_change: "ALTER TABLE public.lots ALTER COLUMN id TYPE numeric(20,0); INSERT INTO public.lots VALUES (12345678901234567890, 8, 3, 3, 3);",
                reload: false,
                expected_refusal: "id (decimal(10,0)) is in one of the table's keys, and ClickHouse can't change the type of a column there, so MODIFY COLUMN `id` Nullable(Decimal(20, 0)) would fail mid-load; pin the table's type (columns = { id = \"decimal(10,0)\" }), or rebuild the table with the new type with --reload",
                check_query: SHAPE,
                expected_result: "id Decimal(10, 0), qty Decimal(20, 0), a Decimal(10, 0), g Decimal(10, 0), s Decimal(10, 0) / 3 rows / id / 3 projections, 1 index",
            },
            RefusedRunTestCase {
                description: "--reload rebuilds the table with every column widened, keeping its sorting key, index and projections, and reloads every row",
                source_change: "",
                reload: true,
                expected_refusal: "",
                check_query: SHAPE,
                expected_result: "id Decimal(20, 0), qty Decimal(20, 0), a Decimal(20, 0), g Decimal(20, 0), s Decimal(20, 0) / 3 rows / id / 3 projections, 1 index",
            },
        ];
        for test_case in test_cases {
            client
                .batch_execute(test_case.source_change)
                .await
                .map_err(|error| error.to_string())?;
            let options = PlanOptions {
                reload: test_case.reload,
                ..PlanOptions::default()
            };
            let outcome = plan_apply_load_with(&project, &destinations, &options).await;
            let refusal = outcome.err().unwrap_or_default();
            assert!(
                (refusal.is_empty() && test_case.expected_refusal.is_empty())
                    || (!test_case.expected_refusal.is_empty()
                        && refusal.contains(test_case.expected_refusal)),
                "{}: {refusal}",
                test_case.description
            );
            let result = single_text(serving, test_case.check_query.to_owned())
                .await
                .map_err(|error| format!("{}: {error}", test_case.description))?;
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
fn given_a_clickhouse_column_migrated_to_a_native_type_when_loading_a_postgres_date_then_a_date_loads_and_a_datetime_is_refused_naming_a_type()
-> Result<(), String> {
    let test_cases = [
        NativeColumnTestCase {
            description: "a Postgres source can't read a date as native(\"DateTime\"), so the refusal names Nullable(Date32), which then loads",
            migrated_to: "DateTime DEFAULT toDateTime('1970-01-01 00:00:00')",
            expected_refusal: "day is native(\"DateTime\") in the table but date in the source; this source can't read a column as native(\"DateTime\"), so migrate the column to a type that holds date, for example Nullable(Date32), or exclude day",
            fix: "Nullable(Date32)",
            expected_days: "2026-01-02, 2026-03-04",
        },
        NativeColumnTestCase {
            description: "a date loads into a Date column as it is, checked against its range",
            migrated_to: "Date DEFAULT toDate('1970-01-01')",
            expected_refusal: "",
            fix: "Date DEFAULT toDate('1970-01-01')",
            expected_days: "2026-01-02, 2026-03-04",
        },
    ];
    run_async(|| async move {
        let postgres = start_postgres().await?;
        let clickhouse = start_clickhouse().await?;
        let client = connect(&postgres).await?;
        for test_case in &test_cases {
            client
                .batch_execute(
                    "DROP TABLE IF EXISTS public.days; CREATE TABLE public.days (id numeric(10,0), day date); INSERT INTO public.days VALUES (1, '2026-01-02');",
                )
                .await
                .map_err(|error| error.to_string())?;
            run_client(&clickhouse, "DROP DATABASE IF EXISTS native_days", &[]).await?;
            run_client(&clickhouse, "CREATE DATABASE native_days", &[]).await?;
            let project = described_project(&clickhouse_project(
                postgres.port,
                clickhouse.port,
                "native_days",
                "[sources.app.tables.\"public.days\"]\nwrite_strategy = \"append\"\norder_by = \"id\"\n",
            ))
            .await?;
            let destinations = connect_targets(&project)
                .await
                .map_err(|error| error.to_string())?;
            let serving = destinations
                .get("dev")
                .ok_or_else(|| "no ClickHouse destination".to_owned())?;
            plan_apply_load_with(&project, &destinations, &PlanOptions::default()).await?;
            let migrate =
                |to: &str| format!("ALTER TABLE native_days.app__days MODIFY COLUMN day {to}");
            run_client(&clickhouse, &migrate(test_case.migrated_to), &[]).await?;
            client
                .batch_execute("INSERT INTO public.days VALUES (2, '2026-03-04');")
                .await
                .map_err(|error| error.to_string())?;

            let refusal = plan_apply_load_with(&project, &destinations, &PlanOptions::default())
                .await
                .err()
                .unwrap_or_default();
            run_client(&clickhouse, &migrate(test_case.fix), &[]).await?;
            plan_apply_load_with(&project, &destinations, &PlanOptions::default())
                .await
                .map_err(|error| format!("{}: {error}", test_case.description))?;
            let days = single_text(
                serving,
                "SELECT arrayStringConcat(arraySort(groupUniqArray(toString(day))), ', ') FROM native_days.app__days".to_owned(),
            )
            .await
            .map_err(|error| error.to_string())?;

            assert!(
                refusal.contains(test_case.expected_refusal),
                "{}: {refusal}",
                test_case.description
            );
            assert_eq!(
                days.as_deref(),
                Some(test_case.expected_days),
                "{}",
                test_case.description
            );
        }
        Ok(())
    })
}
