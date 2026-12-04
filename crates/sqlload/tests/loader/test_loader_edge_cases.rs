use sqlload_testkit::postgres::main::connect::connect;
use sqlload_testkit::postgres::main::start_postgres::start_postgres;

use crate::helpers::{run_async, run_scenario};
use crate::test_types::{ScenarioRun, ScenarioTestCase};

const OK: ScenarioRun = ScenarioRun {
    source_change: "",
    destination_change: "",
    expected_error: "",
    expected_plan: "",
    reload: false,
    window: (None, None),
    settings: "",
    select: &[],
};

#[test]
fn given_edge_cases_when_loading_postgres_into_duckdb_then_tables_stay_correct()
-> Result<(), String> {
    let test_cases = [
        ScenarioTestCase {
            description: "a load that fails mid-read leaves the table as it was, and a rerun recovers",
            setup: "CREATE TABLE public.prices (id int8 PRIMARY KEY, amount numeric(10,2), updated_at timestamptz NOT NULL);
                    INSERT INTO public.prices VALUES (1, 1.00, '2026-11-01 00:00:00+00'), (2, 2.00, '2026-11-01 00:00:00+00');",
            settings: "write_strategy = \"replace\"\n[sources.app.tables.\"public.prices\"]\nwrite_strategy = \"merge\"\nunique_key = \"{primary_key}\"\ncursor_column = \"updated_at\"\ncolumns = { amount = \"decimal(10,2)\" }\n",
            runs: &[
                OK,
                ScenarioRun {
                    source_change: "ALTER TABLE public.prices ALTER COLUMN amount TYPE numeric;
                                    UPDATE public.prices SET amount = 5.00, updated_at = '2026-11-02 00:00:00+00' WHERE id = 1;
                                    INSERT INTO public.prices VALUES (3, 'NaN', '2026-11-02 00:00:00+00');",
                    destination_change: "",
                    expected_error: "NaN and infinite numerics cannot be loaded",
                    ..OK
                },
                ScenarioRun {
                    source_change: "DELETE FROM public.prices WHERE id = 3;",
                    destination_change: "",
                    expected_plan: "reads   updated_at >= 2026-11-01 00:00:00.000+00 (warehouse maximum)",
                    ..OK
                },
            ],
            check_query: "SELECT string_agg(id || '=' || amount, ',' ORDER BY id) || ' staging:' || (SELECT count(*) FROM information_schema.tables WHERE table_name LIKE '%sqlload_staging%') FROM raw.app__prices",
            expected_result: "1=5.00,2=2.00 staging:0",
        },
        ScenarioTestCase {
            description: "append reads after an integer cursor's maximum: the first run includes cursor_start, a re-run with no change loads nothing, a new row loads once",
            setup: "CREATE TABLE public.ticks (seq int8, note text);
                    INSERT INTO public.ticks VALUES (1, 'a'), (2, 'b');",
            settings: "write_strategy = \"append\"\ncursor_column = \"seq\"\ncursor_start = \"1\"\n[sources.app.tables.\"public.ticks\"]\n",
            runs: &[
                OK,
                ScenarioRun {
                    expected_plan: "reads   seq > 2 (warehouse maximum)",
                    ..OK
                },
                ScenarioRun {
                    source_change: "INSERT INTO public.ticks VALUES (3, 'c');",
                    ..OK
                },
                OK,
            ],
            check_query: "SELECT string_agg(seq || note, ',' ORDER BY seq) FROM raw.app__ticks",
            expected_result: "1a,2b,3c",
        },
        ScenarioTestCase {
            description: "append reads after a timestamp cursor's maximum: a re-run with no change loads nothing, a new row loads once",
            setup: "CREATE TABLE public.ticks (at timestamptz, note text);
                    INSERT INTO public.ticks VALUES ('2026-11-01 10:00:00+00', 'a'), ('2026-11-01 11:00:00+00', 'b');",
            settings: "write_strategy = \"append\"\ncursor_column = \"at\"\n[sources.app.tables.\"public.ticks\"]\n",
            runs: &[
                OK,
                OK,
                ScenarioRun {
                    source_change: "INSERT INTO public.ticks VALUES ('2026-11-01 11:00:01+00', 'c');",
                    ..OK
                },
                OK,
            ],
            check_query: "SELECT string_agg(note, ',' ORDER BY note) FROM raw.app__ticks",
            expected_result: "a,b,c",
        },
        ScenarioTestCase {
            description: "append_cursor_inclusive = true opts back into re-reading the maximum, and plan warns that each run appends it again",
            setup: "CREATE TABLE public.ticks (seq int8, note text);
                    INSERT INTO public.ticks VALUES (1, 'a'), (2, 'b');",
            settings: "write_strategy = \"append\"\ncursor_column = \"seq\"\nappend_cursor_inclusive = true\n[sources.app.tables.\"public.ticks\"]\n",
            runs: &[
                ScenarioRun {
                    expected_plan: "append_cursor_inclusive = true reads from the maximum seq itself, so every run appends the rows at that value again",
                    ..OK
                },
                ScenarioRun {
                    expected_plan: "reads   seq >= 2 (warehouse maximum)",
                    ..OK
                },
            ],
            check_query: "SELECT string_agg(seq || note, ',' ORDER BY seq) FROM raw.app__ticks",
            expected_result: "1a,2b,2b",
        },
        ScenarioTestCase {
            description: "append with a date cursor is refused, pointing to delete_insert",
            setup: "CREATE TABLE public.days (day date, total int4);
                    INSERT INTO public.days VALUES ('2026-11-01', 1);",
            settings: "write_strategy = \"append\"\ncursor_column = \"day\"\n[sources.app.tables.\"public.days\"]\n",
            runs: &[ScenarioRun {
                expected_error: "write_strategy = \"append\" cannot follow the date cursor day: rows added later to its last day would be lost (or, with append_cursor_inclusive = true, the whole day appended again on every run); use delete_insert",
                ..OK
            }],
            check_query: "SELECT CAST(count(*) AS VARCHAR) FROM information_schema.tables WHERE table_schema = 'raw'",
            expected_result: "0",
        },
        ScenarioTestCase {
            description: "a column dropped by hand is added back, and one added by hand is left alone",
            setup: "CREATE TABLE public.stores (code text PRIMARY KEY, city text);
                    INSERT INTO public.stores VALUES ('L1', 'Leeds');",
            settings: "write_strategy = \"replace\"\n[sources.app.tables.\"public.stores\"]\n",
            runs: &[
                OK,
                ScenarioRun {
                    source_change: "",
                    destination_change: "ALTER TABLE raw.app__stores DROP COLUMN city; ALTER TABLE raw.app__stores ADD COLUMN note VARCHAR",
                    ..OK
                },
            ],
            check_query: "SELECT string_agg(code || '@' || city || '/' || coalesce(note, 'null'), ',') FROM raw.app__stores",
            expected_result: "L1@Leeds/null",
        },
        ScenarioTestCase {
            description: "new_tables = skip: tables present at the first load are approved, and a later one loads only once include names it exactly",
            setup: "CREATE TABLE public.present (id int8 PRIMARY KEY);",
            settings: "include = [\"public.*\", \"public.approved\"]\nwrite_strategy = \"replace\"\nnew_tables = \"skip\"\n",
            runs: &[
                OK,
                ScenarioRun {
                    source_change: "CREATE TABLE public.later (id int8 PRIMARY KEY); CREATE TABLE public.approved (id int8 PRIMARY KEY);",
                    settings: "[sources.app.tables.\"public.later\"]\n[sources.app.tables.\"public.approved\"]\n",
                    ..OK
                },
            ],
            check_query: "SELECT string_agg(table_name, ',' ORDER BY table_name) FROM information_schema.tables WHERE table_schema = 'raw'",
            expected_result: "app__approved,app__present",
        },
        ScenarioTestCase {
            description: "new_tables = skip: selecting only a later table does not make it look present at the first load",
            setup: "CREATE TABLE public.present (id int8 PRIMARY KEY);",
            settings: "write_strategy = \"replace\"\nnew_tables = \"skip\"\n",
            runs: &[
                OK,
                ScenarioRun {
                    source_change: "CREATE TABLE public.later (id int8 PRIMARY KEY);",
                    select: &["public.later"],
                    ..OK
                },
            ],
            check_query: "SELECT string_agg(table_name, ',' ORDER BY table_name) FROM information_schema.tables WHERE table_schema = 'raw'",
            expected_result: "app__present",
        },
        ScenarioTestCase {
            description: "new_tables = fail stops the plan and names a table that appears after the first load",
            setup: "CREATE TABLE public.present (id int8 PRIMARY KEY);",
            settings: "write_strategy = \"replace\"\nnew_tables = \"fail\"\n",
            runs: &[
                OK,
                ScenarioRun {
                    source_change: "CREATE TABLE public.later (id int8 PRIMARY KEY);",
                    destination_change: "",
                    expected_error: "raw.app__later\n    └── reason  new table and new_tables = \"fail\"; add it to include or exclude it",
                    ..OK
                },
            ],
            check_query: "SELECT string_agg(table_name, ',' ORDER BY table_name) FROM information_schema.tables WHERE table_schema = 'raw'",
            expected_result: "app__present",
        },
        ScenarioTestCase {
            description: "a discovered table needs no description; one with a source comment carries it to the destination table",
            setup: "CREATE TABLE public.plain (id int8 PRIMARY KEY); CREATE TABLE public.noted (id int8 PRIMARY KEY); COMMENT ON TABLE public.noted IS 'Noted it''s here.';",
            settings: "write_strategy = \"replace\"\n",
            runs: &[OK],
            check_query: "SELECT string_agg(table_name || '=' || coalesce(comment, 'null'), ',' ORDER BY table_name) FROM duckdb_tables() WHERE schema_name = 'raw'",
            expected_result: "app__noted=Noted it's here.,app__plain=null",
        },
        ScenarioTestCase {
            description: "a table entry whose description is empty loads, with no comment, even over the source table's own",
            setup: "CREATE TABLE public.listed (id int8 PRIMARY KEY); COMMENT ON TABLE public.listed IS 'Only the source says so.';",
            settings: "write_strategy = \"replace\"\n[sources.app.tables.\"public.listed\"]\ndescription = \"\"\n",
            runs: &[OK],
            check_query: "SELECT string_agg(table_name || '=' || coalesce(comment, 'null'), ',' ORDER BY table_name) FROM duckdb_tables() WHERE schema_name = 'raw'",
            expected_result: "app__listed=null",
        },
        ScenarioTestCase {
            description: "tables named in include need no table entry: one without a comment loads with none, one with its source comment carries it",
            setup: "CREATE TABLE public.named (id int8 PRIMARY KEY); CREATE TABLE public.noted (id int8 PRIMARY KEY); COMMENT ON TABLE public.noted IS 'Noted here.';",
            settings: "include = [\"public.named\", \"public.noted\"]\nwrite_strategy = \"replace\"\n",
            runs: &[OK],
            check_query: "SELECT string_agg(table_name || '=' || coalesce(comment, 'null'), ',' ORDER BY table_name) FROM duckdb_tables() WHERE schema_name = 'raw'",
            expected_result: "app__named=null,app__noted=Noted here.",
        },
        ScenarioTestCase {
            description: "--reload rebuilds a table whose source type changed incompatibly",
            setup: "CREATE TABLE public.codes (id int8 PRIMARY KEY, code int4);
                    INSERT INTO public.codes VALUES (1, 10);",
            settings: "write_strategy = \"replace\"\n[sources.app.tables.\"public.codes\"]\n",
            runs: &[
                OK,
                ScenarioRun {
                    source_change: "ALTER TABLE public.codes ALTER COLUMN code TYPE text; UPDATE public.codes SET code = 'A-10';",
                    expected_error: "code is int in the table but text in the source",
                    ..OK
                },
                ScenarioRun {
                    reload: true,
                    ..OK
                },
            ],
            check_query: "SELECT string_agg(id || '=' || code || ':' || typeof(code), ',') FROM raw.app__codes",
            expected_result: "1=A-10:VARCHAR",
        },
        ScenarioTestCase {
            description: "--reload of a merge refuses a NULL key under null_keys = \"fail\" as a merge does, and the table keeps its rows",
            setup: "CREATE TABLE public.parts (id int8, v text);
                    INSERT INTO public.parts VALUES (1, 'a'), (2, 'b');",
            settings: "[sources.app.tables.\"public.parts\"]\nwrite_strategy = \"merge\"\nunique_key = [\"id\"]\nnull_keys = \"fail\"\n",
            runs: &[
                OK,
                ScenarioRun {
                    source_change: "INSERT INTO public.parts VALUES (NULL, 'c');",
                    reload: true,
                    expected_error: "the loaded rows hold a NULL in its unique_key: 1 row(s) have no id",
                    ..OK
                },
            ],
            check_query: "SELECT string_agg(COALESCE(CAST(id AS VARCHAR), 'NULL') || ':' || v, ',' ORDER BY id NULLS LAST) FROM raw.app__parts",
            expected_result: "1:a,2:b",
        },
        ScenarioTestCase {
            description: "--reload into a table another tool named replaces the numbers an earlier load recorded, so a later load fills the rebuilt column rather than a new numbered one",
            setup: "CREATE TABLE public.notes (id int8, \"X:MEAN\" float8, \"Note\" text, note text, line text, line_2 text);
                    INSERT INTO public.notes VALUES (1, 0.5, 'A', 'a', 'l', 'l2');",
            settings: "[sources.app.tables.\"public.notes\"]\nwrite_strategy = \"append\"\n",
            runs: &[
                ScenarioRun {
                    destination_change: "CREATE SCHEMA IF NOT EXISTS raw; CREATE TABLE raw.app__notes (\"X:MEAN\" DOUBLE)",
                    ..OK
                },
                ScenarioRun {
                    source_change: "ALTER TABLE public.notes DROP COLUMN \"Note\";",
                    reload: true,
                    ..OK
                },
                ScenarioRun {
                    source_change: "INSERT INTO public.notes VALUES (2, 0.7, 'b', 'm', 'm2');",
                    ..OK
                },
            ],
            check_query: "SELECT string_agg(id || '=' || COALESCE(note, 'NULL'), ',' ORDER BY id) || ' note_1:' || (SELECT count(*) FROM information_schema.columns WHERE table_name = 'app__notes' AND column_name = 'note_1') FROM raw.app__notes",
            expected_result: "1=a,1=a,2=b note_1:0",
        },
        ScenarioTestCase {
            description: "two source columns loading into a column another tool made fail naming both",
            setup: "CREATE TABLE public.scores (id int8, \"Score\" int8, \"SCORE\" int8);
                    INSERT INTO public.scores VALUES (1, 1, 2);",
            settings: "[sources.app.tables.\"public.scores\"]\nwrite_strategy = \"append\"\n",
            runs: &[
                ScenarioRun {
                    destination_change: "CREATE SCHEMA IF NOT EXISTS raw; CREATE TABLE raw.app__scores (id BIGINT, \"SCORE\" BIGINT)",
                    reload: false,
                    expected_error: "now both load as SCORE, which the table already has",
                    ..OK
                },
            ],
            check_query: "SELECT (SELECT string_agg(column_name, ',' ORDER BY column_name) FROM information_schema.columns WHERE table_name = 'app__scores' AND column_name NOT LIKE '\\_sqlload%' ESCAPE '\\')",
            expected_result: "SCORE,id",
        },
        ScenarioTestCase {
            description: "--reload fails the same pair the same way, as the rebuilt table keeps that column",
            setup: "CREATE TABLE public.scores (id int8, \"Score\" int8, \"SCORE\" int8);
                    INSERT INTO public.scores VALUES (1, 1, 2);",
            settings: "[sources.app.tables.\"public.scores\"]\nwrite_strategy = \"append\"\n",
            runs: &[
                ScenarioRun {
                    destination_change: "CREATE SCHEMA IF NOT EXISTS raw; CREATE TABLE raw.app__scores (id BIGINT, \"SCORE\" BIGINT)",
                    reload: true,
                    expected_error: "now both load as SCORE, which the table already has",
                    ..OK
                },
            ],
            check_query: "SELECT (SELECT string_agg(column_name, ',' ORDER BY column_name) FROM information_schema.columns WHERE table_name = 'app__scores' AND column_name NOT LIKE '\\_sqlload%' ESCAPE '\\')",
            expected_result: "SCORE,id",
        },
        ScenarioTestCase {
            description: "--reload into another tool's table still numbers a clash among new columns",
            setup: "CREATE TABLE public.notes (id int8, \"Note\" text, note text);
                    INSERT INTO public.notes VALUES (1, 'A', 'a');",
            settings: "[sources.app.tables.\"public.notes\"]\nwrite_strategy = \"append\"\n",
            runs: &[
                ScenarioRun {
                    destination_change: "CREATE SCHEMA IF NOT EXISTS raw; CREATE TABLE raw.app__notes (id BIGINT)",
                    reload: true,
                    ..OK
                },
            ],
            check_query: "SELECT count(*) || '|' || (SELECT string_agg(column_name, ',' ORDER BY column_name) FROM information_schema.columns WHERE table_name = 'app__notes' AND column_name NOT LIKE '\\_sqlload%' ESCAPE '\\') FROM raw.app__notes",
            expected_result: "1|id,note,note_1",
        },
        ScenarioTestCase {
            description: "--reload renumbers a pair an earlier load numbered itself, as a plain load keeps it",
            setup: "CREATE TABLE public.notes (id int8, \"Note\" text, note text);
                    INSERT INTO public.notes VALUES (1, 'A', 'a');",
            settings: "[sources.app.tables.\"public.notes\"]\nwrite_strategy = \"append\"\n",
            runs: &[
                OK,
                ScenarioRun {
                    reload: true,
                    ..OK
                },
            ],
            check_query: "SELECT count(*) || '|' || (SELECT string_agg(column_name, ',' ORDER BY column_name) FROM information_schema.columns WHERE table_name = 'app__notes' AND column_name NOT LIKE '\\_sqlload%' ESCAPE '\\') FROM raw.app__notes",
            expected_result: "1|id,note,note_1",
        },
        ScenarioTestCase {
            description: "a backfill window replaces only its own range with delete_insert",
            setup: "CREATE TABLE public.days (day date, total int4);
                    INSERT INTO public.days VALUES ('2026-11-01', 1), ('2026-11-02', 2), ('2026-11-03', 3);",
            settings: "[sources.app.tables.\"public.days\"]\nwrite_strategy = \"delete_insert\"\ncursor_column = \"day\"\n",
            runs: &[
                OK,
                ScenarioRun {
                    source_change: "UPDATE public.days SET total = total * 10;",
                    window: (Some("2026-11-02"), Some("2026-11-03")),
                    ..OK
                },
            ],
            check_query: "SELECT string_agg(CAST(day AS VARCHAR) || '=' || total, ',' ORDER BY day) FROM raw.app__days",
            expected_result: "2026-11-01=1,2026-11-02=20,2026-11-03=3",
        },
        ScenarioTestCase {
            description: "one cursor range over a timestamp and an integer cursor is refused for both, naming each table's cursor type",
            setup: "CREATE TABLE public.events (at timestamptz, n int4);
                    CREATE TABLE public.counts (at timestamptz, n int4);
                    INSERT INTO public.events VALUES ('2026-11-01', 1), ('2026-11-03', 3);
                    INSERT INTO public.counts VALUES ('2026-11-01', 1), ('2026-11-03', 3);",
            settings: "[sources.app.tables.\"public.events\"]\nwrite_strategy = \"append\"\ncursor_column = \"at\"\n[sources.app.tables.\"public.counts\"]\nwrite_strategy = \"append\"\ncursor_column = \"n\"\n",
            runs: &[ScenarioRun {
                window: (Some("2026-11-02"), None),
                expected_error: "app__counts (integer), app__events (date or timestamp)",
                ..OK
            }],
            check_query: "SELECT CAST(count(*) AS VARCHAR) FROM information_schema.tables WHERE table_schema = 'raw'",
            expected_result: "0",
        },
        ScenarioTestCase {
            description: "varchar(n) and text cursors compare alike, so one range applies to both",
            setup: "CREATE TABLE public.codes (code varchar(8));
                    CREATE TABLE public.names (code text);
                    INSERT INTO public.codes VALUES ('a'), ('c');
                    INSERT INTO public.names VALUES ('a'), ('c');",
            settings: "[sources.app.tables.\"public.codes\"]\nwrite_strategy = \"append\"\ncursor_column = \"code\"\n[sources.app.tables.\"public.names\"]\nwrite_strategy = \"append\"\ncursor_column = \"code\"\n",
            runs: &[ScenarioRun {
                window: (Some("b"), None),
                ..OK
            }],
            check_query: "SELECT (SELECT string_agg(code, ',') FROM raw.app__codes) || '|' || (SELECT string_agg(code, ',') FROM raw.app__names)",
            expected_result: "c|c",
        },
        ScenarioTestCase {
            description: "under naming = \"source\", a mask naming a column in another case masks that column rather than loading it in clear",
            setup: "CREATE TABLE public.users (id int8 PRIMARY KEY, \"Email\" text);
                    INSERT INTO public.users VALUES (1, 'a@example.com');",
            settings: "write_strategy = \"replace\"\nnaming = \"source\"\n[sources.app.tables.\"public.users\"]\nmask = { email = \"hash\" }\n",
            runs: &[OK],
            check_query: "SELECT CAST(count(*) AS VARCHAR) || '/' || CAST(count(*) FILTER (WHERE \"Email\" = 'a@example.com') AS VARCHAR) FROM raw.app__users",
            expected_result: "1/0",
        },
        ScenarioTestCase {
            description: "a unique_key naming no column, in another case, stops the plan with the nearest column in both spellings",
            setup: "CREATE TABLE public.items (\"RecordId\" int8, \"RecordUpdDate\" timestamptz);
                    INSERT INTO public.items VALUES (1, '2026-11-01');",
            settings: "write_strategy = \"merge\"\nunique_key = [\"recordid\"]\n",
            runs: &[ScenarioRun {
                expected_error: "unique_key column \"recordid\" is not a column of the table; did you mean RecordId (loads as record_id)?",
                ..OK
            }],
            check_query: "SELECT CAST(count(*) AS VARCHAR) FROM information_schema.tables WHERE table_schema = 'raw'",
            expected_result: "0",
        },
        ScenarioTestCase {
            description: "a unique_key naming no column at all stops the plan instead of failing the load in the warehouse",
            setup: "CREATE TABLE public.items (\"RecordId\" int8, \"RecordUpdDate\" timestamptz);
                    INSERT INTO public.items VALUES (1, '2026-11-01');",
            settings: "write_strategy = \"merge\"\nunique_key = [\"nosuchcol\"]\n",
            runs: &[ScenarioRun {
                expected_error: "unique_key column \"nosuchcol\" is not a column of the table",
                ..OK
            }],
            check_query: "SELECT CAST(count(*) AS VARCHAR) FROM information_schema.tables WHERE table_schema = 'raw'",
            expected_result: "0",
        },
        ScenarioTestCase {
            description: "a misspelled cursor_column is named as one, not as a column the load drops",
            setup: "CREATE TABLE public.items (\"RecordId\" int8, \"RecordUpdDate\" timestamptz);
                    INSERT INTO public.items VALUES (1, '2026-11-01');",
            settings: "write_strategy = \"append\"\ncursor_column = \"recordupddate\"\n",
            runs: &[ScenarioRun {
                expected_error: "cursor_column column \"recordupddate\" is not a column of the table; did you mean RecordUpdDate (loads as record_upd_date)?",
                ..OK
            }],
            check_query: "SELECT CAST(count(*) AS VARCHAR) FROM information_schema.tables WHERE table_schema = 'raw'",
            expected_result: "0",
        },
        ScenarioTestCase {
            description: "a source's replace_key that a table's own strategy doesn't use is not checked against that table",
            setup: "CREATE TABLE public.customers (id int8 PRIMARY KEY, name text);
                    INSERT INTO public.customers VALUES (1, 'a');",
            settings: "write_strategy = \"delete_insert\"\nreplace_key = [\"batch_id\"]\n[sources.app.tables.\"public.customers\"]\nwrite_strategy = \"merge\"\nunique_key = [\"id\"]\n",
            runs: &[OK],
            check_query: "SELECT string_agg(id || ':' || name, ',') FROM raw.app__customers",
            expected_result: "1:a",
        },
        ScenarioTestCase {
            description: "a table naming no column is checked only when it is selected, so loading another table of its source passes",
            setup: "CREATE TABLE public.orders (id int8);
                    CREATE TABLE public.audit (id int8);
                    INSERT INTO public.orders VALUES (1), (2);",
            settings: "write_strategy = \"replace\"\n[sources.app.tables.\"public.audit\"]\nwrite_strategy = \"merge\"\nunique_key = [\"nosuchcol\"]\n",
            runs: &[ScenarioRun {
                select: &["public.orders"],
                ..OK
            }],
            check_query: "SELECT CAST(count(*) AS VARCHAR) FROM raw.app__orders",
            expected_result: "2",
        },
        ScenarioTestCase {
            description: "new_tables = skip: a loaded table whose setting names no column stops the plan instead of being skipped as new",
            setup: "CREATE TABLE public.orders (id int8);
                    CREATE TABLE public.events (id int8, updated_at timestamptz);
                    INSERT INTO public.orders VALUES (1);
                    INSERT INTO public.events VALUES (1, '2026-11-01');",
            settings: "include = [\"public.*\"]\nwrite_strategy = \"replace\"\nnew_tables = \"skip\"\n",
            runs: &[
                OK,
                ScenarioRun {
                    settings: "[sources.app.tables.\"public.events\"]\nwrite_strategy = \"append\"\ncursor_column = \"updatd_at\"\n",
                    expected_error: "cursor_column column \"updatd_at\" is not a column of the table; did you mean updated_at?",
                    ..OK
                },
            ],
            check_query: "SELECT CAST(count(*) AS VARCHAR) FROM raw.app__events",
            expected_result: "1",
        },
        ScenarioTestCase {
            description: "two tables snake_case loads into one table stop the plan, naming both",
            setup: "CREATE TABLE public.\"order-items\" (id int8); CREATE TABLE public.order_items (id int8);",
            settings: "write_strategy = \"replace\"\n",
            runs: &[ScenarioRun {
                expected_error: "public.order-items and public.order_items: both load as table app__order_items; give one a name of its own with name",
                ..OK
            }],
            check_query: "SELECT CAST(count(*) AS VARCHAR) FROM information_schema.tables WHERE table_schema = 'raw'",
            expected_result: "0",
        },
        ScenarioTestCase {
            description: "a table under naming = \"source\" that loads into the table another one's snake_case name gives stops the plan",
            setup: "CREATE TABLE public.\"order-items\" (id int8); CREATE TABLE public.order_items (id int8);",
            settings: "write_strategy = \"replace\"\n[sources.app.tables.\"public.order_items\"]\nnaming = \"source\"\n",
            runs: &[ScenarioRun {
                expected_error: "public.order-items and public.order_items: both load as table app__order_items; give one a name of its own with name",
                ..OK
            }],
            check_query: "SELECT CAST(count(*) AS VARCHAR) FROM information_schema.tables WHERE table_schema = 'raw'",
            expected_result: "0",
        },
        ScenarioTestCase {
            description: "a write that fails inside the transaction keeps the old rows and drops the staging table",
            setup: "CREATE TABLE public.people (id int8 PRIMARY KEY, name text);
                    INSERT INTO public.people VALUES (1, 'Ann'), (2, 'Bob');",
            settings: "write_strategy = \"replace\"\n[sources.app.tables.\"public.people\"]\n",
            runs: &[
                OK,
                ScenarioRun {
                    source_change: "UPDATE public.people SET name = NULL WHERE id = 2;",
                    destination_change: "ALTER TABLE raw.app__people ALTER COLUMN name SET NOT NULL",
                    expected_error: "NOT NULL constraint failed",
                    ..OK
                },
            ],
            check_query: "SELECT string_agg(id || name, ',' ORDER BY id) || ' staging:' || (SELECT count(*) FROM information_schema.tables WHERE table_name LIKE '%sqlload_staging%') FROM raw.app__people",
            expected_result: "1Ann,2Bob staging:0",
        },
        ScenarioTestCase {
            description: "append into a table that lost its cursor column is blocked, and --reload recovers",
            setup: "CREATE TABLE public.ticks (seq int8, note text);
                    INSERT INTO public.ticks VALUES (1, 'a'), (2, 'b');",
            settings: "write_strategy = \"append\"\ncursor_column = \"seq\"\nappend_cursor_inclusive = false\n[sources.app.tables.\"public.ticks\"]\n",
            runs: &[
                OK,
                ScenarioRun {
                    destination_change: "ALTER TABLE raw.app__ticks DROP COLUMN seq",
                    expected_error: "run it once with --reload",
                    ..OK
                },
                ScenarioRun {
                    reload: true,
                    ..OK
                },
            ],
            check_query: "SELECT string_agg(seq || note, ',' ORDER BY seq) FROM raw.app__ticks",
            expected_result: "1a,2b",
        },
        ScenarioTestCase {
            description: "a table that neither it nor its source gives a write_strategy is refused, though it has a cursor and a primary key, naming the lines to add",
            setup: "CREATE TABLE public.keyed (id int8 PRIMARY KEY, at timestamptz NOT NULL);",
            settings: "[sources.app.tables.\"public.keyed\"]\ncursor_column = \"at\"\n",
            runs: &[ScenarioRun {
                expected_error: "public.keyed (kind = \"postgres\"): no write_strategy is set on the table or its source, and SQLLoad doesn't choose one",
                ..OK
            }],
            check_query: "SELECT CAST(count(*) AS VARCHAR) FROM information_schema.tables WHERE table_schema = 'raw'",
            expected_result: "0",
        },
        ScenarioTestCase {
            description: "merge on {primary_key} of a table with unique indexes but no primary key names its plain-column indexes and suggests the first never NULL",
            setup: "CREATE TABLE public.coded (code text, ref int8 NOT NULL, note text);
                    CREATE UNIQUE INDEX coded_code ON public.coded (code);
                    CREATE UNIQUE INDEX coded_ref ON public.coded (ref) INCLUDE (note);
                    CREATE UNIQUE INDEX coded_lower ON public.coded (lower(note));",
            settings: "write_strategy = \"merge\"\nunique_key = \"{primary_key}\"\n",
            runs: &[ScenarioRun {
                expected_error: "public.coded (kind = \"postgres\"): unique_key = \"{primary_key}\", but the source reports no primary key for the table. The table has unique index coded_code (code) and unique index coded_ref (ref) └── fix name the key columns, such as unique_key = [\"ref\"]",
                ..OK
            }],
            check_query: "SELECT CAST(count(*) AS VARCHAR) FROM information_schema.tables WHERE table_schema = 'raw'",
            expected_result: "0",
        },
        ScenarioTestCase {
            description: "a source's merge on {primary_key} covers a keyed table include matches, and a table entry that replaces overrides it, though that table has no primary key",
            setup: "CREATE TABLE public.plain (id int8, note text);
                    CREATE TABLE public.keyed (id int8 PRIMARY KEY, note text, at timestamptz NOT NULL);
                    INSERT INTO public.plain VALUES (1, 'a');
                    INSERT INTO public.keyed VALUES (1, 'a', '2026-11-01 00:00:00+00'), (2, 'a', '2026-11-01 00:00:00+00');",
            settings: "write_strategy = \"merge\"\nunique_key = \"{primary_key}\"\n[sources.app.tables.\"public.keyed\"]\ncursor_column = \"at\"\n[sources.app.tables.\"public.plain\"]\nwrite_strategy = \"replace\"\n",
            runs: &[
                ScenarioRun {
                    expected_plan: "merge (unique_key: id ← {primary_key})",
                    ..OK
                },
                ScenarioRun {
                    source_change: "UPDATE public.plain SET note = 'b';
                                    UPDATE public.keyed SET note = 'b', at = '2026-11-02 00:00:00+00' WHERE id = 1;",
                    expected_plan: "replace",
                    ..OK
                },
            ],
            check_query: "SELECT (SELECT string_agg(id || note, ',' ORDER BY id) FROM raw.app__plain) || '|' || (SELECT string_agg(id || note, ',' ORDER BY id) FROM raw.app__keyed)",
            expected_result: "1b|1b,2a",
        },
    ];
    run_async(|| async move {
        let postgres = start_postgres().await?;
        let client = connect(&postgres).await?;
        for test_case in &test_cases {
            let result = run_scenario(&client, postgres.port, test_case).await?;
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
