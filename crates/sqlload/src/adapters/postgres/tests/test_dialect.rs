use crate::adapters::contract::models::{
    MergeDedupe, TableName, WriteMode, WriteStatementsRequest,
};
use crate::adapters::contract::types::SqlAdapter;
use crate::adapters::postgres::models::PostgresSql;
use crate::adapters::postgres::tests::helpers::{desired, orders};
use crate::adapters::postgres::tests::test_types::RenderedTestCase;
use crate::column_types::models::ColumnType;
use crate::loader::models::TableLayout;

#[test]
fn given_postgres_sql_when_rendering_writes_then_tables_are_kept_and_each_write_is_one_transaction()
{
    let adapter = PostgresSql;
    let (staging, create) = adapter.render_create_staging_table(
        &orders(),
        &[
            desired("ID", ColumnType::Int),
            desired("doc", ColumnType::Json),
            desired("code", ColumnType::Varchar(5)),
        ],
        "20261108000000_ab12",
    );
    let columns = [
        desired("id", ColumnType::Int),
        desired("doc", ColumnType::Json),
        desired("note", ColumnType::Text),
    ];
    let table = orders();
    let layout = TableLayout::default();
    let request = |mode| WriteStatementsRequest {
        table: &table,
        columns: &columns,
        mode,
        hashed: &[],
        carried: None,
        replaces: None,
        layout: &layout,
        built: None,
        spared_load: None,
    };
    let merge = WriteMode::Merge {
        unique_key: vec!["id".to_owned()],
        not_null_keys: vec!["id".to_owned()],
        dedupe: None,
    };
    let deduped = WriteMode::Merge {
        unique_key: vec!["id".to_owned()],
        not_null_keys: vec!["id".to_owned()],
        dedupe: Some(MergeDedupe {
            ordinal: "_sqlload_row".to_owned(),
            newest_by: vec!["note".to_owned()],
        }),
    };
    let nullable = WriteMode::Merge {
        unique_key: vec!["id".to_owned(), "note".to_owned()],
        not_null_keys: vec!["id".to_owned()],
        dedupe: None,
    };
    let key_only = [desired("id", ColumnType::Int)];
    let carried = ["id".to_owned(), "doc".to_owned()];
    let test_cases = [
        RenderedTestCase {
            description: "the staging table is temporary, named in pg_temp, and holds JSON and bounded text as text; an upper-case plain name folds to lower case",
            rendered: vec![create],
            expected_statements: &[
                "CREATE TEMPORARY TABLE \"pg_temp\".\"orders__sqlload_staging_20261108000000_ab12\" (\"id\" bigint, \"doc\" text, \"code\" text)",
            ],
        },
        RenderedTestCase {
            description: "replace empties and refills the table in one transaction, never dropping it",
            rendered: adapter.render_write(&request(&WriteMode::Replace), &staging),
            expected_statements: &[
                "BEGIN",
                "DELETE FROM \"app\".\"orders\"",
                "INSERT INTO \"app\".\"orders\" (\"id\", \"doc\", \"note\") SELECT \"id\", CAST(\"doc\" AS jsonb), \"note\" FROM \"pg_temp\".\"orders__sqlload_staging_20261108000000_ab12\"",
                "COMMIT",
            ],
        },
        RenderedTestCase {
            description: "merge upserts on the key with ON CONFLICT, updating every other column",
            rendered: adapter.render_write(&request(&merge), &staging),
            expected_statements: &[
                "INSERT INTO \"app\".\"orders\" (\"id\", \"doc\", \"note\") SELECT \"id\", CAST(\"doc\" AS jsonb), \"note\" FROM \"pg_temp\".\"orders__sqlload_staging_20261108000000_ab12\" ON CONFLICT (\"id\") DO UPDATE SET \"doc\" = EXCLUDED.\"doc\", \"note\" = EXCLUDED.\"note\"",
            ],
        },
        RenderedTestCase {
            description: "merge of rows whose files lacked note updates only the columns they carried, leaving note as the table holds it",
            rendered: adapter.render_write(
                &WriteStatementsRequest {
                    carried: Some(&carried),
                    replaces: None,
                    ..request(&merge)
                },
                &staging,
            ),
            expected_statements: &[
                "INSERT INTO \"app\".\"orders\" (\"id\", \"doc\", \"note\") SELECT \"id\", CAST(\"doc\" AS jsonb), \"note\" FROM \"pg_temp\".\"orders__sqlload_staging_20261108000000_ab12\" ON CONFLICT (\"id\") DO UPDATE SET \"doc\" = EXCLUDED.\"doc\"",
            ],
        },
        RenderedTestCase {
            description: "merge with dedupe upserts one staged row per key, the newest by newest_by first, NULLs last, then the later row, none older than the table's, so ON CONFLICT never meets a key twice",
            rendered: adapter.render_write(&request(&deduped), &staging),
            expected_statements: &[
                "INSERT INTO \"app\".\"orders\" (\"id\", \"doc\", \"note\") SELECT \"id\", \"doc\", \"note\" FROM (SELECT \"id\", \"doc\", \"note\" FROM (SELECT \"id\" AS \"id\", CAST(\"doc\" AS jsonb) AS \"doc\", \"note\" AS \"note\", ROW_NUMBER() OVER (PARTITION BY \"id\" ORDER BY \"note\" DESC NULLS LAST, \"_sqlload_row\" DESC) AS __sqlload_rank FROM \"pg_temp\".\"orders__sqlload_staging_20261108000000_ab12\") AS __sqlload_ranked WHERE __sqlload_rank = 1 AND NOT EXISTS (SELECT 1 FROM \"app\".\"orders\" AS __sqlload_newer WHERE __sqlload_newer.\"id\" = __sqlload_ranked.\"id\" AND ((__sqlload_newer.\"note\" IS NOT NULL AND (__sqlload_ranked.\"note\" IS NULL OR __sqlload_newer.\"note\" > __sqlload_ranked.\"note\"))))) AS __sqlload_kept ON CONFLICT (\"id\") DO UPDATE SET \"doc\" = EXCLUDED.\"doc\", \"note\" = EXCLUDED.\"note\"",
            ],
        },
        RenderedTestCase {
            description: "merge of a table holding only its key inserts what is new",
            rendered: vec![adapter.render_merge(
                &WriteStatementsRequest {
                    table: &table,
                    columns: &key_only,
                    mode: &merge,
                    hashed: &[],
                    carried: None,
                    replaces: None,
                    layout: &TableLayout::default(),
                    built: None,
                    spared_load: None,
                },
                &["id".to_owned()],
                "s",
                &["\"id\"".to_owned()],
            )],
            expected_statements: &[
                "INSERT INTO \"app\".\"orders\" (\"id\") SELECT \"id\" FROM s ON CONFLICT (\"id\") DO NOTHING",
            ],
        },
        RenderedTestCase {
            description: "the commit wraps a lone merge with the emptying of the staging table in one transaction",
            rendered: adapter.render_commit(&request(&merge), &staging, (None, false)),
            expected_statements: &[
                "BEGIN",
                "INSERT INTO \"app\".\"orders\" (\"id\", \"doc\", \"note\") SELECT \"id\", CAST(\"doc\" AS jsonb), \"note\" FROM \"pg_temp\".\"orders__sqlload_staging_20261108000000_ab12\" ON CONFLICT (\"id\") DO UPDATE SET \"doc\" = EXCLUDED.\"doc\", \"note\" = EXCLUDED.\"note\"",
                "TRUNCATE \"pg_temp\".\"orders__sqlload_staging_20261108000000_ab12\"",
                "COMMIT",
            ],
        },
        RenderedTestCase {
            description: "a table SQLLoad creates for merge gets a unique index on the key, a plain one when the key is never NULL",
            rendered: adapter
                .render_key_index(&orders(), &merge)
                .into_iter()
                .collect(),
            expected_statements: &[
                "CREATE UNIQUE INDEX IF NOT EXISTS \"orders_sqlload_key\" ON \"app\".\"orders\" (\"id\")",
            ],
        },
        RenderedTestCase {
            description: "a key column that may be NULL gets a unique index NULLS NOT DISTINCT, so ON CONFLICT matches a NULL key with the row holding it",
            rendered: adapter
                .render_key_index(&orders(), &nullable)
                .into_iter()
                .collect(),
            expected_statements: &[
                "CREATE UNIQUE INDEX IF NOT EXISTS \"orders_sqlload_key\" ON \"app\".\"orders\" (\"id\", \"note\") NULLS NOT DISTINCT",
            ],
        },
        RenderedTestCase {
            description: "the schema is created in the session's database, which is never named, and only when it is missing, so an existing schema needs no CREATE on the database",
            rendered: vec![adapter.render_create_schema(&TableName {
                database: Some("mart".to_owned()),
                schema: "O'Neil".to_owned(),
                ..orders()
            })],
            expected_statements: &[
                "DO $sqlload$ BEGIN IF NOT EXISTS (SELECT FROM pg_catalog.pg_namespace WHERE nspname = 'O''Neil') THEN CREATE SCHEMA \"O'Neil\"; END IF; END $sqlload$",
            ],
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            test_case.rendered, test_case.expected_statements,
            "{}",
            test_case.description
        );
    }
}
