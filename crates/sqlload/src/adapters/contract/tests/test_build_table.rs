use crate::adapters::contract::tests::helpers::{accounts, columns};
use crate::adapters::contract::tests::test_types::{
    BuildTableTestCase, KeptColumnsTestCase, PromoteTestCase,
};
use crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter;
use crate::column_types::models::{ColumnType, Warehouse};
use crate::loader::models::TableLayout;
use crate::schema_plan::models::{ColumnOrigin, DesiredColumn, LiveColumn};

const SF_BUILD: &str = "\"RAW\".\"APP__ACCOUNTS__SQLLOAD_STAGING_LOAD1\"";
const DUCK_BUILD: &str = "\"raw\".\"app__accounts__sqlload_staging_load1\"";

#[test]
fn given_a_replace_when_building_the_table_then_it_has_the_tables_own_types_and_grants() {
    let live = |name: &str, column_type: ColumnType| LiveColumn {
        name: name.to_owned(),
        column_type,
        fraction_digits: None,
        held_by: None,
    };
    let same = vec![
        live("ID", ColumnType::Int),
        live("PROFILE", ColumnType::Json),
        live("UPDATED_AT", ColumnType::TimestampTz),
        live("_SQLLOAD_LOAD_ID", ColumnType::Text),
        live("_SQLLOAD_LOADED_AT", ColumnType::TimestampTz),
    ];
    let mut changed = same.clone();
    changed[0].column_type = ColumnType::Text;
    changed.remove(2);
    changed.push(live("GONE", ColumnType::Text));
    let like =
        format!("CREATE OR REPLACE TABLE {SF_BUILD} LIKE \"RAW\".\"APP__ACCOUNTS\" COPY GRANTS");
    let test_cases = [
        BuildTableTestCase {
            description: "Snowflake starts like the table, keeping its grants",
            warehouse: Warehouse::Snowflake,
            live: None,
            definition: None,
            expected_statements: vec![like.clone()],
        },
        BuildTableTestCase {
            description: "a reload with the same columns changes nothing",
            warehouse: Warehouse::Snowflake,
            live: Some(same),
            definition: None,
            expected_statements: vec![like.clone()],
        },
        BuildTableTestCase {
            description: "a reload drops and re-adds what differs while the table is empty",
            warehouse: Warehouse::Snowflake,
            live: Some(changed),
            definition: None,
            expected_statements: vec![
                like,
                format!("ALTER TABLE {SF_BUILD} DROP COLUMN \"ID\""),
                format!("ALTER TABLE {SF_BUILD} DROP COLUMN \"GONE\""),
                format!("ALTER TABLE {SF_BUILD} ADD COLUMN \"ID\" NUMBER(38,0)"),
                format!("ALTER TABLE {SF_BUILD} ADD COLUMN \"UPDATED_AT\" TIMESTAMP_TZ(9)"),
            ],
        },
        BuildTableTestCase {
            description: "DuckDB starts from the table's definition, keeping what the destination added",
            warehouse: Warehouse::DuckDb,
            live: None,
            definition: Some("(id BIGINT PRIMARY KEY, note VARCHAR NOT NULL)"),
            expected_statements: vec![format!(
                "CREATE OR REPLACE TABLE {DUCK_BUILD}(id BIGINT PRIMARY KEY, note VARCHAR NOT NULL)"
            )],
        },
        BuildTableTestCase {
            description: "a DuckDB reload creates the current columns' final types",
            warehouse: Warehouse::DuckDb,
            live: Some(Vec::new()),
            definition: None,
            expected_statements: vec![format!(
                "CREATE OR REPLACE TABLE {DUCK_BUILD} (\"id\" BIGINT, \"profile\" JSON, \"updated_at\" TIMESTAMP WITH TIME ZONE, \"_sqlload_load_id\" VARCHAR, \"_sqlload_loaded_at\" TIMESTAMP WITH TIME ZONE)"
            )],
        },
    ];
    for test_case in test_cases {
        let adapter = sql_adapter(test_case.warehouse);
        let build = adapter.staging_relation_name(&accounts(), "load-1");
        let statements = adapter.render_create_build_table(
            &build,
            &accounts(),
            (&columns(), test_case.live.as_deref(), test_case.definition),
        );
        assert_eq!(
            statements, test_case.expected_statements,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_finished_build_table_when_promoting_then_no_row_is_copied() {
    let test_cases = [
        PromoteTestCase {
            description: "Snowflake swaps",
            warehouse: Warehouse::Snowflake,
            expected_statements: vec![
                format!("ALTER TABLE \"RAW\".\"APP__ACCOUNTS\" SWAP WITH {SF_BUILD}"),
                format!("DROP TABLE IF EXISTS {SF_BUILD}"),
            ],
        },
        PromoteTestCase {
            description: "DuckDB drops, renames and re-creates the indexes in one transaction",
            warehouse: Warehouse::DuckDb,
            expected_statements: vec![
                "BEGIN".to_owned(),
                "DROP TABLE IF EXISTS \"raw\".\"app__accounts\"".to_owned(),
                format!("ALTER TABLE {DUCK_BUILD} RENAME TO \"app__accounts\""),
                "CREATE INDEX ix ON raw.app__accounts(id)".to_owned(),
                "COMMIT".to_owned(),
            ],
        },
    ];
    for test_case in test_cases {
        let warehouse = test_case.warehouse;
        let build = sql_adapter(warehouse).staging_relation_name(&accounts(), "load-1");
        assert_eq!(
            sql_adapter(warehouse).render_swap(
                &accounts(),
                &build,
                &["CREATE INDEX ix ON raw.app__accounts(id)".to_owned()],
                &TableLayout::default(),
            ),
            test_case.expected_statements,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_build_table_when_a_column_arrives_mid_load_then_it_takes_the_final_type() {
    let test_cases = [
        PromoteTestCase {
            description: "DuckDB adds JSON as JSON, not the staging table's text",
            warehouse: Warehouse::DuckDb,
            expected_statements: vec![format!(
                "ALTER TABLE {DUCK_BUILD} ADD COLUMN \"profile\" JSON"
            )],
        },
        PromoteTestCase {
            description: "Snowflake adds JSON as VARIANT",
            warehouse: Warehouse::Snowflake,
            expected_statements: vec![format!(
                "ALTER TABLE {SF_BUILD} ADD COLUMN \"PROFILE\" VARIANT"
            )],
        },
    ];
    for test_case in test_cases {
        let warehouse = test_case.warehouse;
        let build = sql_adapter(warehouse).staging_relation_name(&accounts(), "load-1");
        let new = columns();
        let old: Vec<DesiredColumn> = new
            .iter()
            .filter(|column| column.name != "profile")
            .cloned()
            .collect();
        assert_eq!(
            sql_adapter(warehouse).render_staging_changes(&build, (&old, &new), Some(&[])),
            test_case.expected_statements,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_build_table_holding_a_column_the_source_lacks_when_changing_it_then_the_column_stays() {
    let column = |name: &str, column_type: ColumnType| DesiredColumn {
        name: name.to_owned(),
        column_type,
        origin: ColumnOrigin::Source,
    };
    let note = LiveColumn {
        name: "NOTE".to_owned(),
        column_type: ColumnType::Text,
        fraction_digits: None,
        held_by: None,
    };
    let old = vec![column("score", ColumnType::Int)];
    let test_cases = [
        KeptColumnsTestCase {
            description: "a rewrite for a wider type keeps it",
            new: vec![column("score", ColumnType::Float)],
            expected_statements: vec![format!(
                "CREATE OR REPLACE TABLE {SF_BUILD} COPY GRANTS AS SELECT CAST(\"SCORE\" AS FLOAT) AS \"SCORE\", \"NOTE\" FROM {SF_BUILD}"
            )],
        },
        KeptColumnsTestCase {
            description: "the source starting to carry it adds nothing",
            new: vec![
                column("score", ColumnType::Int),
                column("note", ColumnType::Text),
            ],
            expected_statements: Vec::new(),
        },
    ];
    for test_case in test_cases {
        let warehouse = Warehouse::Snowflake;
        let build = sql_adapter(warehouse).staging_relation_name(&accounts(), "load-1");
        assert_eq!(
            sql_adapter(warehouse).render_staging_changes(
                &build,
                (&old, &test_case.new),
                Some(std::slice::from_ref(&note))
            ),
            test_case.expected_statements,
            "{}",
            test_case.description
        );
    }
}
