//! ClickHouse SQL, where it differs from the contract's shared rendering.

use crate::adapters::clickhouse::_helpers::dialect::layout::{layout_clauses, layout_problems};
use crate::adapters::clickhouse::_helpers::dialect::type_names::{logical_type, portable_type};
use crate::adapters::clickhouse::_helpers::dialect::write::{
    clear_statements, range_condition, swap_statements, write_statements,
};
use crate::adapters::clickhouse::_helpers::session::steps::publish_step;
use crate::adapters::clickhouse::constants::{EMPTY_SORTING_KEY, IN_A_KEY};
use crate::adapters::clickhouse::models::{ClickHouseSql, PublishStep};
use crate::adapters::contract::models::{
    ChangeApply, CursorValue, TableName, WriteStatementsRequest,
};
use crate::adapters::contract::types::SqlAdapter;
use crate::column_types::models::{ColumnType, LiveColumnType, Warehouse, WarehouseType};
use crate::loader::models::{TableLayout, TableSpec};
use crate::schema_plan::models::{DesiredColumn, LiveColumn};

impl ClickHouseSql {
    /// `name type, ...` for `columns`, each typed by `sql_type`.
    fn column_definitions(
        &self,
        columns: &[DesiredColumn],
        sql_type: &dyn Fn(&ColumnType) -> String,
    ) -> String {
        columns
            .iter()
            .map(|column| {
                format!(
                    "{} {}",
                    self.render_identifier(&column.name),
                    sql_type(&column.column_type)
                )
            })
            .collect::<Vec<String>>()
            .join(", ")
    }
}

impl SqlAdapter for ClickHouseSql {
    fn warehouse(&self) -> Warehouse {
        Warehouse::ClickHouse
    }

    /// `length` counts bytes here.
    fn render_text_length(&self, expression: &str) -> String {
        format!("lengthUTF8({expression})")
    }

    fn max_identifier_length(&self) -> Option<usize> {
        Some(255)
    }

    /// A merge publishes its partitions, and an append touching more than one partition publishes them, through a copy of the table swapped in.
    fn publishes_by_copy(&self) -> bool {
        true
    }

    /// Published by partitions, as a merge is: ClickHouse deletes rows in place only by mutations, which no swap protects.
    fn render_clear_rows(
        &self,
        table: &TableName,
        condition: &str,
        scratch: &TableName,
    ) -> Vec<String> {
        clear_statements(self, table, condition, scratch)
    }

    /// A mutation, which every supported server runs and `mutations_sync = 2` finishes before the next statement: a staging table is read only by its commit's insert, so it needs no lightweight `DELETE`, which servers before 25.5 cannot pin.
    fn render_delete_staged(&self, staging: &TableName, condition: &str) -> String {
        format!(
            "ALTER TABLE {} DELETE WHERE {condition}",
            self.render_qualified_name(staging)
        )
    }

    /// Not yet: changes would need merging into partitions batch by batch.
    fn captures_changes(&self, _apply: ChangeApply) -> bool {
        false
    }

    fn keeps_nanoseconds(&self) -> bool {
        false
    }

    fn publishes_runs_once(&self) -> bool {
        true
    }

    fn render_loader_logical_type(&self, column_type: &ColumnType) -> WarehouseType {
        logical_type(column_type)
    }

    /// ClickHouse refuses Variant and Dynamic in ORDER BY unless `allow_suspicious_types_in_order_by` is on: https://clickhouse.com/docs/reference/settings/session-settings/allow-suspicious#allow_suspicious_types_in_order_by
    fn orders_native(&self, family: &str, _parameterised: bool) -> bool {
        !matches!(family, "VARIANT" | "DYNAMIC")
    }

    fn live_type(&self, live: &LiveColumnType) -> ColumnType {
        portable_type(live).unwrap_or_else(|| ColumnType::Native(live.data_type.clone()))
    }

    /// `MODIFY COLUMN` converts the column's values in place.
    fn widens_in_place(&self, _live: &ColumnType, _target: &ColumnType) -> bool {
        true
    }

    /// ClickHouse names are case-sensitive.
    fn is_stored_as(&self, live: &str, stored: &str) -> bool {
        live == stored
    }

    /// Backticks, with `\` and `` ` `` escaped by a backslash.
    fn render_exact_identifier(&self, name: &str) -> String {
        format!("`{}`", name.replace('\\', "\\\\").replace('`', "\\`"))
    }

    fn render_identifier(&self, name: &str) -> String {
        self.render_exact_identifier(name)
    }

    /// A SQLLoad schema is a ClickHouse database, which has no level above it.
    fn render_qualified_name(&self, table: &TableName) -> String {
        format!(
            "{}.{}",
            self.render_identifier(&table.schema),
            self.render_identifier(&table.table)
        )
    }

    /// ClickHouse reads a backslash in a string literal as an escape.
    fn render_loader_value_literal(&self, text: &str) -> String {
        format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'"))
    }

    fn render_create_schema(&self, table: &TableName) -> String {
        format!(
            "CREATE DATABASE IF NOT EXISTS {}",
            self.render_identifier(&table.schema)
        )
    }

    /// An unsorted `MergeTree` table (the run log, for one).
    fn render_create_table(&self, table: &TableName, columns: &[DesiredColumn]) -> String {
        format!(
            "CREATE TABLE IF NOT EXISTS {} ({}) ENGINE = MergeTree ORDER BY {EMPTY_SORTING_KEY}",
            self.render_qualified_name(table),
            self.column_definitions(columns, &|column_type| {
                self.render_loader_logical_type(column_type).sql
            })
        )
    }

    fn sorts_by_unique_key(&self) -> bool {
        true
    }

    fn layout_problems(&self, layout: &TableLayout) -> Vec<String> {
        layout_problems(layout)
    }

    fn render_create_loaded_table(&self, spec: &TableSpec, columns: &[DesiredColumn]) -> String {
        format!(
            "CREATE TABLE IF NOT EXISTS {} ({}) {}",
            self.render_qualified_name(&spec.destination),
            self.column_definitions(columns, &|column_type| {
                self.render_loader_logical_type(column_type).sql
            }),
            layout_clauses(&spec.layout, &spec.unique_key)
        )
    }

    fn render_table_comment(&self, table: &TableName, description: &str) -> Option<String> {
        (!description.is_empty()).then(|| {
            format!(
                "ALTER TABLE {} MODIFY COMMENT {}",
                self.render_qualified_name(table),
                self.render_loader_value_literal(description)
            )
        })
    }

    /// An unsorted `MergeTree` table named for the load, which a crashed load's successor finds by its name; `CREATE OR REPLACE` needs an `Atomic` database.
    fn render_create_staging_table(
        &self,
        table: &TableName,
        columns: &[DesiredColumn],
        staging_id: &str,
    ) -> (TableName, String) {
        let staging = self.staging_relation_name(table, staging_id);
        let create = format!(
            "CREATE TABLE {} ({}) ENGINE = MergeTree ORDER BY {EMPTY_SORTING_KEY}",
            self.render_qualified_name(&staging),
            self.column_definitions(columns, &|column_type| {
                self.render_staging_type(column_type)
            })
        );
        (staging, create)
    }

    /// `AS` the table, so the build table has its engine, keys and settings and `EXCHANGE TABLES` keeps them; a `--reload` then gives the `differing` live columns their planned types, adds new columns and drops columns no longer planned.
    fn render_create_build_table(
        &self,
        build: &TableName,
        table: &TableName,
        (columns, differing, _): (&[DesiredColumn], Option<&[LiveColumn]>, Option<&str>),
    ) -> Vec<String> {
        let name = self.render_qualified_name(build);
        let mut statements = vec![format!(
            "CREATE TABLE {name} AS {}",
            self.render_qualified_name(table)
        )];
        let Some(live) = differing else {
            return statements;
        };
        let sql_type = |column_type: &ColumnType| self.render_loader_logical_type(column_type).sql;
        for column in columns {
            match live.iter().find(|known| known.name == column.name) {
                None => statements.push(format!(
                    "ALTER TABLE {name} ADD COLUMN {} {}",
                    self.render_identifier(&column.name),
                    sql_type(&column.column_type)
                )),
                Some(known) if sql_type(&known.column_type) != sql_type(&column.column_type) => {
                    statements.push(self.render_alter_column_type(
                        &name,
                        &self.render_exact_identifier(&known.name),
                        &sql_type(&column.column_type),
                    ));
                }
                Some(_) => {}
            }
        }
        for known in live {
            if !columns.iter().any(|column| column.name == known.name) {
                statements.push(format!(
                    "ALTER TABLE {name} DROP COLUMN {}",
                    self.render_exact_identifier(&known.name)
                ));
            }
        }
        statements
    }

    fn render_alter_column_type(&self, target: &str, column: &str, sql_type: &str) -> String {
        format!("ALTER TABLE {target} MODIFY COLUMN {column} {sql_type}")
    }

    fn render_empty_staging(&self, staging: &TableName) -> String {
        format!("TRUNCATE TABLE {}", self.render_qualified_name(staging))
    }

    fn render_swap(
        &self,
        target: &TableName,
        build: &TableName,
        _indexes: &[String],
        _layout: &TableLayout,
    ) -> Vec<String> {
        swap_statements(self, target, build)
    }

    fn render_write(
        &self,
        request: &WriteStatementsRequest<'_>,
        staging: &TableName,
    ) -> Vec<String> {
        write_statements(self, request, staging)
    }

    /// [`SqlAdapter::render_newest_kept`] by a `LEFT JOIN` of the table, as ClickHouse can't run the correlated subquery over a window; `join_use_nulls` gives an unmatched key NULL columns, which are never newer.
    fn render_newest_kept(
        &self,
        (table, _): (&TableName, Option<&TableName>),
        (ranked, names): (&str, &[String]),
        (keys, newer): (&[(String, bool)], &str),
        older: bool,
    ) -> String {
        let join: Vec<String> = keys
            .iter()
            .map(|(name, nullable)| {
                let pair = (
                    format!("__sqlload_ranked.{name}"),
                    format!("__sqlload_newer.{name}"),
                );
                self.render_key_equality((&pair.0, &pair.1), *nullable)
            })
            .collect();
        let picked: Vec<String> = names
            .iter()
            .map(|name| format!("__sqlload_ranked.{name} AS {name}"))
            .collect();
        let newer = format!("COALESCE({newer}, false)");
        let keep = match older {
            true => newer,
            false => format!("NOT {newer}"),
        };
        format!(
            "(SELECT {} FROM (SELECT * FROM {ranked} WHERE __sqlload_rank = 1) AS __sqlload_ranked LEFT JOIN {} AS __sqlload_newer ON {} WHERE {keep} SETTINGS join_use_nulls = 1) AS __sqlload_kept",
            picked.join(", "),
            self.render_qualified_name(table),
            join.join(" AND ")
        )
    }

    /// A key column that may be NULL compared with `isNotDistinctFrom`, which ClickHouse takes only in `JOIN ON`, where this is used; a merge's displaced keys are an `IN` that encodes NULLs itself (see `displaced_keys`).
    fn render_key_equality(&self, (left, right): (&str, &str), nullable: bool) -> String {
        match nullable {
            true => format!("isNotDistinctFrom({left}, {right})"),
            false => format!("{left} = {right}"),
        }
    }

    /// ClickHouse's typed bounds, as its partition publish displaces the rows.
    fn render_replaced_rows(&self, request: &WriteStatementsRequest<'_>) -> Option<String> {
        Some(range_condition(self, request))
    }

    /// A leading [`PublishStep::FillBuild`], whose copy would otherwise hold up every other table's schema changes.
    fn unguarded_statements(&self, statements: &[String]) -> usize {
        usize::from(statements.first().is_some_and(|statement| {
            matches!(
                publish_step(statement),
                Ok(Some(PublishStep::FillBuild { .. }))
            )
        }))
    }

    /// Every statement commits on its own: ClickHouse has no transactions.
    fn commits_alone(&self, _statement: &str) -> bool {
        true
    }

    /// The stored value itself, which the session's UTC time zone never changes: a wall-clock time arrives as its UTC reading.
    fn render_cursor_text(&self, column: &str, value: CursorValue) -> String {
        match value {
            CursorValue::EpochMicros { .. } => {
                format!("toString(toUnixTimestamp64Micro(toDateTime64(MAX({column}), 6)))")
            }
            CursorValue::Date | CursorValue::Plain => format!("toString(MAX({column}))"),
        }
    }

    /// From `system.columns`, with whether each column is in one of the table's keys; the database is the table's schema.
    fn render_describe_table(&self, table: &TableName, _database: Option<&str>) -> Option<String> {
        Some(format!(
            "SELECT name, type, toString(is_in_sorting_key OR is_in_primary_key OR is_in_partition_key OR is_in_sampling_key) FROM system.columns WHERE database = {} AND table = {} ORDER BY position",
            self.render_loader_value_literal(&table.schema),
            self.render_loader_value_literal(&table.table)
        ))
    }

    /// Each described row's name, type and key flag (`1` in a key), as the describe query selects them.
    fn describe_text_rows(&self, rows: &[Vec<Option<String>>]) -> Result<Vec<LiveColumn>, String> {
        rows.iter()
            .map(|row| {
                let text = |index: usize| row.get(index).cloned().flatten().unwrap_or_default();
                Ok(LiveColumn {
                    column_type: self.live_type(&LiveColumnType {
                        data_type: text(1),
                        ..LiveColumnType::default()
                    }),
                    fraction_digits: None,
                    key: text(2) == IN_A_KEY,
                    name: text(0),
                })
            })
            .collect()
    }
}
