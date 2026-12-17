//! DuckDB's SQL: the contract's shared rendering, with DuckDB's types.

use crate::adapters::contract::main::_rebuilt_in_place::rebuilt_in_place;
use crate::adapters::contract::models::{
    ChangeApply, TableName, WriteMode, WriteStatementsRequest,
};
use crate::adapters::contract::types::SqlAdapter;
use crate::adapters::duckdb::_helpers::type_names::{logical_type, portable_type};
use crate::adapters::duckdb::constants::DESCRIBE_TABLE_SQL;
use crate::adapters::duckdb::models::DuckDbSql;
use crate::column_types::constants::VARIANT_TYPE;
use crate::column_types::main::is_variant::is_variant;
use crate::column_types::models::{ColumnType, LiveColumnType, Warehouse, WarehouseType};
use crate::loader::models::TableLayout;
use crate::memory_budget::constants::DUCKDB_VECTOR_ROWS;
use crate::schema_plan::models::{ColumnChange, LiveColumn};

impl SqlAdapter for DuckDbSql {
    fn merges_files(&self) -> bool {
        true
    }

    /// DuckDB resolves `"BATCH2F_TOTALS"` and `batch2f_totals` to the same table, and refuses to create the second.
    fn identifiers_ignore_case(&self) -> bool {
        true
    }

    fn warehouse(&self) -> Warehouse {
        Warehouse::DuckDb
    }

    fn max_identifier_length(&self) -> Option<usize> {
        Some(65536)
    }

    /// The mark statements of `deletes` and `deletes_from` run in the container tests.
    fn marks_deleted_rows(&self) -> bool {
        true
    }

    fn keeps_nanoseconds(&self) -> bool {
        false
    }

    fn render_loader_logical_type(&self, column_type: &ColumnType) -> WarehouseType {
        logical_type(column_type)
    }

    fn live_type(&self, live: &LiveColumnType) -> ColumnType {
        portable_type(live).unwrap_or_else(|| ColumnType::Native(live.data_type.clone()))
    }

    fn widens_in_place(&self, _live: &ColumnType, _target: &ColumnType) -> bool {
        true
    }

    fn deletes_superseded_rows(&self) -> bool {
        true
    }

    fn parses_variant_pins(&self) -> bool {
        true
    }

    /// A `VARIANT` column takes its staged text as JSON, so objects, arrays, numbers and booleans keep their types rather than load as strings.
    fn render_source_expression_cast(&self, name: &str, column_type: &ColumnType) -> String {
        let column = self.render_identifier(name);
        match column_type {
            variant if is_variant(variant) => {
                format!("CAST(CAST({column} AS JSON) AS {VARIANT_TYPE})")
            }
            ColumnType::Json | ColumnType::Uuid => format!(
                "CAST({column} AS {})",
                self.render_loader_logical_type(column_type).sql
            ),
            _ => column,
        }
    }

    /// A rebuild (a `json` column turning `VARIANT`, or back) is one more `ALTER COLUMN ... TYPE`: DuckDB rewrites the column itself and keeps the rest of the table.
    fn render_change_columns(
        &self,
        table: &TableName,
        changes: &[ColumnChange],
        live: &[LiveColumn],
        _layout: &TableLayout,
    ) -> Vec<String> {
        rebuilt_in_place(self, table, changes, live)
    }

    /// Only the current database's columns: MotherDuck attaches the account's other databases too, whose tables of the same schema and name would count as the target's.
    fn render_schema_columns(&self, _table: &TableName) -> String {
        "(SELECT table_schema, table_name, column_name FROM information_schema.columns WHERE table_catalog = current_database())".to_owned()
    }

    /// Only the current database's staging tables: MotherDuck attaches the account's other databases too.
    fn render_staging_filter(&self, suffix: &str) -> String {
        format!(
            "table_catalog = current_database() AND table_name ILIKE {}",
            self.render_loader_value_literal(&format!("%{suffix}%"))
        )
    }

    /// [`DESCRIBE_TABLE_SQL`] with the schema and table as literals: in the session's current database, which is the one tables load into.
    fn render_describe_table(&self, table: &TableName, _database: Option<&str>) -> Option<String> {
        let mut parts = DESCRIBE_TABLE_SQL.split('?');
        let (head, middle, tail) = (parts.next()?, parts.next()?, parts.next()?);
        Some(format!(
            "{head}{}{middle}{}{tail}",
            self.render_loader_value_literal(&table.schema),
            self.render_loader_value_literal(&table.table)
        ))
    }

    /// DuckDB updates a matched row in place by reading back, outside its `memory_limit`, the strings of every row of its vector: an upper bound, as it counts every matched row, even those `newest_by` or a change's position leave alone; the table's rows in the vectors (by `rowid`) holding a row the staged keys match, with the table's rows and the bytes of its strings as its storage records them. None for a changelog, which only appends, or a merge of key columns alone, or of files that carried no other column, which updates nothing.
    fn render_read_back_rows(
        &self,
        request: &WriteStatementsRequest<'_>,
        staging: &TableName,
    ) -> Option<String> {
        let unique_key = match request.mode {
            WriteMode::Merge { unique_key, .. } => unique_key,
            WriteMode::Changes(change) if change.apply != ChangeApply::Changelog => {
                &change.unique_key
            }
            _ => return None,
        };
        if request.updated_columns(unique_key).is_empty() {
            return None;
        }
        let matched = request.mode.matched_keys();
        let join: Vec<String> = unique_key
            .iter()
            .map(|key| {
                let nullable = !matched.contains(&(key.as_str(), false));
                let name = self.render_identifier(key);
                self.render_key_equality(
                    (&format!("__target.{name}"), &format!("__source.{name}")),
                    nullable,
                )
            })
            .collect();
        let (target, source) = (
            self.render_qualified_name(request.table),
            self.render_qualified_name(staging),
        );
        let name = target.replace('\'', "''");
        Some(format!(
            "SELECT (SELECT count(*) FROM {target} WHERE rowid // {DUCKDB_VECTOR_ROWS} IN (SELECT DISTINCT __target.rowid // {DUCKDB_VECTOR_ROWS} FROM {target} AS __target JOIN {source} AS __source ON {})) || ',' || (SELECT count(*) FROM {target}) || ',' || (SELECT coalesce(sum(TRY_CAST(stats.total_string_length AS UBIGINT)), 0) FROM pragma_storage_info('{name}'))",
            join.join(" AND ")
        ))
    }
}
