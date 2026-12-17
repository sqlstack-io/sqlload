//! DuckDB's SQL: the contract's shared rendering, with DuckDB's types.

use crate::adapters::contract::main::_rebuilt_in_place::rebuilt_in_place;
use crate::adapters::contract::models::{
    ChangeApply, TableName, WriteMode, WriteStatementsRequest,
};
use crate::adapters::contract::types::SqlAdapter;
use crate::adapters::duckdb::_helpers::type_names::{logical_type, portable_type};
use crate::adapters::duckdb::constants::{COMMENT_SEPARATOR, DESCRIBE_TABLE_SQL};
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

    /// DuckDB updates a matched row in place by reading back, outside its `memory_limit`, the strings of every row of its vector: an upper bound, as it counts every matched row, even those `newest_by` or a change's position leave alone; the table's rows in the vectors (by `rowid`) holding a row the staged keys match, with the table's rows and the bytes of its strings as its storage records them, and the foreign keys naming the table (by its name, in any schema). None for a changelog, which only appends, or a merge of key columns alone, which updates nothing.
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
        if (request.columns.iter()).all(|column| unique_key.contains(&column.name)) {
            return None;
        }
        let (target, source) = (
            self.render_qualified_name(request.table),
            self.render_qualified_name(staging),
        );
        Some(format!(
            "SELECT (SELECT count(*) FROM {target} WHERE rowid // {DUCKDB_VECTOR_ROWS} IN (SELECT DISTINCT __target.rowid // {DUCKDB_VECTOR_ROWS} FROM {target} AS __target JOIN {source} AS __source ON {})) || ',' || {} || ',' || (SELECT count(*) FROM duckdb_constraints() WHERE constraint_type = 'FOREIGN KEY' AND database_name = current_database() AND lower(referenced_table) = lower('{}'))",
            key_match(self, request, unique_key, "__source"),
            table_strings(&target),
            request.table.table.replace('\'', "''")
        ))
    }

    /// The rows `build` holds before any is copied into it, as the row id past its last (the merged rows: it takes only inserts and in-place updates until then), the table's rows and its strings' bytes as its storage records them, then each vector (by `rowid`) holding a row whose key `build` lacks, reading only the keys.
    fn render_kept_vectors(
        &self,
        request: &WriteStatementsRequest<'_>,
        build: &TableName,
    ) -> Option<String> {
        let (target, built) = built_keys(self, request, (build, u64::MAX))?;
        Some(format!(
            "SELECT (SELECT coalesce(max(rowid) + 1, 0) FROM {}) || ',' || {} || coalesce((SELECT ',' || string_agg(vector || ':' || held || ':' || kept, ',' ORDER BY vector) FROM (SELECT __target.rowid // {DUCKDB_VECTOR_ROWS} AS vector, count(*) AS held, count(*) FILTER (WHERE __build.__sqlload_built IS NULL) AS kept FROM {target} AS __target LEFT JOIN {built} GROUP BY 1) WHERE kept > 0), '')",
            self.render_qualified_name(build),
            table_strings(&target)
        ))
    }

    fn render_kept_rowids(
        &self,
        request: &WriteStatementsRequest<'_>,
        build: (&TableName, u64),
        (from, to): (u64, u64),
    ) -> Option<String> {
        let (target, built) = built_keys(self, request, build)?;
        Some(format!(
            "SELECT string_agg(CAST(__target.rowid AS VARCHAR), ',' ORDER BY __target.rowid) FROM {target} AS __target LEFT JOIN {built} WHERE __target.rowid >= {from} AND __target.rowid < {to} AND __build.__sqlload_built IS NULL"
        ))
    }

    /// The rows of the range (only those of `rowids` when listed) whose key `build`'s rows before row id `build.1` lack: given every row of it, a row copied already that moved into the range since isn't copied twice.
    fn render_copied_rows(
        &self,
        request: &WriteStatementsRequest<'_>,
        build: (&TableName, u64),
        ((from, to), rowids): ((u64, u64), Option<&str>),
    ) -> Option<String> {
        let (target, built) = built_keys(self, request, build)?;
        let names: Vec<String> = (request.columns.iter())
            .map(|column| self.render_identifier(&column.name))
            .collect();
        let selected: Vec<String> = (names.iter())
            .map(|name| format!("__target.{name}"))
            .collect();
        let listed = rowids.map_or(String::new(), |rowids| {
            format!(" AND __target.rowid IN ({rowids})")
        });
        Some(format!(
            "INSERT INTO {} ({}) SELECT {} FROM {target} AS __target LEFT JOIN {built} WHERE __target.rowid >= {from} AND __target.rowid < {to} AND __build.__sqlload_built IS NULL{listed}",
            self.render_qualified_name(build.0),
            names.join(", "),
            selected.join(", ")
        ))
    }

    fn render_copy_check(
        &self,
        request: &WriteStatementsRequest<'_>,
        build: (&TableName, u64),
    ) -> Option<String> {
        let (target, built) = built_keys(self, request, build)?;
        Some(format!(
            "SELECT (SELECT count(*) FROM {target} AS __target LEFT JOIN {built} WHERE __build.__sqlload_built IS NULL) || ',' || (SELECT count(*) FROM {} WHERE rowid >= {})",
            self.render_qualified_name(build.0),
            build.1
        ))
    }

    fn render_repeated_keys(&self, request: &WriteStatementsRequest<'_>) -> Option<String> {
        let WriteMode::Merge { unique_key, .. } = request.mode else {
            return None;
        };
        let keys: Vec<String> = (unique_key.iter())
            .map(|key| self.render_identifier(key))
            .collect();
        Some(format!(
            "SELECT CAST(count(*) AS VARCHAR) FROM (SELECT 1 FROM {} GROUP BY {} HAVING count(*) > 1)",
            self.render_qualified_name(request.table),
            keys.join(", ")
        ))
    }
}

/// `count(*) || ',' || bytes` of `target`'s rows and the bytes of the strings its storage records.
fn table_strings(target: &str) -> String {
    format!(
        "(SELECT count(*) FROM {target}) || ',' || (SELECT coalesce(sum(TRY_CAST(stats.total_string_length AS UBIGINT)), 0) FROM pragma_storage_info('{}'))",
        target.replace('\'', "''")
    )
}

/// `unique_key`'s columns of `__target` and of `source` compared as `request.mode` matches them, joined by `AND`.
fn key_match(
    adapter: &DuckDbSql,
    request: &WriteStatementsRequest<'_>,
    unique_key: &[String],
    source: &str,
) -> String {
    let matched = request.mode.matched_keys();
    let join: Vec<String> = unique_key
        .iter()
        .map(|key| {
            let nullable = !matched.contains(&(key.as_str(), false));
            let name = adapter.render_identifier(key);
            adapter.render_key_equality(
                (&format!("__target.{name}"), &format!("{source}.{name}")),
                nullable,
            )
        })
        .collect();
    join.join(" AND ")
}

/// Under a merge, the table and the keys of `build`'s merged rows (those before row id `merged`, which the rows copied into it follow) it is left-joined with, marked `__sqlload_built`, as `__build`, matched as the merge matches them: a row copied already doesn't hide another of the table's rows of its key.
fn built_keys(
    adapter: &DuckDbSql,
    request: &WriteStatementsRequest<'_>,
    (build, merged): (&TableName, u64),
) -> Option<(String, String)> {
    let WriteMode::Merge { unique_key, .. } = request.mode else {
        return None;
    };
    let keys: Vec<String> = (unique_key.iter())
        .map(|key| adapter.render_identifier(key))
        .collect();
    Some((
        adapter.render_qualified_name(request.table),
        format!(
            "(SELECT {}, TRUE AS __sqlload_built FROM {} WHERE rowid < {merged}) AS __build ON {}",
            keys.join(", "),
            adapter.render_qualified_name(build),
            key_match(adapter, request, unique_key, "__build")
        ),
    ))
}

/// The `COMMENT ON` statement for a row of [`COMMENTS_QUERY`](crate::adapters::duckdb::constants::COMMENTS_QUERY), on `qualified` (the table's full name) or one of its columns.
pub(in crate::adapters::duckdb) fn comment_statement(row: &str, qualified: &str) -> String {
    let (column, comment) = row.split_once(COMMENT_SEPARATOR).unwrap_or(("", row));
    let literal = format!("'{}'", comment.replace('\'', "''"));
    match column.is_empty() {
        true => format!("COMMENT ON TABLE {qualified} IS {literal}"),
        false => format!(
            "COMMENT ON COLUMN {qualified}.{} IS {literal}",
            DuckDbSql.render_identifier(column)
        ),
    }
}
