use crate::query::errors::QueryError;
use crate::query::models::TableKind;

/// The connection string a MotherDuck database opens with, and the path messages show.
pub(crate) struct ConnectionStringTestCase {
    pub(crate) description: &'static str,
    pub(crate) database: &'static str,
    /// The connection's own token.
    pub(crate) token: Option<&'static str>,
    /// What a `motherduck_token` variable holds.
    pub(crate) variable: Option<&'static str>,
    pub(crate) expected_connection: Result<(&'static str, &'static str), QueryError>,
}

/// An `md:` path opened where DuckDB cannot fetch its `motherduck` extension.
pub(crate) struct NativeOpenTestCase {
    pub(crate) description: &'static str,
    pub(crate) path: &'static str,
    pub(crate) shown: &'static str,
    pub(crate) expected_start: &'static str,
    /// Words the message names: DuckDB's own extension.
    pub(crate) expected_mentions: &'static [&'static str],
    /// Words the message must never hold: the token, and any Python bridge.
    pub(crate) expected_absent: &'static [&'static str],
}

/// The highest `$n` placeholder one SQL text uses, under each warehouse's quoting.
pub(crate) struct PlaceholderTestCase {
    pub(crate) description: &'static str,
    pub(crate) sql: &'static str,
    pub(crate) expected_counts: [(crate::query::_helpers::statement::params::Lexing, usize); 3],
}

/// The one statement a SQL text holds, or `None` when it holds more.
pub(crate) struct OneStatementTestCase {
    pub(crate) description: &'static str,
    pub(crate) sql: &'static str,
    pub(crate) lexing: crate::query::_helpers::statement::params::Lexing,
    pub(crate) expected_statement: Option<&'static str>,
}

/// One SQL text with its `$n` placeholders renamed under a warehouse's quoting.
pub(crate) struct RenameTestCase {
    pub(crate) description: &'static str,
    pub(crate) sql: &'static str,
    pub(crate) lexing: crate::query::_helpers::statement::params::Lexing,
    /// What each placeholder's number follows, such as `@p`.
    pub(crate) prefix: &'static str,
    pub(crate) expected_sql: &'static str,
}

/// One parameter as BigQuery receives it.
pub(crate) struct BigQueryParamTestCase {
    pub(crate) description: &'static str,
    pub(crate) param: crate::query::models::Param,
    pub(crate) expected_type: &'static str,
    /// Its value's text; `None` for NULL.
    pub(crate) expected_value: Option<&'static str>,
}

/// A dry-run schema field and the Arrow field planned for it.
pub(crate) struct BigQueryFieldTestCase {
    pub(crate) description: &'static str,
    pub(crate) described: serde_json::Value,
    pub(crate) expected_type: arrow_schema::DataType,
    /// The field's own metadata, sorted by key.
    pub(crate) expected_metadata: Vec<(&'static str, &'static str)>,
}

/// One canonical interval text and what it reads as.
pub(crate) struct IntervalTextTestCase {
    pub(crate) description: &'static str,
    pub(crate) text: &'static str,
    pub(crate) expected_interval: Result<arrow_array::types::IntervalMonthDayNano, String>,
}

pub(crate) struct KindTestCase {
    pub(crate) description: &'static str,
    pub(crate) type_name: &'static str,
    pub(crate) expected_kind: TableKind,
}

pub(crate) struct QuotedTestCase {
    pub(crate) description: &'static str,
    pub(crate) name: &'static str,
    pub(crate) expected_quoted: &'static str,
}

pub(crate) struct LocationTestCase {
    pub(crate) description: &'static str,
    pub(crate) dataset: Option<&'static str>,
    pub(crate) connection: Option<&'static str>,
    pub(crate) expected_kept: bool,
}

/// A Databricks SQL type and the Arrow type and metadata planned for its column.
pub(crate) struct DatabricksFieldTestCase {
    pub(crate) description: &'static str,
    pub(crate) type_text: &'static str,
    pub(crate) expected_type: arrow_schema::DataType,
    /// The field's own metadata, sorted by key.
    pub(crate) expected_metadata: Vec<(&'static str, &'static str)>,
}

/// Parameters bound on Databricks: the SQL with its markers, and each parameter's type and value, or the refusal.
pub(crate) struct DatabricksParamTestCase {
    pub(crate) description: &'static str,
    pub(crate) sql: &'static str,
    pub(crate) params: Vec<crate::query::models::Param>,
    pub(crate) expected_bound: Result<(&'static str, serde_json::Value), QueryError>,
}
