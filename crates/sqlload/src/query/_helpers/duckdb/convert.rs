//! DuckDB's Arrow export into the module's columns, chosen from each column's DuckDB type: HUGEINT and UHUGEINT as exact 39-digit decimals, UUID and JSON as Arrow's extension types, and the types Arrow has none for read as text. DuckDB's own lossless export is an instance-wide setting, which would change the Arrow a load reading the same file sees, so the query does these itself.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::builder::{Decimal256Builder, FixedSizeBinaryBuilder};
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_buffer::i256;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use duckdb::core::{LogicalTypeHandle, LogicalTypeId};

use crate::query::constants::{AS_TEXT_KEY, EXTENSION_NAME_KEY, JSON_ALIAS, SOURCE_TYPE_KEY};
use crate::query::errors::QueryError;

/// How one exported column becomes the module's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Conversion {
    Keep,
    /// Text DuckDB exports plainly, marked `arrow.json`.
    Json,
    /// Text DuckDB exports plainly, read into `arrow.uuid` bytes.
    Uuid,
    /// Read as text, then into `Decimal256(39, 0)`; the DuckDB type it came from.
    Wide(&'static str),
    /// Read as text, naming the DuckDB type it came from.
    AsText(String),
}

impl Conversion {
    /// Whether the query casts the column to VARCHAR before it is exported.
    pub(crate) fn casts(&self) -> bool {
        matches!(self, Self::Wide(_) | Self::AsText(_))
    }
}

/// Each result column's conversion, from the prepared `statement`'s DuckDB types.
pub(crate) fn conversions(statement: &duckdb::Statement<'_>) -> Vec<Conversion> {
    (0..statement.column_count())
        .map(|index| conversion(&statement.column_logical_type(index)))
        .collect()
}

fn conversion(logical: &LogicalTypeHandle) -> Conversion {
    match logical.id() {
        LogicalTypeId::Hugeint => Conversion::Wide("HUGEINT"),
        LogicalTypeId::UHugeint => Conversion::Wide("UHUGEINT"),
        LogicalTypeId::Uuid => Conversion::Uuid,
        LogicalTypeId::Varchar if logical.get_alias().as_deref() == Some(JSON_ALIAS) => {
            Conversion::Json
        }
        _ if exact(logical) => Conversion::Keep,
        _ => Conversion::AsText(type_name(logical)),
    }
}

/// Whether DuckDB exports `logical` as an Arrow type that holds its values exactly; a nested type only when every child is. A bare parameter's column has no type until bound (`Invalid` or `Any`), and a bound value is one of the exact types. UUID and JSON are exact only at the top, where the query converts them; nested, they read as text. A user type keeps its name as its alias and is exact as its own type is.
fn exact(logical: &LogicalTypeHandle) -> bool {
    use LogicalTypeId as Id;
    if logical.get_alias().as_deref() == Some(JSON_ALIAS) {
        return false;
    }
    match logical.id() {
        Id::Boolean
        | Id::Tinyint
        | Id::Smallint
        | Id::Integer
        | Id::Bigint
        | Id::UTinyint
        | Id::USmallint
        | Id::UInteger
        | Id::UBigint
        | Id::Float
        | Id::Double
        | Id::Timestamp
        | Id::TimestampS
        | Id::TimestampMs
        | Id::TimestampNs
        | Id::TimestampTZ
        | Id::Date
        | Id::Time
        | Id::Interval
        | Id::Varchar
        | Id::Blob
        | Id::Decimal
        | Id::Enum
        | Id::SqlNull
        | Id::Invalid
        | Id::Any => true,
        Id::List | Id::Array | Id::Struct | Id::Map => {
            (0..logical.num_children()).all(|index| exact(&logical.child(index)))
        }
        _ => false,
    }
}

/// `logical` as DuckDB spells it.
fn type_name(logical: &LogicalTypeHandle) -> String {
    use LogicalTypeId as Id;
    if let Some(alias) = logical.get_alias() {
        return alias;
    }
    let children = |separator: &str| {
        (0..logical.num_children())
            .map(|index| {
                format!(
                    "{}{separator}{}",
                    logical.child_name(index),
                    type_name(&logical.child(index))
                )
            })
            .collect::<Vec<_>>()
            .join(", ")
    };
    match logical.id() {
        Id::TimeTZ => "TIME WITH TIME ZONE".to_owned(),
        Id::TimestampTZ => "TIMESTAMP WITH TIME ZONE".to_owned(),
        Id::Decimal => format!(
            "DECIMAL({}, {})",
            logical.decimal_width(),
            logical.decimal_scale()
        ),
        Id::List | Id::Array => format!("{}[]", type_name(&logical.child(0))),
        Id::Map => format!(
            "MAP({}, {})",
            type_name(&logical.child(0)),
            type_name(&logical.child(1))
        ),
        Id::Struct => format!("STRUCT({})", children(" ")),
        Id::Union => format!("UNION({})", children(" ")),
        other => format!("{other:?}").to_ascii_uppercase(),
    }
}

/// The schema batches have once converted, from the `exported` schema DuckDB streams; an error when the stream has a different number of columns than were planned, never a shorter schema.
pub(crate) fn converted_schema(
    exported: &Schema,
    conversions: &[Conversion],
) -> Result<SchemaRef, QueryError> {
    if exported.fields().len() != conversions.len() {
        return Err(QueryError::Decode(format!(
            "DuckDB streams {} columns, but the query planned {}",
            exported.fields().len(),
            conversions.len()
        )));
    }
    let fields: Vec<Field> = exported
        .fields()
        .iter()
        .zip(conversions)
        .map(|(field, conversion)| converted_field(field, conversion))
        .collect();
    Ok(Arc::new(Schema::new(fields)))
}

fn converted_field(field: &Field, conversion: &Conversion) -> Field {
    let (data_type, metadata) = match conversion {
        Conversion::Keep => return field.clone(),
        Conversion::Json => (DataType::Utf8, vec![(EXTENSION_NAME_KEY, "arrow.json")]),
        Conversion::Uuid => (
            DataType::FixedSizeBinary(16),
            vec![(EXTENSION_NAME_KEY, "arrow.uuid")],
        ),
        Conversion::Wide(source) => (
            DataType::Decimal256(39, 0),
            vec![(SOURCE_TYPE_KEY, *source)],
        ),
        Conversion::AsText(source) => (
            DataType::Utf8,
            vec![(SOURCE_TYPE_KEY, source.as_str()), (AS_TEXT_KEY, "true")],
        ),
    };
    let metadata: HashMap<String, String> = metadata
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value.to_owned()))
        .collect();
    Field::new(field.name(), data_type, field.is_nullable()).with_metadata(metadata)
}

/// `batch` in `schema`, each column converted.
pub(crate) fn convert(
    batch: &RecordBatch,
    schema: &SchemaRef,
    conversions: &[Conversion],
) -> Result<RecordBatch, QueryError> {
    let columns = batch
        .columns()
        .iter()
        .zip(conversions)
        .map(|(column, conversion)| convert_column(column, conversion))
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new(schema.clone(), columns)
        .map_err(|error| QueryError::Decode(error.to_string()))
}

fn convert_column(column: &ArrayRef, conversion: &Conversion) -> Result<ArrayRef, QueryError> {
    if *conversion == Conversion::Keep {
        return Ok(column.clone());
    }
    let text = arrow_cast::cast(column, &DataType::Utf8)
        .map_err(|error| QueryError::Decode(error.to_string()))?;
    let text = text.as_string::<i32>();
    match conversion {
        Conversion::Uuid => {
            let mut builder = FixedSizeBinaryBuilder::with_capacity(text.len(), 16);
            for value in text {
                match value {
                    Some(value) => {
                        let uuid = uuid::Uuid::parse_str(value).map_err(|error| {
                            QueryError::Decode(format!("UUID {value}: {error}"))
                        })?;
                        builder
                            .append_value(uuid.as_bytes())
                            .map_err(|error| QueryError::Decode(error.to_string()))?;
                    }
                    None => builder.append_null(),
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        Conversion::Wide(source) => {
            let mut builder = Decimal256Builder::with_capacity(text.len())
                .with_data_type(DataType::Decimal256(39, 0));
            for value in text {
                builder.append_option(
                    value
                        .map(|value| {
                            i256::from_string(value)
                                .ok_or_else(|| QueryError::Decode(format!("{source} {value}")))
                        })
                        .transpose()?,
                );
            }
            Ok(Arc::new(builder.finish()))
        }
        Conversion::Keep | Conversion::Json | Conversion::AsText(_) => Ok(Arc::new(text.clone())),
    }
}

/// `sql` with the columns its conversions cast read as VARCHAR, each keeping its name (from `names`) and place.
pub(crate) fn text_cast(sql: &str, names: &[String], conversions: &[Conversion]) -> String {
    let aliases: Vec<String> = (1..=names.len()).map(|n| format!("c{n}")).collect();
    let selected: Vec<String> = names
        .iter()
        .zip(conversions)
        .enumerate()
        .map(|(index, (name, conversion))| {
            let value = format!("q.c{}", index + 1);
            let value = if conversion.casts() {
                format!("CAST({value} AS VARCHAR)")
            } else {
                value
            };
            format!("{value} AS \"{}\"", name.replace('"', "\"\""))
        })
        .collect();
    format!(
        "SELECT {} FROM (\n{}\n) AS q({})",
        selected.join(", "),
        sql,
        aliases.join(", ")
    )
}
