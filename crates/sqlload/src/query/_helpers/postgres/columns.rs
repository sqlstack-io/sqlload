//! The Arrow field each Postgres result column reads into, and how its binary values decode.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::{DataType, Field, IntervalUnit, TimeUnit};
use tokio_postgres::types::{Kind, Type};

use crate::query::constants::{
    AS_TEXT_KEY, EXTENSION_NAME_KEY, NUMERIC_NEGATIVE_SCALE, NUMERIC_TYPMOD_HEADER, SOURCE_TYPE_KEY,
};

/// How one column's binary values decode.
#[derive(Debug, Clone)]
pub(crate) enum Decoder {
    Bool,
    Int16,
    Int32,
    Int64,
    UInt32,
    Float32,
    Float64,
    /// UTF-8 text as the server sends it.
    Text,
    /// `jsonb`: a version byte, then the JSON text.
    Jsonb,
    /// The internal one-byte `"char"`.
    Char,
    Binary,
    Uuid,
    Date,
    Time,
    Timestamp,
    TimestampTz,
    Interval,
    Decimal128 {
        scale: i8,
    },
    Decimal256 {
        scale: i8,
    },
    /// A `numeric` without a precision that fits Arrow, as exact text.
    NumericText,
    List(Box<Decoder>, Arc<Field>),
    Struct(Vec<(Arc<Field>, Decoder)>),
}

/// A column's field and decoder, or that its type has no binary decoder here, so the query reads it as text.
pub(crate) enum ColumnPlan {
    Decode(Field, Decoder),
    AsText,
}

/// How `name`, of type `ty` with type modifier `typmod`, reads; `zone` tags zoned timestamps.
pub(crate) fn plan_column(name: &str, ty: &Type, typmod: i32, zone: &str) -> ColumnPlan {
    match decoder(ty, typmod, zone) {
        Some((data_type, decoder, metadata)) => ColumnPlan::Decode(
            Field::new(name, data_type, true).with_metadata(metadata),
            decoder,
        ),
        None => ColumnPlan::AsText,
    }
}

/// The field of a column the query cast to text because its type `source` has no binary decoder here.
pub(crate) fn text_field(name: &str, source: &str) -> Field {
    Field::new(name, DataType::Utf8, true).with_metadata(as_text(source))
}

fn as_text(source: &str) -> HashMap<String, String> {
    HashMap::from([
        (SOURCE_TYPE_KEY.to_owned(), source.to_owned()),
        (AS_TEXT_KEY.to_owned(), "true".to_owned()),
    ])
}

fn source(name: &str) -> HashMap<String, String> {
    HashMap::from([(SOURCE_TYPE_KEY.to_owned(), name.to_owned())])
}

fn extension(name: &str, source_type: &str) -> HashMap<String, String> {
    HashMap::from([
        (EXTENSION_NAME_KEY.to_owned(), name.to_owned()),
        (SOURCE_TYPE_KEY.to_owned(), source_type.to_owned()),
    ])
}

type Planned = (DataType, Decoder, HashMap<String, String>);

fn decoder(ty: &Type, typmod: i32, zone: &str) -> Option<Planned> {
    let none = HashMap::new;
    Some(match *ty {
        Type::BOOL => (DataType::Boolean, Decoder::Bool, none()),
        Type::INT2 => (DataType::Int16, Decoder::Int16, none()),
        Type::INT4 => (DataType::Int32, Decoder::Int32, none()),
        Type::INT8 => (DataType::Int64, Decoder::Int64, none()),
        Type::OID => (DataType::UInt32, Decoder::UInt32, source("oid")),
        Type::FLOAT4 => (DataType::Float32, Decoder::Float32, none()),
        Type::FLOAT8 => (DataType::Float64, Decoder::Float64, none()),
        Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME | Type::UNKNOWN => {
            (DataType::Utf8, Decoder::Text, none())
        }
        Type::CHAR => (DataType::Utf8, Decoder::Char, source("\"char\"")),
        Type::XML => (DataType::Utf8, Decoder::Text, as_text("xml")),
        Type::JSON => (
            DataType::Utf8,
            Decoder::Text,
            extension("arrow.json", "json"),
        ),
        Type::JSONB => (
            DataType::Utf8,
            Decoder::Jsonb,
            extension("arrow.json", "jsonb"),
        ),
        Type::BYTEA => (DataType::Binary, Decoder::Binary, none()),
        Type::UUID => (
            DataType::FixedSizeBinary(16),
            Decoder::Uuid,
            extension("arrow.uuid", "uuid"),
        ),
        Type::DATE => (DataType::Date32, Decoder::Date, none()),
        Type::TIME => (
            DataType::Time64(TimeUnit::Microsecond),
            Decoder::Time,
            none(),
        ),
        Type::TIMESTAMP => (
            DataType::Timestamp(TimeUnit::Microsecond, None),
            Decoder::Timestamp,
            none(),
        ),
        Type::TIMESTAMPTZ => (
            DataType::Timestamp(TimeUnit::Microsecond, Some(zone.into())),
            Decoder::TimestampTz,
            none(),
        ),
        Type::INTERVAL => (
            DataType::Interval(IntervalUnit::MonthDayNano),
            Decoder::Interval,
            none(),
        ),
        Type::NUMERIC => numeric(typmod),
        _ => match ty.kind() {
            Kind::Enum(_) => (DataType::Utf8, Decoder::Text, source(ty.name())),
            Kind::Domain(base) => {
                let (data_type, decoder, mut metadata) = decoder(base, typmod, zone)?;
                metadata.insert(SOURCE_TYPE_KEY.to_owned(), ty.name().to_owned());
                (data_type, decoder, metadata)
            }
            Kind::Array(element) => {
                let (data_type, decoder, metadata) = decoder(element, typmod, zone)?;
                let item = Arc::new(Field::new("item", data_type, true).with_metadata(metadata));
                (
                    DataType::List(item.clone()),
                    Decoder::List(Box::new(decoder), item),
                    none(),
                )
            }
            Kind::Composite(members) => {
                let mut fields = Vec::with_capacity(members.len());
                for member in members {
                    let (data_type, decoder, metadata) = decoder(member.type_(), -1, zone)?;
                    let field = Field::new(member.name(), data_type, true).with_metadata(metadata);
                    fields.push((Arc::new(field), decoder));
                }
                let struct_fields: arrow_schema::Fields =
                    fields.iter().map(|(field, _)| field.clone()).collect();
                (
                    DataType::Struct(struct_fields),
                    Decoder::Struct(fields),
                    source(ty.name()),
                )
            }
            _ => return None,
        },
    })
}

/// `numeric(p, s)` as a decimal of that precision when Arrow holds it, else (no precision, or more than 76 digits) exact text.
fn numeric(typmod: i32) -> Planned {
    if typmod < NUMERIC_TYPMOD_HEADER {
        return (DataType::Utf8, Decoder::NumericText, as_text("numeric"));
    }
    let precision = ((typmod - NUMERIC_TYPMOD_HEADER) >> 16) & 0xffff;
    let scale = ((typmod - NUMERIC_TYPMOD_HEADER) & 0x7ff) as i16;
    let scale = if scale >= NUMERIC_NEGATIVE_SCALE {
        scale - 2 * NUMERIC_NEGATIVE_SCALE
    } else {
        scale
    };
    let named = format!("numeric({precision},{scale})");
    match (u8::try_from(precision), i8::try_from(scale)) {
        (Ok(precision), Ok(scale)) if i16::from(scale) > i16::from(precision) => {
            (DataType::Utf8, Decoder::NumericText, as_text(&named))
        }
        (Ok(precision @ 1..=38), Ok(scale)) => (
            DataType::Decimal128(precision, scale),
            Decoder::Decimal128 { scale },
            source(&named),
        ),
        (Ok(precision @ 39..=76), Ok(scale)) => (
            DataType::Decimal256(precision, scale),
            Decoder::Decimal256 { scale },
            source(&named),
        ),
        _ => (DataType::Utf8, Decoder::NumericText, as_text(&named)),
    }
}
