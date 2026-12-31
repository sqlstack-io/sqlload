//! Postgres binary values into Arrow arrays.

use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Decimal256Builder,
    FixedSizeBinaryBuilder, Float32Builder, Float64Builder, Int16Builder, Int32Builder,
    Int64Builder, IntervalMonthDayNanoBuilder, StringBuilder, Time64MicrosecondBuilder,
    TimestampMicrosecondBuilder, UInt32Builder,
};
use arrow_array::types::IntervalMonthDayNano;
use arrow_array::{ArrayRef, ListArray, StructArray};
use arrow_buffer::{NullBufferBuilder, OffsetBuffer, i256};
use arrow_schema::{DataType, Field, Fields};

use crate::query::_helpers::postgres::columns::Decoder;

/// Microseconds from 1970-01-01 to Postgres's epoch, 2000-01-01.
const EPOCH_MICROS: i64 = 946_684_800_000_000;
/// Days from 1970-01-01 to 2000-01-01.
const EPOCH_DAYS: i32 = 10_957;

/// Builds one column's array from its binary values.
pub(crate) enum Column {
    Bool(BooleanBuilder),
    Int16(Int16Builder),
    Int32(Int32Builder),
    Int64(Int64Builder),
    UInt32(UInt32Builder),
    Float32(Float32Builder),
    Float64(Float64Builder),
    Text(StringBuilder, Decoder),
    Binary(BinaryBuilder),
    Uuid(FixedSizeBinaryBuilder),
    Date(Date32Builder),
    Time(Time64MicrosecondBuilder),
    Timestamp(TimestampMicrosecondBuilder),
    Interval(IntervalMonthDayNanoBuilder),
    Decimal128(Decimal128Builder, i8),
    Decimal256(Decimal256Builder, i8),
    List {
        item: Arc<Field>,
        offsets: Vec<i32>,
        nulls: NullBufferBuilder,
        values: Box<Column>,
    },
    Struct {
        fields: Fields,
        nulls: NullBufferBuilder,
        members: Vec<Column>,
    },
}

impl Column {
    /// An empty column of `field`'s type, decoding with `decoder`.
    pub(crate) fn new(field: &Field, decoder: &Decoder) -> Self {
        match (decoder, field.data_type()) {
            (Decoder::Bool, _) => Self::Bool(BooleanBuilder::new()),
            (Decoder::Int16, _) => Self::Int16(Int16Builder::new()),
            (Decoder::Int32, _) => Self::Int32(Int32Builder::new()),
            (Decoder::Int64, _) => Self::Int64(Int64Builder::new()),
            (Decoder::UInt32, _) => Self::UInt32(UInt32Builder::new()),
            (Decoder::Float32, _) => Self::Float32(Float32Builder::new()),
            (Decoder::Float64, _) => Self::Float64(Float64Builder::new()),
            (Decoder::Text | Decoder::Jsonb | Decoder::Char | Decoder::NumericText, _) => {
                Self::Text(StringBuilder::new(), decoder.clone())
            }
            (Decoder::Binary, _) => Self::Binary(BinaryBuilder::new()),
            (Decoder::Uuid, _) => Self::Uuid(FixedSizeBinaryBuilder::new(16)),
            (Decoder::Date, _) => Self::Date(Date32Builder::new()),
            (Decoder::Time, _) => Self::Time(Time64MicrosecondBuilder::new()),
            (Decoder::Timestamp, _) => Self::Timestamp(TimestampMicrosecondBuilder::new()),
            (Decoder::TimestampTz, DataType::Timestamp(_, zone)) => Self::Timestamp(
                TimestampMicrosecondBuilder::new().with_timezone_opt(zone.clone()),
            ),
            (Decoder::TimestampTz, _) => Self::Timestamp(TimestampMicrosecondBuilder::new()),
            (Decoder::Interval, _) => Self::Interval(IntervalMonthDayNanoBuilder::new()),
            (Decoder::Decimal128 { scale }, data_type) => Self::Decimal128(
                Decimal128Builder::new().with_data_type(data_type.clone()),
                *scale,
            ),
            (Decoder::Decimal256 { scale }, data_type) => Self::Decimal256(
                Decimal256Builder::new().with_data_type(data_type.clone()),
                *scale,
            ),
            (Decoder::List(values, item), _) => Self::List {
                item: item.clone(),
                offsets: vec![0],
                nulls: NullBufferBuilder::new(0),
                values: Box::new(Self::new(item, values)),
            },
            (Decoder::Struct(members), _) => Self::Struct {
                fields: members.iter().map(|(field, _)| field.clone()).collect(),
                nulls: NullBufferBuilder::new(0),
                members: members
                    .iter()
                    .map(|(field, decoder)| Self::new(field, decoder))
                    .collect(),
            },
        }
    }

    /// Appends one value, `None` for SQL NULL.
    pub(crate) fn append(&mut self, raw: Option<&[u8]>) -> Result<(), String> {
        let Some(raw) = raw else {
            self.append_null();
            return Ok(());
        };
        match self {
            Self::Bool(builder) => builder.append_value(fixed::<1>(raw)?[0] != 0),
            Self::Int16(builder) => builder.append_value(i16::from_be_bytes(fixed(raw)?)),
            Self::Int32(builder) => builder.append_value(i32::from_be_bytes(fixed(raw)?)),
            Self::Int64(builder) => builder.append_value(i64::from_be_bytes(fixed(raw)?)),
            Self::UInt32(builder) => builder.append_value(u32::from_be_bytes(fixed(raw)?)),
            Self::Float32(builder) => builder.append_value(f32::from_be_bytes(fixed(raw)?)),
            Self::Float64(builder) => builder.append_value(f64::from_be_bytes(fixed(raw)?)),
            Self::Text(builder, decoder) => builder.append_value(text(raw, decoder)?),
            Self::Binary(builder) => builder.append_value(raw),
            Self::Uuid(builder) => builder
                .append_value(fixed::<16>(raw)?)
                .map_err(|error| error.to_string())?,
            Self::Date(builder) => builder.append_value(date(raw)?),
            Self::Time(builder) => builder.append_value(i64::from_be_bytes(fixed(raw)?)),
            Self::Timestamp(builder) => builder.append_value(timestamp(raw)?),
            Self::Interval(builder) => builder.append_value(interval(raw)?),
            Self::Decimal128(builder, scale) => {
                let unscaled = unscaled(raw, *scale)?;
                builder.append_value(i128::try_from(unscaled).map_err(|_| overflow())?);
            }
            Self::Decimal256(builder, scale) => builder.append_value(unscaled(raw, *scale)?),
            Self::List {
                offsets,
                nulls,
                values,
                ..
            } => {
                let count = array_elements(raw, |element| values.append(element))?;
                let last = *offsets.last().unwrap_or(&0);
                offsets.push(last + i32::try_from(count).map_err(|_| overflow())?);
                nulls.append_non_null();
            }
            Self::Struct { nulls, members, .. } => {
                composite_fields(raw, members)?;
                nulls.append_non_null();
            }
        }
        Ok(())
    }

    fn append_null(&mut self) {
        match self {
            Self::Bool(builder) => builder.append_null(),
            Self::Int16(builder) => builder.append_null(),
            Self::Int32(builder) => builder.append_null(),
            Self::Int64(builder) => builder.append_null(),
            Self::UInt32(builder) => builder.append_null(),
            Self::Float32(builder) => builder.append_null(),
            Self::Float64(builder) => builder.append_null(),
            Self::Text(builder, _) => builder.append_null(),
            Self::Binary(builder) => builder.append_null(),
            Self::Uuid(builder) => builder.append_null(),
            Self::Date(builder) => builder.append_null(),
            Self::Time(builder) => builder.append_null(),
            Self::Timestamp(builder) => builder.append_null(),
            Self::Interval(builder) => builder.append_null(),
            Self::Decimal128(builder, _) => builder.append_null(),
            Self::Decimal256(builder, _) => builder.append_null(),
            Self::List { offsets, nulls, .. } => {
                offsets.push(*offsets.last().unwrap_or(&0));
                nulls.append_null();
            }
            Self::Struct { nulls, members, .. } => {
                members.iter_mut().for_each(Self::append_null);
                nulls.append_null();
            }
        }
    }

    /// The array of every value appended since the last `finish`.
    pub(crate) fn finish(&mut self) -> ArrayRef {
        match self {
            Self::Bool(builder) => Arc::new(builder.finish()),
            Self::Int16(builder) => Arc::new(builder.finish()),
            Self::Int32(builder) => Arc::new(builder.finish()),
            Self::Int64(builder) => Arc::new(builder.finish()),
            Self::UInt32(builder) => Arc::new(builder.finish()),
            Self::Float32(builder) => Arc::new(builder.finish()),
            Self::Float64(builder) => Arc::new(builder.finish()),
            Self::Text(builder, _) => Arc::new(builder.finish()),
            Self::Binary(builder) => Arc::new(builder.finish()),
            Self::Uuid(builder) => Arc::new(builder.finish()),
            Self::Date(builder) => Arc::new(builder.finish()),
            Self::Time(builder) => Arc::new(builder.finish()),
            Self::Timestamp(builder) => Arc::new(builder.finish()),
            Self::Interval(builder) => Arc::new(builder.finish()),
            Self::Decimal128(builder, _) => Arc::new(builder.finish()),
            Self::Decimal256(builder, _) => Arc::new(builder.finish()),
            Self::List {
                item,
                offsets,
                nulls,
                values,
            } => {
                let taken = std::mem::replace(offsets, vec![0]);
                Arc::new(ListArray::new(
                    item.clone(),
                    OffsetBuffer::new(taken.into()),
                    values.finish(),
                    nulls.finish(),
                ))
            }
            Self::Struct {
                fields,
                nulls,
                members,
            } => Arc::new(StructArray::new(
                fields.clone(),
                members.iter_mut().map(Self::finish).collect(),
                nulls.finish(),
            )),
        }
    }
}

fn overflow() -> String {
    "a value does not fit its column's type".to_owned()
}

fn fixed<const N: usize>(raw: &[u8]) -> Result<[u8; N], String> {
    raw.try_into()
        .map_err(|_| format!("a {}-byte value where {N} bytes were expected", raw.len()))
}

fn text<'a>(raw: &'a [u8], decoder: &Decoder) -> Result<std::borrow::Cow<'a, str>, String> {
    let utf8 = |bytes: &'a [u8]| {
        std::str::from_utf8(bytes)
            .map(std::borrow::Cow::Borrowed)
            .map_err(|error| error.to_string())
    };
    match decoder {
        Decoder::Jsonb => match raw.split_first() {
            Some((1, json)) => utf8(json),
            _ => Err("a jsonb value in an unknown format".to_owned()),
        },
        Decoder::Char => Ok(std::borrow::Cow::Owned(
            raw.iter().map(|byte| char::from(*byte)).collect(),
        )),
        Decoder::NumericText => Ok(std::borrow::Cow::Owned(numeric_text(raw)?)),
        _ => utf8(raw),
    }
}

fn date(raw: &[u8]) -> Result<i32, String> {
    let days = i32::from_be_bytes(fixed(raw)?);
    if days == i32::MAX || days == i32::MIN {
        return Err("a date of infinity, which Arrow has no value for".to_owned());
    }
    days.checked_add(EPOCH_DAYS).ok_or_else(overflow)
}

fn timestamp(raw: &[u8]) -> Result<i64, String> {
    let micros = i64::from_be_bytes(fixed(raw)?);
    if micros == i64::MAX || micros == i64::MIN {
        return Err("a timestamp of infinity, which Arrow has no value for".to_owned());
    }
    micros.checked_add(EPOCH_MICROS).ok_or_else(overflow)
}

fn interval(raw: &[u8]) -> Result<IntervalMonthDayNano, String> {
    let raw: [u8; 16] = fixed(raw)?;
    let micros = i64::from_be_bytes(raw[0..8].try_into().unwrap_or_default());
    let days = i32::from_be_bytes(raw[8..12].try_into().unwrap_or_default());
    let months = i32::from_be_bytes(raw[12..16].try_into().unwrap_or_default());
    Ok(IntervalMonthDayNano::new(
        months,
        days,
        micros.checked_mul(1000).ok_or_else(overflow)?,
    ))
}

/// A `numeric`'s parts: sign, weight (of the first base-10000 digit), display scale and digits.
struct Numeric {
    negative: bool,
    weight: i16,
    scale: u16,
    digits: Vec<i16>,
}

fn numeric(raw: &[u8]) -> Result<Numeric, String> {
    let short = |at: usize| -> Result<[u8; 2], String> {
        raw.get(at..at + 2)
            .and_then(|bytes| bytes.try_into().ok())
            .ok_or_else(|| "a truncated numeric value".to_owned())
    };
    let count = i16::from_be_bytes(short(0)?);
    let weight = i16::from_be_bytes(short(2)?);
    let sign = u16::from_be_bytes(short(4)?);
    let scale = u16::from_be_bytes(short(6)?);
    let negative = match sign {
        0x0000 => false,
        0x4000 => true,
        0xC000 => return Err("NaN, which a decimal column has no value for".to_owned()),
        _ => return Err("an infinite numeric, which a decimal column has no value for".to_owned()),
    };
    let digits = (0..usize::try_from(count).unwrap_or(0))
        .map(|index| short(8 + 2 * index).map(i16::from_be_bytes))
        .collect::<Result<_, _>>()?;
    Ok(Numeric {
        negative,
        weight,
        scale,
        digits,
    })
}

/// The value times 10^`scale`, as an integer; an error when that drops digits.
fn unscaled(raw: &[u8], scale: i8) -> Result<i256, String> {
    let parts = numeric(raw)?;
    let ten = i256::from_i128(10);
    let mut value = i256::ZERO;
    for digit in &parts.digits {
        value = value
            .checked_mul(i256::from_i128(10_000))
            .and_then(|value| value.checked_add(i256::from_i128(i128::from(*digit))))
            .ok_or_else(overflow)?;
    }
    let count = i32::try_from(parts.digits.len()).map_err(|_| overflow())?;
    let shift = 4 * (i32::from(parts.weight) - count + 1) + i32::from(scale);
    for _ in 0..shift.max(0) {
        value = value.checked_mul(ten).ok_or_else(overflow)?;
    }
    for _ in 0..(-shift).max(0) {
        let (quotient, remainder) = (value / ten, value % ten);
        if remainder != i256::ZERO {
            return Err("a value with more decimal places than its column".to_owned());
        }
        value = quotient;
    }
    Ok(if parts.negative { value.wrapping_neg() } else { value })
}

/// A `numeric` as Postgres prints it, to its display scale.
fn numeric_text(raw: &[u8]) -> Result<String, String> {
    let short = |at: usize| raw.get(at..at + 2).map(|bytes| u16::from_be_bytes([bytes[0], bytes[1]]));
    match short(4) {
        Some(0xC000) => return Ok("NaN".to_owned()),
        Some(0xD000) => return Ok("Infinity".to_owned()),
        Some(0xF000) => return Ok("-Infinity".to_owned()),
        _ => {}
    }
    let parts = numeric(raw)?;
    let mut whole = String::new();
    for index in 0..=i32::from(parts.weight).max(-1) {
        let digit = usize::try_from(index).ok().and_then(|index| parts.digits.get(index));
        let digit = digit.copied().unwrap_or(0);
        if whole.is_empty() {
            whole = digit.to_string();
        } else {
            whole.push_str(&format!("{digit:04}"));
        }
    }
    if whole.is_empty() {
        whole.push('0');
    }
    let mut fraction = String::new();
    let mut place = i32::from(parts.weight) + 1;
    while fraction.len() < usize::from(parts.scale) {
        let digit = usize::try_from(place)
            .ok()
            .and_then(|place| parts.digits.get(place))
            .copied()
            .unwrap_or(0);
        if place >= 0 {
            fraction.push_str(&format!("{digit:04}"));
        } else {
            fraction.push_str("0000");
        }
        place += 1;
    }
    fraction.truncate(usize::from(parts.scale));
    let sign = if parts.negative { "-" } else { "" };
    Ok(if fraction.is_empty() {
        format!("{sign}{whole}")
    } else {
        format!("{sign}{whole}.{fraction}")
    })
}

/// Each element of a one-dimensional array value, through `each`; the element count.
fn array_elements(
    raw: &[u8],
    mut each: impl FnMut(Option<&[u8]>) -> Result<(), String>,
) -> Result<usize, String> {
    let mut reader = Reader(raw);
    let dimensions = reader.i32()?;
    let _has_nulls = reader.i32()?;
    let _element = reader.i32()?;
    match dimensions {
        0 => return Ok(0),
        1 => {}
        _ => {
            return Err(format!(
                "a {dimensions}-dimensional array; cast the column to text to read it"
            ));
        }
    }
    let count = usize::try_from(reader.i32()?).map_err(|_| overflow())?;
    let _lower_bound = reader.i32()?;
    for _ in 0..count {
        each(reader.value()?)?;
    }
    Ok(count)
}

/// Each field of a composite value into its member column.
fn composite_fields(raw: &[u8], members: &mut [Column]) -> Result<(), String> {
    let mut reader = Reader(raw);
    let count = usize::try_from(reader.i32()?).map_err(|_| overflow())?;
    if count != members.len() {
        return Err(format!(
            "a row value of {count} fields where {} were expected",
            members.len()
        ));
    }
    for member in members {
        let _type = reader.i32()?;
        member.append(reader.value()?)?;
    }
    Ok(())
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn i32(&mut self) -> Result<i32, String> {
        let (head, rest) = self
            .0
            .split_first_chunk::<4>()
            .ok_or_else(|| "a truncated array or row value".to_owned())?;
        self.0 = rest;
        Ok(i32::from_be_bytes(*head))
    }

    fn value(&mut self) -> Result<Option<&'a [u8]>, String> {
        let length = self.i32()?;
        let Ok(length) = usize::try_from(length) else {
            return Ok(None);
        };
        if self.0.len() < length {
            return Err("a truncated array or row value".to_owned());
        }
        let (value, rest) = self.0.split_at(length);
        self.0 = rest;
        Ok(Some(value))
    }
}
