/// The portable type names, as suggested in error messages.
pub const PORTABLE_NAMES: &[&str] = &[
    "bool",
    "smallint",
    "int32",
    "int",
    "decimal(p,s)",
    "float",
    "text",
    "varchar(n)",
    "date",
    "time",
    "timestamp_tz",
    "timestamp_ntz",
    "json",
    "uuid",
    "binary",
    "native(\"...\")",
];

/// The largest decimal precision every supported warehouse can hold.
pub const MAX_DECIMAL_PRECISION: u8 = 38;

/// Timestamps and times are carried at microsecond precision, the finest every warehouse shares.
pub const TIME_PRECISION_DIGITS: u8 = 6;

/// The most fractional-seconds digits any warehouse accepts in a time type's precision.
pub const MAX_FRACTIONAL_SECONDS_DIGITS: u8 = 9;

/// The bare name whose meaning (with or without a time zone) depends on the warehouse.
pub const TIMESTAMP_NAME: &str = "timestamp";

/// BigQuery's name for its wide decimal.
pub const BIGNUMERIC_NAME: &str = "bignumeric";

/// What to write instead of a timestamp name whose meaning depends on the warehouse.
pub const TIMESTAMP_PORTABLE: &str =
    "\"timestamp_tz\" (with a time zone) or \"timestamp_ntz\" (without)";

/// Field metadata key marking a text column's portable type when Arrow has no matching type (`json`, `uuid`).
pub const ARROW_TYPE_METADATA_KEY: &str = "sqlload.type";

/// The Arrow field metadata key marking a binary column built from Python bytes, which a text column holds as base64.
pub const PYTHON_BYTES_METADATA_KEY: &str = "sqlload.python_bytes";

/// Digits an `int` needs: 64-bit integers have up to 19.
pub const INT_DIGITS: u8 = 19;

/// Digits an `int32` needs: 32-bit integers have up to 10.
pub const INT32_DIGITS: u8 = 10;

/// Digits a `smallint` needs.
pub const SMALLINT_DIGITS: u8 = 5;

/// Characters in a hyphenated UUID.
pub const UUID_TEXT_LENGTH: u32 = 36;

/// The name of the array type, `array(<element>)`.
pub const ARRAY_NAME: &str = "array";

/// The element types an `array(...)` holds besides `decimal(p,s)`: scalars every destination keeps in an array.
pub const ARRAY_ELEMENTS: &[crate::column_types::models::ColumnType] = &[
    crate::column_types::models::ColumnType::Bool,
    crate::column_types::models::ColumnType::SmallInt,
    crate::column_types::models::ColumnType::Int,
    crate::column_types::models::ColumnType::Float,
    crate::column_types::models::ColumnType::Text,
    crate::column_types::models::ColumnType::Date,
    crate::column_types::models::ColumnType::TimestampTz,
    crate::column_types::models::ColumnType::TimestampNtz,
    crate::column_types::models::ColumnType::Uuid,
];

/// The name of an array's element field in Arrow and Parquet lists.
pub const ARRAY_ITEM: &str = "item";

/// DuckDB's `VARIANT` type, which a `json_type = "variant"` target's `json` columns and `native("VARIANT")` pins create; values reach it as JSON.
pub const VARIANT_TYPE: &str = "VARIANT";
