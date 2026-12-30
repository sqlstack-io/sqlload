//! Cast a batch to the merged schema.

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions, new_null_array};
use arrow_cast::cast::cast;
use arrow_schema::{DataType, SchemaRef};

use crate::column_types::main::binary_text::binary_columns_as_text;
use crate::row_batches::_helpers::arrow_json::normalise_column;
use crate::row_batches::models::NonFinite;

/// `batch` with `schema`'s columns in its order: missing columns are NULL, a list becomes its JSON text where the schema has none (a NaN or infinite float in it as `nonfinite` says), binary becomes base64 text where the schema has text, and other differing types are cast; a column `schema` lacks is an error.
pub fn conform_batch(
    batch: &RecordBatch,
    (schema, nonfinite): (&SchemaRef, NonFinite),
) -> Result<RecordBatch, String> {
    let batch = &binary_columns_as_text(batch, schema)?;
    for field in batch.schema().fields() {
        if schema.column_with_name(field.name()).is_none() {
            return Err(format!(
                "column {} is not in the merged schema",
                field.name()
            ));
        }
    }
    let arrays: Vec<ArrayRef> = schema
        .fields()
        .iter()
        .map(|field| match batch.column_by_name(field.name()) {
            Some(column) if column.data_type() == field.data_type() => Ok(column.clone()),
            Some(column)
                if matches!(column.data_type(), DataType::List(_))
                    && !matches!(field.data_type(), DataType::List(_)) =>
            {
                let (_, text) = normalise_column(field.name(), column, (nonfinite, 0))?;
                cast(&text, field.data_type())
                    .map_err(|error| format!("column {}: {error}", field.name()))
            }
            Some(column) => cast(column, field.data_type())
                .map_err(|error| format!("column {}: {error}", field.name())),
            None => Ok(new_null_array(field.data_type(), batch.num_rows())),
        })
        .collect::<Result<_, String>>()?;
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(schema.clone(), arrays, &options)
        .map_err(|error| error.to_string())
}
