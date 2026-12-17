use std::collections::VecDeque;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions, StringArray};
use arrow_schema::{DataType, Field, Schema};
use serde_json::Value;

use crate::column_types::models::ColumnType;
use crate::files_source::_helpers::text::bytes_reader::BytesReader;
use crate::files_source::_helpers::text::checks::{ColumnChecks, misfit, value_fits};
use crate::files_source::_helpers::text::inference::json_value_type;
use crate::files_source::_helpers::text::json_records::{
    JsonRecord, JsonSplitter, flattened_record,
};
use crate::files_source::constants::MAX_RECORD_BYTES;
use crate::row_batches::constants::FLATTEN_SEPARATOR;
use crate::row_batches::models::Flatten;

/// Reads a JSON file's objects in order, a chunk of bytes at a time.
pub(crate) struct JsonReader {
    bytes: BytesReader,
    splitter: JsonSplitter,
    ready: VecDeque<JsonRecord>,
    finished: bool,
    /// Which objects flatten into `<field>__<key>` fields (see [`flattened_record`]).
    flatten: Flatten,
    /// The fields flattening has made, and the object fields it replaced, so far.
    flattened: BTreeSet<String>,
    /// The object fields flattening has replaced so far.
    objects: BTreeSet<String>,
}

impl JsonReader {
    /// `by_line` reads one object per line (`ndjson`); otherwise objects may span lines or sit in one top-level array.
    pub(crate) fn new(bytes: BytesReader, by_line: bool) -> Self {
        Self {
            bytes,
            splitter: JsonSplitter::new(by_line, MAX_RECORD_BYTES),
            ready: VecDeque::new(),
            finished: false,
            flatten: Flatten::default(),
            flattened: BTreeSet::new(),
            objects: BTreeSet::new(),
        }
    }

    /// This reader flattening the objects `flatten` names.
    pub(crate) fn flattening(mut self, flatten: &Flatten) -> Self {
        self.flatten = flatten.clone();
        self
    }

    /// Whether this reader flattens objects.
    pub(crate) fn flattens(&self) -> bool {
        !self.flatten.is_none()
    }

    /// The fields flattening has made, and the object fields it replaced, in the records read so far.
    pub(crate) fn flattened(&self) -> &BTreeSet<String> {
        &self.flattened
    }

    /// The object fields flattening has replaced, in the records read so far.
    pub(crate) fn objects(&self) -> &BTreeSet<String> {
        &self.objects
    }

    /// Up to `limit` more objects; empty at the end of the file.
    pub(crate) async fn next_records(&mut self, limit: usize) -> Result<Vec<JsonRecord>, String> {
        while self.ready.len() < limit && !self.finished {
            let chunk = self.bytes.next_chunk().await?;
            self.finished = chunk.is_empty();
            let records = match self.finished {
                true => self.splitter.finish()?,
                false => self.splitter.push(&chunk)?,
            };
            self.ready.extend(records);
        }
        let take = limit.min(self.ready.len());
        let records: Vec<JsonRecord> = self.ready.drain(..take).collect();
        if self.flatten.is_none() {
            return Ok(records);
        }
        let mut flat: Vec<JsonRecord> = Vec::with_capacity(records.len());
        for record in records {
            let (record, made, objects) = flattened_record(record, &self.flatten)?;
            self.flattened.extend(made);
            self.objects.extend(objects);
            flat.push(record);
        }
        Ok(flat)
    }
}

/// `records` as a batch of text columns, one per `columns` entry some record has (a key no record has, even as NULL, is left out, so the batch shows the file lacks it; a missing key is NULL; a repeated key keeps its last value), and the line each row starts on; a key the source lacks, or a value that does not fit its inferred type, is an error, except, when `flattened`, a NULL for an object the source has flattened columns of (an object NULL in this row, which loads as a missing key does).
pub(crate) fn records_batch(
    records: &[JsonRecord],
    columns: &[(String, ColumnType)],
    (checks, flattened): (&ColumnChecks, bool),
) -> Result<(RecordBatch, Vec<u64>), String> {
    let index: HashMap<&str, usize> = columns
        .iter()
        .enumerate()
        .map(|(position, (name, _))| (name.as_str(), position))
        .collect();
    let mut values: Vec<Vec<Option<String>>> = vec![vec![None; records.len()]; columns.len()];
    let mut present = vec![false; columns.len()];
    let mut nulls: HashSet<&str> = HashSet::new();
    for (row, record) in records.iter().enumerate() {
        nulls.extend(record.nulls.iter().map(String::as_str));
        for field in &record.fields {
            let (key, value, nested) = field;
            if value.is_null() {
                nulls.insert(key);
            }
            let Some(position) = index.get(key.as_str()) else {
                if !(flattened && value.is_null() && checks.is_flattened_object(key)) {
                    checks.check_name("key", key, record.line)?;
                }
                continue;
            };
            check_value(checks, field, record.line)?;
            present[*position] = true;
            values[*position][row] = match nested {
                Some(text) => Some(text.clone()),
                None => value_text(value, &columns[*position].1),
            };
        }
    }
    let present = with_nulls(present, columns, &nulls);
    let (fields, arrays) = text_columns(columns, values, &present);
    let options = RecordBatchOptions::new().with_row_count(Some(records.len()));
    let batch = RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), arrays, &options)
        .map_err(|error| error.to_string())?;
    Ok((batch, records.iter().map(|record| record.line).collect()))
}

/// An error when `value` of an inferred column is not what sampling would have inferred (a JSON string in an int column, say).
fn check_value(
    checks: &ColumnChecks,
    (key, value, nested): &(String, Value, Option<String>),
    line: u64,
) -> Result<(), String> {
    match checks.inferred_type(key) {
        Some(column_type) if !value_fits(column_type, json_value_type(value)) => {
            let shown = nested.clone().unwrap_or_else(|| value.to_string());
            Err(misfit(line, key, &shown, column_type))
        }
        _ => Ok(()),
    }
}

/// A value as text for a column of `column_type`: JSON text for `json` columns, objects and arrays; a string's own text otherwise.
fn value_text(value: &Value, column_type: &ColumnType) -> Option<String> {
    match (value, column_type) {
        (Value::Null, _) => None,
        (Value::String(text), column_type) if *column_type != ColumnType::Json => {
            Some(text.clone())
        }
        (value, _) => Some(value.to_string()),
    }
}

/// The fields and arrays of `values`, a text column per entry of `columns`, of those `present` marks: a column no record of the batch has is left out, so shaping fills it as one the file lacks.
pub(crate) fn text_columns(
    columns: &[(String, ColumnType)],
    values: Vec<Vec<Option<String>>>,
    present: &[bool],
) -> (Vec<Field>, Vec<ArrayRef>) {
    columns
        .iter()
        .zip(values)
        .zip(present)
        .filter(|(_, present)| **present)
        .map(|(((name, _), column), _)| {
            (
                Field::new(name, DataType::Utf8, true),
                Arc::new(StringArray::from(column)) as ArrayRef,
            )
        })
        .unzip()
}

/// `present` with each of `columns` a record's NULL among `nulls` loads into marked too (see [`holds_null`]): the record has those keys, empty.
pub(crate) fn with_nulls(
    present: Vec<bool>,
    columns: &[(String, ColumnType)],
    nulls: &HashSet<&str>,
) -> Vec<bool> {
    columns
        .iter()
        .zip(present)
        .map(|((column, _), present)| present || holds_null(column, nulls))
        .collect()
}

/// Whether `column` holds one of a record's NULLs `nulls`: it is one, or is flattened from one that is a NULL object (a name it starts with, up to a flattening separator); one lookup per level of nesting.
fn holds_null(column: &str, nulls: &HashSet<&str>) -> bool {
    nulls.contains(column)
        || column
            .match_indices(FLATTEN_SEPARATOR)
            .any(|(at, _)| nulls.contains(&column[..at]))
}
