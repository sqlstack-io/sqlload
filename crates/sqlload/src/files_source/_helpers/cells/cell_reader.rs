//! Read Excel worksheets and XML documents whole, as records of typed cells.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_schema::Schema;

use crate::column_types::main::combined_type::combined_type;
use crate::column_types::models::ColumnType;
use crate::files_source::_helpers::cells::xlsx_records::xlsx_records;
use crate::files_source::_helpers::cells::xml_records::xml_records;
use crate::files_source::_helpers::text::bytes_reader::BytesReader;
use crate::files_source::_helpers::text::checks::{ColumnChecks, misfit, value_fits};
use crate::files_source::_helpers::text::json_reader::{text_columns, with_nulls};
use crate::files_source::models::{CellRecord, FilesEncoding, SourceFormat};

/// A worksheet's or XML document's records, read whole, handed out a batch at a time.
pub(crate) struct CellReader {
    /// A worksheet's column names, in sheet order; empty for XML, whose records name their own.
    names: Vec<String>,
    /// The header each of `names` repeats, by position: `None` for a name the header has once, or the first time.
    repeats: Vec<Option<String>>,
    /// The columns the file has: a worksheet's header names, or every name an XML document's records give, empty ones included.
    carried: Vec<String>,
    records: std::vec::IntoIter<CellRecord>,
}

impl CellReader {
    /// The records of the file `bytes` reads, an xlsx workbook or an XML document as `encoding` says.
    pub(crate) async fn open(
        mut bytes: BytesReader,
        encoding: &FilesEncoding,
    ) -> Result<Self, String> {
        let whole = bytes.whole().await?;
        let encoding = encoding.clone();
        let (named, records) = tokio::task::spawn_blocking(move || match encoding.format {
            SourceFormat::Xlsx => xlsx_records(whole, &encoding.xlsx),
            _ => xml_records(&whole, &encoding.xml).map(|records| (Vec::new(), records)),
        })
        .await
        .map_err(|error| error.to_string())??;
        let (names, repeats): (Vec<String>, Vec<Option<String>>) = named.into_iter().unzip();
        let carried = match names.is_empty() {
            true => record_names(&records),
            false => names.clone(),
        };
        Ok(Self {
            names,
            repeats,
            carried,
            records: records.into_iter(),
        })
    }

    /// The columns the file has, whichever batch holds them (see [`CellReader::carried`]).
    pub(crate) fn carried(&self) -> &[String] {
        &self.carried
    }

    pub(crate) fn names(&self) -> &[String] {
        &self.names
    }

    /// The header each column repeats, by position.
    pub(crate) fn repeats(&self) -> &[Option<String>] {
        &self.repeats
    }

    /// Up to `count` more records; empty at the end.
    pub(crate) fn next_records(&mut self, count: usize) -> Vec<CellRecord> {
        self.records.by_ref().take(count).collect()
    }
}

/// The type of a column holding cells of types `seen` and `value`: a date-formatted cell at midnight reads as a `date`, so a date and a timestamp make a `timestamp_ntz`; otherwise as for any text format.
pub(crate) fn cell_type(seen: ColumnType, value: ColumnType) -> ColumnType {
    match (seen, value) {
        (ColumnType::Date, ColumnType::TimestampNtz)
        | (ColumnType::TimestampNtz, ColumnType::Date) => ColumnType::TimestampNtz,
        (seen, value) => combined_type(seen, value),
    }
}

/// `records` as text columns `columns`, of those the file has (`named`: a worksheet's header, or an XML document's names) or a record of the batch has, even empty (a column none has is left out, so the batch shows the file lacks it), with the line each starts on; a cell no column takes, or a value an inferred column would not have been inferred from, is an error.
pub(crate) fn cells_batch(
    records: &[CellRecord],
    (columns, named): (&[(String, ColumnType)], &[String]),
    checks: &ColumnChecks,
) -> Result<(RecordBatch, Vec<u64>), String> {
    let index: HashMap<&str, usize> = columns
        .iter()
        .enumerate()
        .map(|(position, (name, _))| (name.as_str(), position))
        .collect();
    let mut values: Vec<Vec<Option<String>>> = vec![vec![None; records.len()]; columns.len()];
    let mut present: Vec<bool> = columns
        .iter()
        .map(|(name, _)| named.contains(name))
        .collect();
    for (row, record) in records.iter().enumerate() {
        for (name, cell) in &record.cells {
            let Some(position) = index.get(name.as_str()) else {
                checks.check_name("column", name, record.line)?;
                continue;
            };
            if let Some(column_type) = checks.inferred_type(name)
                && !value_fits(column_type, Some(cell.kind.clone()))
                && cell_type(column_type.clone(), cell.kind.clone()) != *column_type
            {
                return Err(misfit(record.line, name, &cell.text, column_type));
            }
            present[*position] = true;
            values[*position][row] = Some(cell.text.clone());
        }
    }
    let nulls: HashSet<&str> = (records.iter())
        .flat_map(|record| &record.nulls)
        .map(String::as_str)
        .collect();
    let present = with_nulls(present, columns, &nulls);
    let (fields, arrays) = text_columns(columns, values, &present);
    let options = RecordBatchOptions::new().with_row_count(Some(records.len()));
    let batch = RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), arrays, &options)
        .map_err(|error| error.to_string())?;
    Ok((batch, records.iter().map(|record| record.line).collect()))
}

/// Every name `records` give, a cell's or an empty field's, in first appearance.
fn record_names(records: &[CellRecord]) -> Vec<String> {
    let mut names: Vec<String> = Vec::new();
    for record in records {
        let given = record
            .cells
            .iter()
            .map(|(name, _)| name)
            .chain(&record.nulls);
        for name in given {
            if !names.contains(name) {
                names.push(name.clone());
            }
        }
    }
    names
}
