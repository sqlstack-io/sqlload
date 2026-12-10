//! A files batch Snowflake `COPY`s in place from the external stage a caller's session names.

use crate::adapters::contract::models::{DirectBatch, DirectLoaded};
use crate::adapters::session::main::_query_rows::query_rows;
use crate::adapters::session::models::SessionWriter;
use crate::adapters::snowflake::main::copy::_direct_check::direct_check;
use crate::adapters::snowflake::main::copy::_direct_columns::direct_columns;
use crate::adapters::snowflake::main::copy::_direct_copies::direct_copies;
use crate::adapters::snowflake::main::copy::_stage_covers::stage_covers;
use crate::adapters::snowflake::main::stage::_stage_reference::stage_reference;
use crate::adapters::snowflake::models::DirectCopy;
use crate::files_source::main::batch_refusals::batch_refusals;
use crate::loader::errors::LoaderError;
use crate::project::models::MaskMethod;

/// Where `rows_loaded` sits in a row of Snowflake's `COPY INTO <table>` result: `file`, `status`, `rows_parsed`, `rows_loaded`, then the error columns; a `COPY` of no files returns only `status`.
const ROWS_LOADED_COLUMN: usize = 3;

impl SessionWriter {
    /// Load `batch` by having Snowflake `COPY` its files from the session's external stage into the staging or build table, through the session (a session never writes a table directly; the commit writes it). Fails where the batch's own footers do not allow an exact load. `None` when the stage does not cover the files.
    pub(in crate::adapters) async fn copy_files(
        &mut self,
        batch: &DirectBatch<'_>,
    ) -> Result<Option<DirectLoaded>, LoaderError> {
        let (Some(stage), Some(spec_files)) =
            (self.destination.stage.clone(), batch.spec.files.as_ref())
        else {
            return Ok(None);
        };
        let source = &spec_files.location;
        let folder = match stage_covers(&stage.location, source) {
            true => source.prefix.strip_prefix(&stage.location.prefix),
            false => None,
        };
        let Some(folder) = folder else {
            return Ok(None);
        };
        let spec = batch.spec;
        if spec
            .masked
            .columns
            .values()
            .any(|method| *method == MaskMethod::Hash)
        {
            return Err(LoaderError::Invalid(format!(
                "{}: a caller's session hashes masked columns as SQLLoad reads the files, never in a COPY",
                spec.destination.table
            )));
        }
        let refused = batch_refusals(batch.footers, batch.files, &spec_files.table.columns);
        if let Some(reason) = direct_check(spec, (batch.read, batch.files, &refused), Some(&stage))
        {
            return Err(LoaderError::Invalid(format!(
                "Snowflake cannot load this batch's files exactly by reading them itself, and they never go through SQLLoad instead: {reason}"
            )));
        }
        let Some(target) = batch.target.staging else {
            return Ok(None);
        };
        let columns = direct_columns(batch);
        let reference = stage_reference(&stage);
        let copies = direct_copies(&DirectCopy {
            target,
            stage: &reference,
            folder,
            filename_prefix: &source.prefix,
            source,
            files: batch.files,
            columns: &columns,
            encoding: &spec_files.encoding,
            inferred: &batch.read.checks.inferred,
            headers: &batch.footers.headers,
        })
        .map_err(LoaderError::Invalid)?;
        let statements: Vec<String> = copies.into_iter().map(|copy| copy.sql).collect();
        Ok(Some(DirectLoaded::Staged(self.copied(statements).await?)))
    }

    /// Run each `COPY` of `statements` in turn: the rows they loaded.
    async fn copied(&self, statements: Vec<String>) -> Result<u64, LoaderError> {
        let mut rows: u64 = 0;
        for statement in statements {
            for row in query_rows(&self.destination, statement).await? {
                if row.len() == 1 {
                    continue;
                }
                let loaded = row
                    .get(ROWS_LOADED_COLUMN)
                    .cloned()
                    .flatten()
                    .ok_or_else(|| {
                        LoaderError::Invalid(format!(
                            "COPY reported a row without rows_loaded: {row:?}"
                        ))
                    })?;
                rows += loaded.parse::<u64>().map_err(|error| {
                    LoaderError::Invalid(format!("COPY reported rows_loaded {loaded:?}: {error}"))
                })?;
            }
        }
        Ok(rows)
    }
}
