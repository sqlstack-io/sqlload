use crate::column_types::models::ColumnType;
use crate::file_store::main::list_files::list_files;
use crate::file_store::models::OpenFolder;
use crate::files_source::_helpers::archive::zip_archive::archive_members;
use futures_util::{StreamExt, TryStreamExt};

use crate::files_source::_helpers::parquet::footers::parquet_footer;
use crate::files_source::_helpers::plan::columns::{
    ColumnMerge, SampledColumn, case_problems, drop_loader_columns, file_columns, merge_columns,
    record_refusal,
};
use crate::files_source::_helpers::plan::encoding::{file_codec, file_names};
use crate::files_source::_helpers::plan::partitions::data_file;
use crate::files_source::_helpers::plan::sample::newest_columns;
use crate::files_source::constants::{
    CONCURRENT_FOOTER_READS, SCHEMA_SAMPLE_FILES, SOURCE_FILE_COLUMN, SOURCE_ROW_COLUMN,
    SOURCE_VERSION_COLUMN,
};
use crate::files_source::errors::FilesError;
use crate::files_source::models::{
    Codec, Compression, DataFile, FilesEncoding, FilesTable, ListedFiles, PathValues, SourceFormat,
    StoredRead,
};
use crate::store_paths::models::{Location, StoreKind};

/// Why a folder on a local disk cannot be read, such as a folder below the root not existing (a mistyped path, or a missing mount point; a share not mounted on an existing one is an empty folder, and a missing root is created when the store opens); `None` when it can, and for other stores, whose folders exist only while they hold files.
pub(crate) fn unreadable(location: &Location) -> Option<std::io::Error> {
    let StoreKind::Filesystem { root } = &location.store else {
        return None;
    };
    std::fs::read_dir(std::path::Path::new(root).join(&location.prefix)).err()
}

/// The `listed` files (read through `folder`'s store) with their path `values`, and the schema of the newest ones without the loader's own columns, which this load fills; when a file's path lacks a value, only the listing and its problems, before any file is read.
pub(crate) async fn listed_table(
    folder: &OpenFolder,
    listed: ListedFiles,
    values: &PathValues,
    encoding: &FilesEncoding,
) -> Result<FilesTable, FilesError> {
    let (files, mut problems) = (listed.files, listed.problems);
    if !problems.is_empty() {
        return Ok(FilesTable {
            files: files.into_iter().map(|(data, _)| data).collect(),
            columns: Vec::new(),
            problems,
            skipped: listed.skipped,
            unmatched: listed.unmatched,
            dropped: Vec::new(),
            replaced: Vec::new(),
            objects: Vec::new(),
        });
    }
    let replaced: Vec<&str> = values
        .names()
        .into_iter()
        .chain([SOURCE_FILE_COLUMN, SOURCE_VERSION_COLUMN, SOURCE_ROW_COLUMN])
        .collect();
    if let Some(record) = &encoding.record {
        let column = match encoding.format {
            SourceFormat::Parquet => parquet_record_column(record, folder, &files).await?,
            _ => record_column(record),
        };
        return Ok(FilesTable {
            files: files.into_iter().map(|(data, _)| data).collect(),
            columns: file_columns(vec![column]),
            problems,
            skipped: listed.skipped,
            unmatched: listed.unmatched,
            dropped: Vec::new(),
            replaced: Vec::new(),
            objects: Vec::new(),
        });
    }
    let text_format = encoding.format != SourceFormat::Parquet;
    let mut columns: Vec<SampledColumn> = Vec::new();
    let mut dropped: Vec<String> = Vec::new();
    let mut case_replaced: Vec<SampledColumn> = Vec::new();
    let (sampled, objects) = newest_columns(folder, &files, encoding).await?;
    for ((data, _), found) in files.iter().rev().zip(sampled) {
        let (found, loader) = drop_loader_columns(found);
        for name in loader {
            if !dropped.contains(&name) {
                dropped.push(name);
            }
        }
        let (case_only, found): (Vec<SampledColumn>, Vec<SampledColumn>) = found
            .into_iter()
            .partition(|column| differs_in_case(&replaced, &column.name));
        let merge = ColumnMerge {
            key: &data.file.relative_key,
            replaced: &replaced,
            widen_numbers: text_format,
            as_text: text_format && encoding.flatten.as_text,
            pinned: &encoding.pinned,
        };
        let (merged, conflicts) = merge_columns(columns, found, merge);
        columns = merged;
        problems.extend(conflicts);
        case_replaced = merge_case_only(case_replaced, case_only, merge);
    }
    if text_format {
        problems.extend(case_problems(&columns));
    }
    Ok(FilesTable {
        files: files.into_iter().map(|(data, _)| data).collect(),
        columns: file_columns(columns),
        problems,
        skipped: listed.skipped,
        unmatched: listed.unmatched,
        dropped,
        replaced: file_columns(case_replaced),
        objects,
    })
}

/// `columns`, the files' columns differing only in case from one the path or load fills, joined with `found`'s; one whose type differs from an earlier file's takes the problem as its type, for [`FilesTable::case_columns`] to fail the table with if it is kept beside the path's column, as any such column fails.
fn merge_case_only(
    mut columns: Vec<SampledColumn>,
    found: Vec<SampledColumn>,
    merge: ColumnMerge<'_>,
) -> Vec<SampledColumn> {
    let merge = ColumnMerge {
        replaced: &[],
        ..merge
    };
    for column in found {
        let name = column.name.clone();
        let (merged, conflicts) = merge_columns(columns, vec![column], merge);
        columns = merged;
        if let Some(conflict) = conflicts.into_iter().next()
            && let Some(seen) = columns.iter_mut().find(|seen| seen.name == name)
        {
            seen.column_type = Some(Err(conflict));
        }
    }
    columns
}

/// Whether `name` differs only in case from one of `replaced`, the columns the path or load fills.
pub(crate) fn differs_in_case(replaced: &[&str], name: &str) -> bool {
    replaced
        .iter()
        .any(|replaced| *replaced != name && replaced.eq_ignore_ascii_case(name))
}

/// Whether `numbered` gives a name to source column `name`.
pub(crate) fn numbered_source(
    numbered: &[crate::load_naming::models::NumberedName],
    name: &str,
) -> bool {
    numbered.iter().any(|numbered| numbered.source == name)
}

/// The note for file column `name`, replaced by the one of `added` it differs from only in case.
pub(crate) fn replaced_note(added: &[&str], name: &str) -> String {
    format!(
        "{name} in the files is replaced by this load's {}",
        replacing(added, name)
    )
}

/// The note for file column `name`, kept beside the one of `added` it differs from only in case.
pub(crate) fn kept_note(added: &[&str], name: &str) -> String {
    format!(
        "keeps {name} from the files beside this load's {}, as earlier loads named both; --reload loads only this load's",
        replacing(added, name)
    )
}

/// The one of `added` that `name` matches ignoring case.
fn replacing(added: &[&str], name: &str) -> String {
    added
        .iter()
        .find(|added| added.eq_ignore_ascii_case(name))
        .map_or_else(String::new, |added| (*added).to_owned())
}

/// The one `json` column a `shape = "record"` source loads each record into.
fn record_column(name: &str) -> SampledColumn {
    SampledColumn {
        name: name.to_owned(),
        column_type: Some(Ok(ColumnType::Json)),
        direct_refusal: None,
        snowflake_refusal: None,
        stored_read: StoredRead::Plain,
        lists: Some(false),
        repeat_of: None,
        local_zone: false,
    }
}

/// The `json` column a `shape = "record"` Parquet source loads each row into: only SQLLoad's reader and Snowflake read the rows whole, Snowflake not when a sampled file holds a column it writes otherwise (see [`record_refusal`]).
async fn parquet_record_column(
    name: &str,
    folder: &OpenFolder,
    files: &[(DataFile, Codec)],
) -> Result<SampledColumn, FilesError> {
    let footers: Vec<_> = futures_util::stream::iter(files.iter().rev().take(SCHEMA_SAMPLE_FILES))
        .map(|(data, _)| parquet_footer(folder, &data.file))
        .buffered(CONCURRENT_FOOTER_READS)
        .try_collect()
        .await?;
    Ok(SampledColumn {
        direct_refusal: Some(
            "Parquet rows loaded whole (shape = \"record\"), which SQLLoad's reader writes as JSON"
                .to_owned(),
        ),
        snowflake_refusal: footers.iter().find_map(record_refusal),
        ..record_column(name)
    })
}

/// The listed files `encoding` reads and `values` keeps, sorted by key, with their decompression; how many others were skipped; and a problem for each file whose path lacks a value.
pub(crate) async fn listed_files(
    folder: &OpenFolder,
    values: &PathValues,
    encoding: &FilesEncoding,
) -> Result<ListedFiles, FilesError> {
    let mut listed = ListedFiles {
        files: Vec::new(),
        skipped: 0,
        unmatched: 0,
        problems: Vec::new(),
    };
    for file in list_files(folder).await? {
        let Some(codec) = file_codec(&file.relative_key, encoding) else {
            listed.skipped += 1;
            continue;
        };
        let files = match encoding.compression {
            Compression::Zip => {
                archive_members(folder, &file, encoding)
                    .await
                    .map_err(|reason| FilesError::File {
                        key: file.relative_key.clone(),
                        reason,
                    })?
            }
            _ => vec![file],
        };
        for file in files {
            let (data, problem) = data_file(file, values);
            listed.problems.extend(problem);
            match data {
                Some(data) => listed.files.push((data, codec)),
                None => listed.unmatched += 1,
            }
        }
    }
    let unmatched = match listed.unmatched {
        0 => String::new(),
        count => format!("; {count} listed files do not match path_columns"),
    };
    let (chosen, hint) = match (&encoding.pattern, listed.skipped) {
        (Some(pattern), _) => (format!("files matching {}", pattern.text), ""),
        (None, 0) => (format!("{} files", file_names(encoding)), ""),
        (None, _) => (
            format!("{} files", file_names(encoding)),
            "; to read files of other names, set pattern, such as pattern = \"*.txt\"",
        ),
    };
    let reason = format!(
        "no {chosen} found{unmatched}; check the source's path and format (an empty source never empties the destination){hint}"
    );
    let key = folder.location.to_string();
    let others = match encoding.pattern {
        Some(_) => listed.unmatched,
        None => listed.skipped + listed.unmatched,
    };
    match (
        listed.files.is_empty(),
        others,
        unreadable(&folder.location),
    ) {
        (false, _, _) => Ok(listed),
        (true, 0, None) => Err(FilesError::NoFiles {
            key,
            reason: format!("{reason}; where an empty folder is normal, set on_empty = \"skip\""),
        }),
        (true, _, None) => Err(FilesError::File { key, reason }),
        (true, _, Some(error)) => Err(FilesError::File {
            key,
            reason: format!("{reason}; the folder cannot be read: {error}"),
        }),
    }
}
