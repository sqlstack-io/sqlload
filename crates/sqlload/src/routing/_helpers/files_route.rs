//! The routes of a source whose data already exists as files.

use crate::routing::_helpers::deliver::deliver_arrow;
use crate::routing::_helpers::stores::destination_pulls;
use crate::routing::constants::LOADER_READS_BECAUSE;
use crate::routing::errors::RouteError;
use crate::routing::models::{
    FileSet, ReaderOffer, Route, RouteOverrides, Step, Store, WriterAccepts,
};

/// Files a warehouse reads itself: in place under a stage, or uploaded unchanged for `copy_to_internal_stage`; never through SQLLoad's reader.
pub(crate) fn warehouse_reads(
    reader: &ReaderOffer,
    writer: &WriterAccepts,
    files: &FileSet,
    warehouse: &'static str,
) -> Result<Route, RouteError> {
    let pulls = destination_pulls(writer, &files.store, files.format) && !reader.out_of_reach;
    let copies_to = writer
        .copies_files_to
        .as_ref()
        .filter(|_| reader.copy_to_internal_stage);
    match (pulls, copies_to, &reader.direct_blocked) {
        (_, _, Some(reason)) if pulls || copies_to.is_some() => {
            Err(RouteError::DirectRefused(reason.clone()))
        }
        (true, _, _) => Ok(Route {
            steps: vec![
                Step::UseFiles(files.clone()),
                Step::DestinationPulls(files.clone()),
            ],
            reason: "the files already exist and the destination reads them itself".to_owned(),
        }),
        (false, Some(store), _) => Ok(Route {
            steps: vec![
                Step::UseFiles(files.clone()),
                Step::CopyFiles(store.clone()),
                Step::DestinationPulls(FileSet {
                    store: store.clone(),
                    format: files.format,
                }),
            ],
            reason: format!(
                "copy_to_internal_stage: no external stage covers the files, so they are downloaded and uploaded unchanged, and {warehouse} loads them itself (much slower than an external stage)"
            ),
        }),
        (false, None, _) => match &files.store {
            Store::Local(_) => Err(RouteError::LocalUnreadable {
                warehouse,
                location: files.store.to_string(),
            }),
            _ => Err(RouteError::Unreadable {
                warehouse,
                location: files.store.to_string(),
            }),
        },
    }
}

/// Files for a destination that does not read them itself: in place where it can, otherwise read by SQLLoad, except files it reads only itself ([`WriterAccepts::must_pull`]), which fail; the reason names what keeps the destination from reading them only when it could have.
pub(crate) fn other_reads(
    reader: &ReaderOffer,
    writer: &WriterAccepts,
    files: &FileSet,
    overrides: RouteOverrides,
) -> Result<Route, RouteError> {
    let pulls = destination_pulls(writer, &files.store, files.format) && !reader.out_of_reach;
    match (pulls, &reader.needs_loader, &reader.direct_blocked) {
        (true, None, None) => Ok(Route {
            steps: vec![
                Step::UseFiles(files.clone()),
                Step::DestinationPulls(files.clone()),
            ],
            reason: "the files already exist and the destination reads them itself".to_owned(),
        }),
        (true, Some(reason), _) | (true, None, Some(reason)) => loader_reads(
            files,
            writer,
            overrides,
            &format!("{LOADER_READS_BECAUSE} {reason}"),
        ),
        (false, Some(reason), _) | (false, None, Some(reason))
            if must_pull(writer, files).is_some() =>
        {
            loader_reads(
                files,
                writer,
                overrides,
                &format!("{LOADER_READS_BECAUSE} {reason}"),
            )
        }
        (false, None, None) if must_pull(writer, files).is_some() => Err(RouteError::Uncovered {
            location: files.store.to_string(),
            reason: must_pull(writer, files).unwrap_or_default(),
        }),
        (false, _, _) => loader_reads(
            files,
            writer,
            overrides,
            "the destination cannot read the files where they are, so SQLLoad reads them",
        ),
    }
}

/// Why `writer` refuses `files` it cannot read where they lie, when it reads such files only itself.
pub(crate) fn must_pull(writer: &WriterAccepts, files: &FileSet) -> Option<String> {
    writer
        .must_pull
        .as_ref()
        .filter(|(store, _)| {
            files.store.is_within(store) && writer.pull_formats.contains(&files.format)
        })
        .map(|(_, reason)| reason.clone())
}

/// SQLLoad reads the files into Arrow and hands them over: the only route on which file data passes through SQLLoad.
pub(crate) fn loader_reads(
    files: &FileSet,
    writer: &WriterAccepts,
    overrides: RouteOverrides,
    reason: &str,
) -> Result<Route, RouteError> {
    deliver_arrow(
        vec![
            Step::UseFiles(files.clone()),
            Step::FileReader(files.format),
        ],
        writer,
        overrides.stage,
        reason,
    )
}
