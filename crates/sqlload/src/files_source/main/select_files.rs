//! Choose which files a load reads.

use std::collections::{HashMap, HashSet};

use crate::file_store::models::OpenFolder;
use crate::file_store::models::StoredFile;
use crate::files_source::_helpers::plan::below_range::{OutsideFile, below_range, late_warning};
use crate::files_source::_helpers::plan::partitions::data_file;
use crate::files_source::_helpers::plan::window::in_window;
use crate::files_source::constants::SOURCE_VERSION_COLUMN;
use crate::files_source::models::{ChangedFile, DataFile, FileSelection, LoadedFile};
use crate::project::models::OnChangedFiles;

/// The files of `request` not loaded yet (a loaded file whose loaded version is unknown is an error; one that changed is too under `on_changed_files = "fail"`, unless loaded files leave the folder, when it is a new file, and is loaded again, listed in the changed files, under `"append"` or `"replace"`) whose partition cursor (if any) lies in `from <= value < to`, and the warning for the late ones: new files below `from` while the table holds others, unless before `cursor_start`, which leaves them out on purpose, or Parquet files in `folder` holding no rows. A file whose cursor lies below `from` is an error, naming the fixes, when skipping it would keep its partition's old rows: one the table holds (`held`) at another version or at a version it can't tell (loaded before versions were recorded), or one it doesn't hold in a partition the table holds files of, by the held files' names, so a partition whose files all left the folder counts.
pub async fn select_files(
    request: &FileSelection<'_>,
    folder: Option<&OpenFolder>,
) -> Result<(Vec<DataFile>, Vec<ChangedFile>, Option<String>), String> {
    let (loaded, held) = (by_name(request.loaded), by_name(request.held));
    let held_values = held_values(request, &held);
    let (mut chosen, mut late): (Vec<DataFile>, Vec<DataFile>) = (Vec::new(), Vec::new());
    let mut changed: Vec<ChangedFile> = Vec::new();
    for data in request.files {
        let name = format!("{}{}", request.location, data.file.relative_key);
        let version = data.file.version();
        match loaded.get(name.as_str()).map(Vec::as_slice) {
            Some(versions) if versions.contains(&version.as_str()) => continue,
            Some(versions) if request.removed && versions.contains(&"") => continue,
            Some(versions) if versions.contains(&"") => {
                return Err(format!(
                    "{name} was loaded without its version ({SOURCE_VERSION_COLUMN} is empty, as in rows loaded before SQLLoad recorded it), so whether it was rewritten in place since can't be told; load the table again with --reload, which records each file's version"
                ));
            }
            Some(versions) if !request.removed || request.on_changed == OnChangedFiles::Replace => {
                if request.on_changed == OnChangedFiles::Fail {
                    let was = versions.last().copied().unwrap_or_default();
                    return Err(format!(
                        "{name} was rewritten in place since it was loaded (version {was} is now {version}); set on_changed_files = \"append\" to load its rows beside the old ones or \"replace\" to replace them, set after_load so each file leaves the folder once it loads, or load it again with --reload"
                    ));
                }
                changed.push(ChangedFile {
                    name: name.clone(),
                    key: data.file.relative_key.clone(),
                    was: versions.iter().map(|was| (*was).to_owned()).collect(),
                    version: version.clone(),
                });
            }
            _ => {}
        }
        let Some((column, column_type)) = request.cursor else {
            chosen.push(data.clone());
            continue;
        };
        let value = data
            .partitions
            .iter()
            .find(|(key, _)| key == column)
            .map(|(_, value)| value.as_str())
            .ok_or_else(|| format!("{name} has no {column}=... folder"))?;
        if in_window(value, column_type, request.from, request.to)? {
            chosen.push(data.clone());
            continue;
        }
        let file = OutsideFile {
            name: &name,
            version: &version,
            value,
        };
        if below_range(request, (&held, &held_values), &file)?? {
            late.push(data.clone());
        }
    }
    let warning = match (request.cursor, request.from) {
        (Some(cursor), Some(from)) if !late.is_empty() => {
            late_warning(folder, &late, (request.location, cursor, from)).await
        }
        _ => None,
    };
    let chosen_names: Vec<String> = chosen
        .iter()
        .map(|data| format!("{}{}", request.location, data.file.relative_key))
        .collect();
    changed.retain(|file| chosen_names.contains(&file.name));
    Ok((chosen, changed, warning))
}

/// The partition cursor values of the files the table holds (`held`, by name), read from their names below `request.location` as a listed file's are from its key, whether or not they are still listed.
fn held_values(request: &FileSelection<'_>, held: &HashMap<&str, Vec<&str>>) -> HashSet<String> {
    let mut values: HashSet<String> = HashSet::new();
    let Some((column, _)) = request.cursor else {
        return values;
    };
    for name in held.keys() {
        let Some(relative_key) = name.strip_prefix(request.location) else {
            continue;
        };
        let file = StoredFile {
            path: object_store::path::Path::from(relative_key),
            relative_key: relative_key.to_owned(),
            size: 0,
            etag: None,
            modified_ms: 0,
            member: None,
        };
        let (Some(data), _) = data_file(file, request.paths) else {
            continue;
        };
        values.extend(
            data.partitions
                .into_iter()
                .find(|(key, _)| key == column)
                .map(|(_, value)| value),
        );
    }
    values
}

/// The versions of each file of `files`, by name.
fn by_name(files: &[LoadedFile]) -> HashMap<&str, Vec<&str>> {
    let mut named: HashMap<&str, Vec<&str>> = HashMap::new();
    for file in files {
        named
            .entry(file.name.as_str())
            .or_default()
            .push(file.version.as_str());
    }
    named
}
