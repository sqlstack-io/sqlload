use crate::column_types::models::ColumnType;
use crate::file_store::models::StoredFile;
use crate::files_source::main::select_files::select_files;
use crate::files_source::models::{DataFile, FileSelection, LoadedFile, PathValues};
use crate::files_source::tests::helpers::block_on;
use crate::files_source::tests::test_types::SelectFilesTestCase;
use crate::project::models::OnChangedFiles;

const KEYS: [(&str, &str); 3] = [
    ("day=2026-11-03/a.parquet", "2026-11-03"),
    ("day=2026-11-04/a.parquet", "2026-11-04"),
    ("day=2026-11-05/a.parquet", "2026-11-05"),
];

#[test]
fn given_listed_files_when_selecting_then_loaded_files_and_those_outside_the_window_are_skipped() {
    let test_cases = [
        SelectFilesTestCase {
            description: "without a cursor every file not loaded yet is read",
            loaded: &[("/data/day=2026-11-03/a.parquet", "1-0")],
            held: &[],
            removed: false,
            on_changed: OnChangedFiles::Fail,
            cursor_type: None,
            bounds: (None, None),
            cursor_start: None,
            expected_keys: Ok(&["day=2026-11-04/a.parquet", "day=2026-11-05/a.parquet"]),
            expected_late: &[],
            expected_changed: &[],
        },
        SelectFilesTestCase {
            description: "a file loaded without its version is an error, as a rewrite in place since can't be told",
            loaded: &[("/data/day=2026-11-03/a.parquet", "")],
            held: &[],
            removed: false,
            on_changed: OnChangedFiles::Fail,
            cursor_type: None,
            bounds: (None, None),
            cursor_start: None,
            expected_keys: Err(
                "was loaded without its version (_sqlload_source_version is empty, as in rows loaded before SQLLoad recorded it), so whether it was rewritten in place since can't be told; load the table again with --reload",
            ),
            expected_late: &[],
            expected_changed: &[],
        },
        SelectFilesTestCase {
            description: "a file loaded without its version and again at the version listed is skipped",
            loaded: &[
                ("/data/day=2026-11-03/a.parquet", ""),
                ("/data/day=2026-11-03/a.parquet", "1-0"),
            ],
            held: &[],
            removed: false,
            on_changed: OnChangedFiles::Fail,
            cursor_type: None,
            bounds: (None, None),
            cursor_start: None,
            expected_keys: Ok(&["day=2026-11-04/a.parquet", "day=2026-11-05/a.parquet"]),
            expected_late: &[],
            expected_changed: &[],
        },
        SelectFilesTestCase {
            description: "a loaded file whose version changed is an error",
            loaded: &[("/data/day=2026-11-04/a.parquet", "9-9")],
            held: &[],
            removed: false,
            on_changed: OnChangedFiles::Fail,
            cursor_type: None,
            bounds: (None, None),
            cursor_start: None,
            expected_keys: Err("was rewritten in place"),
            expected_late: &[],
            expected_changed: &[],
        },
        SelectFilesTestCase {
            description: "a name loaded at several versions is skipped when one is the version listed",
            loaded: &[
                ("/data/day=2026-11-04/a.parquet", "1-0"),
                ("/data/day=2026-11-04/a.parquet", "9-9"),
            ],
            held: &[],
            removed: false,
            on_changed: OnChangedFiles::Fail,
            cursor_type: None,
            bounds: (None, None),
            cursor_start: None,
            expected_keys: Ok(&["day=2026-11-03/a.parquet", "day=2026-11-05/a.parquet"]),
            expected_late: &[],
            expected_changed: &[],
        },
        SelectFilesTestCase {
            description: "when loaded files leave the folder, a loaded name at another version is a new file",
            loaded: &[("/data/day=2026-11-04/a.parquet", "9-9")],
            held: &[],
            removed: true,
            on_changed: OnChangedFiles::Fail,
            cursor_type: None,
            bounds: (None, None),
            cursor_start: None,
            expected_keys: Ok(&[
                "day=2026-11-03/a.parquet",
                "day=2026-11-04/a.parquet",
                "day=2026-11-05/a.parquet",
            ]),
            expected_late: &[],
            expected_changed: &[],
        },
        SelectFilesTestCase {
            description: "when loaded files leave the folder, one still at a loaded version is skipped",
            loaded: &[
                ("/data/day=2026-11-04/a.parquet", "9-9"),
                ("/data/day=2026-11-04/a.parquet", "1-0"),
            ],
            held: &[],
            removed: true,
            on_changed: OnChangedFiles::Fail,
            cursor_type: None,
            bounds: (None, None),
            cursor_start: None,
            expected_keys: Ok(&["day=2026-11-03/a.parquet", "day=2026-11-05/a.parquet"]),
            expected_late: &[],
            expected_changed: &[],
        },
        SelectFilesTestCase {
            description: "a date cursor reads from <= value < to",
            loaded: &[],
            held: &[],
            removed: false,
            on_changed: OnChangedFiles::Fail,
            cursor_type: Some(ColumnType::Date),
            bounds: (Some("2026-11-04"), Some("2026-11-05")),
            cursor_start: None,
            expected_keys: Ok(&["day=2026-11-04/a.parquet"]),
            expected_late: &[],
            expected_changed: &[],
        },
        SelectFilesTestCase {
            description: "under delete_insert, a file the table holds at another version below the window fails, naming the file and the fixes, rather than being skipped",
            loaded: &[],
            held: &[
                ("/data/day=2026-11-03/a.parquet", "9-9"),
                ("/data/day=2026-11-05/a.parquet", "1-0"),
            ],
            removed: false,
            on_changed: OnChangedFiles::Fail,
            cursor_type: Some(ColumnType::Date),
            bounds: (Some("2026-11-05"), None),
            cursor_start: None,
            expected_keys: Err(
                "/data/day=2026-11-03/a.parquet changed since it was loaded (version 9-9 is now 1-0), but its day 2026-11-03 is below this load's range, which starts at 2026-11-05, so delete_insert would skip it and keep its old rows. Fix: set replace_key to replace rows by a column the files hold (and drop cursor_column), load from it with --start-cursor 2026-11-03, or rebuild the table with --reload",
            ),
            expected_late: &[],
            expected_changed: &[],
        },
        SelectFilesTestCase {
            description: "under delete_insert, a file held at its listed version below the window is skipped, one held at an unknown version inside it is read, and a changed one above it is outside the range asked for",
            loaded: &[],
            held: &[
                ("/data/day=2026-11-03/a.parquet", "1-0"),
                ("/data/day=2026-11-04/a.parquet", ""),
                ("/data/day=2026-11-05/a.parquet", "9-9"),
            ],
            removed: false,
            on_changed: OnChangedFiles::Fail,
            cursor_type: Some(ColumnType::Date),
            bounds: (Some("2026-11-04"), Some("2026-11-05")),
            cursor_start: None,
            expected_keys: Ok(&["day=2026-11-04/a.parquet"]),
            expected_late: &[],
            expected_changed: &[],
        },
        SelectFilesTestCase {
            description: "under delete_insert, a file held only at an unknown version below the window fails, naming --reload, as whether it changed can't be told",
            loaded: &[],
            held: &[("/data/day=2026-11-03/a.parquet", "")],
            removed: false,
            on_changed: OnChangedFiles::Fail,
            cursor_type: Some(ColumnType::Date),
            bounds: (Some("2026-11-04"), None),
            cursor_start: None,
            expected_keys: Err(
                "/data/day=2026-11-03/a.parquet was loaded without its version (_sqlload_source_version is empty, as in rows loaded before SQLLoad recorded it), and its day 2026-11-03 is below this load's range, which starts at 2026-11-04, so whether it changed since can't be told and delete_insert would skip it. Fix: rebuild the table with --reload",
            ),
            expected_late: &[],
            expected_changed: &[],
        },
        SelectFilesTestCase {
            description: "under delete_insert, a new file below the window fails when the table holds files of its partition, even when all of them have left the folder",
            loaded: &[],
            held: &[("/data/day=2026-11-03/gone.parquet", "1-0")],
            removed: false,
            on_changed: OnChangedFiles::Fail,
            cursor_type: Some(ColumnType::Date),
            bounds: (Some("2026-11-04"), None),
            cursor_start: None,
            expected_keys: Err(
                "/data/day=2026-11-03/a.parquet is new, but its day 2026-11-03 is below this load's range, which starts at 2026-11-04, and the table holds other files of day 2026-11-03",
            ),
            expected_late: &[],
            expected_changed: &[],
        },
        SelectFilesTestCase {
            description: "under delete_insert, a new file below the window between partitions the table holds is left out and warned of, as a day that arrived late",
            loaded: &[],
            held: &[("/data/day=2026-11-01/gone.parquet", "1-0")],
            removed: false,
            on_changed: OnChangedFiles::Fail,
            cursor_type: Some(ColumnType::Date),
            bounds: (Some("2026-11-04"), None),
            cursor_start: None,
            expected_keys: Ok(&["day=2026-11-04/a.parquet", "day=2026-11-05/a.parquet"]),
            expected_late: &["day=2026-11-03/a.parquet"],
            expected_changed: &[],
        },
        SelectFilesTestCase {
            description: "under delete_insert, a new file below every partition the table holds is warned of too",
            loaded: &[],
            held: &[("/data/day=2026-11-04/a.parquet", "1-0")],
            removed: false,
            on_changed: OnChangedFiles::Fail,
            cursor_type: Some(ColumnType::Date),
            bounds: (Some("2026-11-05"), None),
            cursor_start: None,
            expected_keys: Ok(&["day=2026-11-05/a.parquet"]),
            expected_late: &["day=2026-11-03/a.parquet"],
            expected_changed: &[],
        },
        SelectFilesTestCase {
            description: "under delete_insert, a new file before cursor_start is left out quietly, as the setting leaves it out",
            loaded: &[],
            held: &[("/data/day=2026-11-04/a.parquet", "1-0")],
            removed: false,
            on_changed: OnChangedFiles::Fail,
            cursor_type: Some(ColumnType::Date),
            bounds: (Some("2026-11-05"), None),
            cursor_start: Some("2026-11-04"),
            expected_keys: Ok(&["day=2026-11-05/a.parquet"]),
            expected_late: &[],
            expected_changed: &[],
        },
        SelectFilesTestCase {
            description: "a new file below the window while the table holds no files, as on a first run, is left out quietly",
            loaded: &[],
            held: &[],
            removed: false,
            on_changed: OnChangedFiles::Fail,
            cursor_type: Some(ColumnType::Date),
            bounds: (Some("2026-11-05"), None),
            cursor_start: None,
            expected_keys: Ok(&["day=2026-11-05/a.parquet"]),
            expected_late: &[],
            expected_changed: &[],
        },
        SelectFilesTestCase {
            description: "a text cursor compares as text",
            loaded: &[],
            held: &[],
            removed: false,
            on_changed: OnChangedFiles::Fail,
            cursor_type: Some(ColumnType::Text),
            bounds: (Some("2026-11-05"), None),
            cursor_start: None,
            expected_keys: Ok(&["day=2026-11-05/a.parquet"]),
            expected_late: &[],
            expected_changed: &[],
        },
        SelectFilesTestCase {
            description: "an int cursor needs integer values",
            loaded: &[],
            held: &[],
            removed: false,
            on_changed: OnChangedFiles::Fail,
            cursor_type: Some(ColumnType::Int),
            bounds: (Some("3"), None),
            cursor_start: None,
            expected_keys: Err("is not an integer"),
            expected_late: &[],
            expected_changed: &[],
        },
        SelectFilesTestCase {
            description: "a timestamp partition cannot be a cursor",
            loaded: &[],
            held: &[],
            removed: false,
            on_changed: OnChangedFiles::Fail,
            cursor_type: Some(ColumnType::TimestampTz),
            bounds: (Some("2026-11-04 00:00:00+00"), None),
            cursor_start: None,
            expected_keys: Err("must be an int, date or text"),
            expected_late: &[],
            expected_changed: &[],
        },
        SelectFilesTestCase {
            description: "under on_changed_files = \"fail\" a changed file's error names the settings that load it",
            loaded: &[("/data/day=2026-11-04/a.parquet", "9-9")],
            held: &[],
            removed: false,
            on_changed: OnChangedFiles::Fail,
            cursor_type: None,
            bounds: (None, None),
            cursor_start: None,
            expected_keys: Err(
                "set on_changed_files = \"append\" to load its rows beside the old ones or \"replace\" to replace them, set after_load",
            ),
            expected_late: &[],
            expected_changed: &[],
        },
        SelectFilesTestCase {
            description: "under on_changed_files = \"append\" a changed file is read again and listed as changed",
            loaded: &[("/data/day=2026-11-04/a.parquet", "9-9")],
            held: &[],
            removed: false,
            on_changed: OnChangedFiles::Append,
            cursor_type: None,
            bounds: (None, None),
            cursor_start: None,
            expected_keys: Ok(&[
                "day=2026-11-03/a.parquet",
                "day=2026-11-04/a.parquet",
                "day=2026-11-05/a.parquet",
            ]),
            expected_late: &[],
            expected_changed: &["/data/day=2026-11-04/a.parquet"],
        },
        SelectFilesTestCase {
            description: "under on_changed_files = \"replace\" a changed file is read again and listed as changed",
            loaded: &[("/data/day=2026-11-04/a.parquet", "9-9")],
            held: &[],
            removed: false,
            on_changed: OnChangedFiles::Replace,
            cursor_type: None,
            bounds: (None, None),
            cursor_start: None,
            expected_keys: Ok(&[
                "day=2026-11-03/a.parquet",
                "day=2026-11-04/a.parquet",
                "day=2026-11-05/a.parquet",
            ]),
            expected_late: &[],
            expected_changed: &["/data/day=2026-11-04/a.parquet"],
        },
        SelectFilesTestCase {
            description: "a file loaded at two earlier versions is listed once when it changes again",
            loaded: &[
                ("/data/day=2026-11-04/a.parquet", "8-8"),
                ("/data/day=2026-11-04/a.parquet", "9-9"),
            ],
            held: &[],
            removed: false,
            on_changed: OnChangedFiles::Append,
            cursor_type: None,
            bounds: (None, None),
            cursor_start: None,
            expected_keys: Ok(&[
                "day=2026-11-03/a.parquet",
                "day=2026-11-04/a.parquet",
                "day=2026-11-05/a.parquet",
            ]),
            expected_late: &[],
            expected_changed: &["/data/day=2026-11-04/a.parquet"],
        },
        SelectFilesTestCase {
            description: "when loaded files leave the folder, append reads a reused name as a new file, not a changed one",
            loaded: &[("/data/day=2026-11-04/a.parquet", "9-9")],
            held: &[],
            removed: true,
            on_changed: OnChangedFiles::Append,
            cursor_type: None,
            bounds: (None, None),
            cursor_start: None,
            expected_keys: Ok(&[
                "day=2026-11-03/a.parquet",
                "day=2026-11-04/a.parquet",
                "day=2026-11-05/a.parquet",
            ]),
            expected_late: &[],
            expected_changed: &[],
        },
        SelectFilesTestCase {
            description: "when loaded files leave the folder, replace still lists a reused name as changed, to delete its old rows",
            loaded: &[("/data/day=2026-11-04/a.parquet", "9-9")],
            held: &[],
            removed: true,
            on_changed: OnChangedFiles::Replace,
            cursor_type: None,
            bounds: (None, None),
            cursor_start: None,
            expected_keys: Ok(&[
                "day=2026-11-03/a.parquet",
                "day=2026-11-04/a.parquet",
                "day=2026-11-05/a.parquet",
            ]),
            expected_late: &[],
            expected_changed: &["/data/day=2026-11-04/a.parquet"],
        },
        SelectFilesTestCase {
            description: "a changed file below the window is not read, so it is not listed as changed",
            loaded: &[("/data/day=2026-11-04/a.parquet", "9-9")],
            held: &[],
            removed: false,
            on_changed: OnChangedFiles::Append,
            cursor_type: Some(ColumnType::Date),
            bounds: (Some("2026-11-05"), None),
            cursor_start: None,
            expected_keys: Ok(&["day=2026-11-05/a.parquet"]),
            expected_late: &[],
            expected_changed: &[],
        },
    ];
    let files: Vec<DataFile> = KEYS
        .iter()
        .map(|(key, day)| DataFile {
            file: StoredFile {
                path: object_store::path::Path::from(*key),
                relative_key: (*key).to_owned(),
                size: 1,
                etag: None,
                modified_ms: 0,
                member: None,
            },
            nulls: Vec::new(),
            partitions: vec![("day".to_owned(), (*day).to_owned())],
        })
        .collect();
    let paths = PathValues {
        partition_columns: vec!["day".to_owned()],
        ..PathValues::default()
    };
    for test_case in test_cases {
        let loaded: Vec<LoadedFile> = test_case
            .loaded
            .iter()
            .map(|(name, version)| LoadedFile {
                name: (*name).to_owned(),
                version: (*version).to_owned(),
            })
            .collect();
        let held: Vec<LoadedFile> = test_case
            .held
            .iter()
            .map(|(name, version)| LoadedFile {
                name: (*name).to_owned(),
                version: (*version).to_owned(),
            })
            .collect();
        let selection = FileSelection {
            files: &files,
            location: "/data/",
            loaded: &loaded,
            held: &held,
            removed: test_case.removed,
            on_changed: test_case.on_changed,
            cursor: test_case
                .cursor_type
                .as_ref()
                .map(|column_type| ("day", column_type)),
            paths: &paths,
            from: test_case.bounds.0,
            to: test_case.bounds.1,
            cursor_start: test_case.cursor_start,
        };
        let selected = block_on(async { Ok(select_files(&selection, None).await) })
            .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        let warning = selected.clone().ok().and_then(|(_, _, warning)| warning);
        assert_eq!(
            warning.is_some(),
            !test_case.expected_late.is_empty(),
            "{}: {warning:?}",
            test_case.description
        );
        assert!(
            test_case
                .expected_late
                .iter()
                .all(|key| warning.clone().unwrap_or_default().contains(key)),
            "{}: {warning:?}",
            test_case.description
        );
        let changed: Vec<String> = selected
            .clone()
            .map(|(_, changed, _)| changed.into_iter().map(|file| file.name).collect())
            .unwrap_or_default();
        assert_eq!(
            changed, test_case.expected_changed,
            "{}",
            test_case.description
        );
        let chosen: Result<Vec<String>, String> = selected.clone().map(|(chosen, _, _)| {
            chosen
                .into_iter()
                .map(|data| data.file.relative_key)
                .collect()
        });
        let expected_keys: Option<Vec<String>> = test_case
            .expected_keys
            .ok()
            .map(|keys| keys.iter().map(|key| (*key).to_owned()).collect());
        assert_eq!(
            chosen.as_ref().ok(),
            expected_keys.as_ref(),
            "{}",
            test_case.description
        );
        assert!(
            chosen
                .err()
                .unwrap_or_default()
                .contains(test_case.expected_keys.err().unwrap_or_default()),
            "{}",
            test_case.description
        );
    }
}
