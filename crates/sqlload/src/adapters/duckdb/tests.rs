#[path = "tests/test_cancel_interrupt.rs"]
mod cancel_interrupt;
#[path = "tests/test_file_rows.rs"]
mod file_rows;
#[path = "tests/helpers.rs"]
mod helpers;
#[path = "tests/test_merge_dedupe.rs"]
mod merge_dedupe;
#[path = "tests/test_motherduck.rs"]
mod motherduck;
#[path = "tests/test_pull_insert.rs"]
mod pull_insert;
#[path = "tests/test_pulled_unloaded.rs"]
mod pulled_unloaded;
#[path = "tests/test_recover_unfinished.rs"]
mod recover_unfinished;
#[path = "tests/test_reserved_names.rs"]
mod reserved_names;
#[path = "tests/test_s3_secret.rs"]
mod s3_secret;
#[path = "tests/test_types.rs"]
mod test_types;
#[path = "tests/test_unloaded_insert.rs"]
mod unloaded_insert;
// Not on Windows, whose own lock refuses a second open of a DuckDB file in one process, so there one load is always alone on its file.
#[cfg(not(windows))]
#[path = "tests/test_written_file.rs"]
mod written_file;
