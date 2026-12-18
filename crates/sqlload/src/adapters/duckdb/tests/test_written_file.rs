use crate::adapters::duckdb::main::_open_duckdb::open_duckdb;
use crate::adapters::duckdb::tests::test_types::WrittenFileTestCase;

#[test]
fn given_two_loads_of_one_process_when_they_open_a_duckdb_file_then_neither_is_alone_until_one_ends()
-> Result<(), String> {
    let test_cases = [
        WrittenFileTestCase {
            description: "the same file by another spelling is the same file",
            second: "./sub/../shop.duckdb",
            expected_alone_beside: false,
        },
        WrittenFileTestCase {
            description: "another file leaves the first load alone on its own",
            second: "other.duckdb",
            expected_alone_beside: true,
        },
    ];
    for test_case in test_cases {
        let directory = tempfile::tempdir().map_err(|error| error.to_string())?;
        std::fs::create_dir(directory.path().join("sub")).map_err(|error| error.to_string())?;
        let first_path = directory.path().join("shop.duckdb");
        let second_path = format!("{}/{}", directory.path().display(), test_case.second);
        let first =
            open_duckdb(&first_path.to_string_lossy(), None).map_err(|error| error.to_string())?;
        let alone = |destination: &crate::adapters::duckdb::models::DuckDbDestination| {
            destination.written.as_ref().map(|file| file.alone())
        };
        assert_eq!(
            alone(&first),
            Some(true),
            "{}: alone at first",
            test_case.description
        );
        let second = open_duckdb(&second_path, None).map_err(|error| error.to_string())?;
        let clone_of_second = second.written.clone();
        assert_eq!(
            alone(&first),
            Some(test_case.expected_alone_beside),
            "{}: beside a second load",
            test_case.description
        );
        drop(second);
        assert_eq!(
            alone(&first),
            Some(test_case.expected_alone_beside),
            "{}: the second load's per-table connections still hold the file",
            test_case.description
        );
        drop(clone_of_second);
        assert_eq!(
            alone(&first),
            Some(true),
            "{}: after the second load ends",
            test_case.description
        );
    }
    Ok(())
}
