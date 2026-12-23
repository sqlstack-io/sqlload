use crate::adapters::duckdb::tests::helpers::recovered_among;
use crate::adapters::duckdb::tests::test_types::RecoveredAmongTestCase;

/// Far above the lookup's time on any machine, and far below the seconds a literal list of the loaded tables took in a file of thousands.
const WITHIN: std::time::Duration = std::time::Duration::from_secs(2);

#[test]
fn given_a_load_that_stopped_between_pieces_when_a_load_of_many_tables_starts_then_recovery_removes_it_quickly()
-> Result<(), String> {
    let test_cases = [
        RecoveredAmongTestCase {
            description: "a load of a few tables in a small file",
            relations: 3,
            loaded: 3,
            expected_removed: 1,
            expected_kept: 1,
        },
        RecoveredAmongTestCase {
            description: "a load of 1000 tables in a file of 5000",
            relations: 5000,
            loaded: 1000,
            expected_removed: 1,
            expected_kept: 1,
        },
    ];
    for test_case in test_cases {
        let (removed, kept, took) = recovered_among(test_case.relations, test_case.loaded)?;
        assert_eq!(
            (removed.len(), kept),
            (test_case.expected_removed, test_case.expected_kept),
            "{}: the stopped load's rows go and the other load's stay: {removed:?}",
            test_case.description
        );
        assert!(
            took < WITHIN,
            "{}: recovery took {took:?}",
            test_case.description
        );
    }
    Ok(())
}
