use crate::project::_helpers::targets::target_problems;
use crate::project::main::parse_project::parse_project;
use crate::project::tests::test_types::UnbuiltDestinationTestCase;

#[test]
fn given_a_target_when_sqlload_lacks_duckdb_then_only_duckdb_and_motherduck_targets_are_refused() {
    let test_cases = [
        UnbuiltDestinationTestCase {
            description: "a DuckDB file in a build without DuckDB",
            project: "[connections.local]\nkind = \"duckdb\"\ndatabase = \"warehouse.duckdb\"\n\n[targets.out]\nconnection = \"local\"\nloader_schema = \"main\"\n",
            duckdb_built: false,
            expected_outcome: "[targets.out] loads into a duckdb connection, which this build of SQLLoad can't write: it was built without DuckDB (cargo feature \"duckdb\")",
        },
        UnbuiltDestinationTestCase {
            description: "a MotherDuck database in a build without DuckDB",
            project: "[connections.md]\nkind = \"motherduck\"\ndatabase = \"analytics\"\n\n[targets.out]\nconnection = \"md\"\nloader_schema = \"main\"\n",
            duckdb_built: false,
            expected_outcome: "[targets.out] loads into a motherduck connection, which this build of SQLLoad can't write: it was built without DuckDB (cargo feature \"duckdb\")",
        },
        UnbuiltDestinationTestCase {
            description: "a DuckDB file in a build with DuckDB",
            project: "[connections.local]\nkind = \"duckdb\"\ndatabase = \"warehouse.duckdb\"\n\n[targets.out]\nconnection = \"local\"\nloader_schema = \"main\"\n",
            duckdb_built: true,
            expected_outcome: "",
        },
        UnbuiltDestinationTestCase {
            description: "a Postgres database needs no DuckDB",
            project: "[connections.app]\nkind = \"postgres\"\nhost = \"db.internal\"\nuser = \"loader\"\ndbname = \"reports\"\n\n[targets.out]\nconnection = \"app\"\nloader_schema = \"public\"\n",
            duckdb_built: false,
            expected_outcome: "",
        },
    ];
    for test_case in test_cases {
        let project = parse_project(test_case.project, &|_| None).expect(test_case.description);
        let problems = target_problems(
            &project,
            "out",
            &project.targets["out"],
            test_case.duckdb_built,
        );
        assert_eq!(
            problems.join("\n"),
            test_case.expected_outcome,
            "{}",
            test_case.description
        );
    }
}
