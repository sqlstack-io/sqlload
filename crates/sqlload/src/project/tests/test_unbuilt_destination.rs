use crate::project::_helpers::targets::unbuilt_destination;
use crate::project::models::ConnectionConfig;
use crate::project::tests::test_types::UnbuiltDestinationTestCase;

#[test]
fn given_a_target_connection_when_sqlload_lacks_duckdb_then_only_duckdb_and_motherduck_targets_are_refused()
 {
    let test_cases = [
        UnbuiltDestinationTestCase {
            description: "a DuckDB file in a build without DuckDB",
            connection: "kind = \"duckdb\"\ndatabase = \"warehouse.duckdb\"\n",
            duckdb_built: false,
            expected_outcome: "[targets.out] loads into a duckdb connection, which this build of SQLLoad can't write: it was built without DuckDB (cargo feature \"duckdb\")",
        },
        UnbuiltDestinationTestCase {
            description: "a MotherDuck database in a build without DuckDB",
            connection: "kind = \"motherduck\"\ndatabase = \"analytics\"\n",
            duckdb_built: false,
            expected_outcome: "[targets.out] loads into a motherduck connection, which this build of SQLLoad can't write: it was built without DuckDB (cargo feature \"duckdb\")",
        },
        UnbuiltDestinationTestCase {
            description: "a DuckDB file in a build with DuckDB",
            connection: "kind = \"duckdb\"\ndatabase = \"warehouse.duckdb\"\n",
            duckdb_built: true,
            expected_outcome: "",
        },
        UnbuiltDestinationTestCase {
            description: "a Postgres database needs no DuckDB",
            connection: "kind = \"postgres\"\nhost = \"db.internal\"\nuser = \"loader\"\ndbname = \"reports\"\n",
            duckdb_built: false,
            expected_outcome: "",
        },
    ];
    for test_case in test_cases {
        let connection: ConnectionConfig =
            toml::from_str(test_case.connection).expect(test_case.description);
        let outcome = unbuilt_destination("[targets.out]", &connection, test_case.duckdb_built);
        assert_eq!(
            outcome.unwrap_or_default(),
            test_case.expected_outcome,
            "{}",
            test_case.description
        );
    }
}
