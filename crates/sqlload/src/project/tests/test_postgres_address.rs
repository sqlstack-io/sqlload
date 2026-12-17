use crate::project::main::parse_project::parse_project;
use crate::project::main::postgres_address::postgres_address;
use crate::project::tests::test_types::PostgresAddressTestCase;

#[test]
fn given_a_postgres_connection_when_reading_its_address_then_the_database_is_dbname_else_the_users_name()
 {
    let test_cases = [
        PostgresAddressTestCase {
            description: "dbname names the database",
            connection: "[connections.app]\nkind = \"postgres\"\nhost = \"db\"\nuser = \"loader\"\ndbname = \"shop\"\n",
            expected_database: "shop",
        },
        PostgresAddressTestCase {
            description: "without dbname, libpq's default: the user's name",
            connection: "[connections.app]\nkind = \"postgres\"\nhost = \"db\"\nuser = \"loader\"\n",
            expected_database: "loader",
        },
    ];
    for test_case in test_cases {
        let project = parse_project(test_case.connection, &|_| None)
            .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        let address = postgres_address(&project, "app")
            .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        assert_eq!(
            address.database, test_case.expected_database,
            "{}",
            test_case.description
        );
    }
}
