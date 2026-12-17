use crate::project::tests::helpers::databricks_sign_in_outcome;
use crate::project::tests::test_types::DatabricksSignInTestCase;

#[test]
fn given_a_databricks_connection_when_reading_how_it_signs_in_then_it_takes_a_token_or_an_oauth_client_but_not_both()
 {
    let base = "[connections.db]\nkind = \"databricks\"\nserver_hostname = \"dbc-1.cloud.databricks.com\"\nhttp_path = \"/sql/1.0/warehouses/abc\"\ncatalog = \"main\"\n";
    let test_cases = [
        DatabricksSignInTestCase {
            description: "a token is used as is",
            connection: "token = \"dapi-1\"\n",
            expected_outcome: "Token(",
        },
        DatabricksSignInTestCase {
            description: "a service principal's OAuth client",
            connection: "client_id = \"svc\"\nclient_secret = \"s\"\n",
            expected_outcome: "client_id: \"svc\"",
        },
        DatabricksSignInTestCase {
            description: "a token and an OAuth client together are refused",
            connection: "token = \"dapi-1\"\nclient_id = \"svc\"\nclient_secret = \"s\"\n",
            expected_outcome: "[connections.db] sets token and an OAuth client",
        },
        DatabricksSignInTestCase {
            description: "half an OAuth client is refused by the half it lacks",
            connection: "client_id = \"svc\"\n",
            expected_outcome: "[connections.db] sets client_id without client_secret",
        },
        DatabricksSignInTestCase {
            description: "the other half alone is refused too",
            connection: "client_secret = \"s\"\n",
            expected_outcome: "[connections.db] sets client_secret without client_id",
        },
        DatabricksSignInTestCase {
            description: "no sign-in at all is refused, naming both ways",
            connection: "",
            expected_outcome: "[connections.db] has no sign-in: set token, or a service principal's client_id and client_secret",
        },
    ];
    for test_case in &test_cases {
        let outcome = databricks_sign_in_outcome(&format!("{base}{}", test_case.connection));
        assert!(
            outcome.contains(test_case.expected_outcome),
            "{}: {outcome}",
            test_case.description
        );
    }
}
