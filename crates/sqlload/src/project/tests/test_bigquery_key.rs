use sqlload_auth::auth::models::Secret;

use crate::project::main::bigquery_key::bigquery_key;
use crate::project::tests::test_types::BigQueryKeyTestCase;

#[test]
fn given_a_bigquery_connection_when_reading_its_key_then_it_is_the_text_else_the_files_contents() {
    let folder = tempfile::tempdir().expect("temporary folder");
    std::fs::write(folder.path().join("key.json"), "{\"from\": \"file\"}").expect("key file");
    let test_cases = [
        BigQueryKeyTestCase {
            description: "credentials_path reads the key file",
            service_account_key: None,
            credentials_file: Some("key.json"),
            expected_outcome: "{\"from\": \"file\"}",
        },
        BigQueryKeyTestCase {
            description: "service_account_key is the key's text",
            service_account_key: Some("{\"from\": \"text\"}"),
            credentials_file: None,
            expected_outcome: "{\"from\": \"text\"}",
        },
        BigQueryKeyTestCase {
            description: "neither leaves sign-in to application default credentials",
            service_account_key: None,
            credentials_file: None,
            expected_outcome: "<none>",
        },
        BigQueryKeyTestCase {
            description: "a missing key file says which",
            service_account_key: None,
            credentials_file: Some("missing.json"),
            expected_outcome: "missing.json: cannot read the key file",
        },
    ];
    for test_case in test_cases {
        let key = test_case
            .service_account_key
            .map(|text| Secret(text.to_owned()));
        let path = test_case
            .credentials_file
            .map(|name| folder.path().join(name));
        let outcome = bigquery_key(key.as_ref(), path.as_deref()).map_or_else(
            |problem| problem,
            |key| key.map_or_else(|| "<none>".to_owned(), |key| key.expose().to_owned()),
        );
        assert!(
            outcome.contains(test_case.expected_outcome),
            "{}: {outcome}",
            test_case.description
        );
    }
}
