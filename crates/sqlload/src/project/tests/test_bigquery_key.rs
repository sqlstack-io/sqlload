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
            expected: Ok(Some("{\"from\": \"file\"}")),
        },
        BigQueryKeyTestCase {
            description: "service_account_key is the key's text",
            service_account_key: Some("{\"from\": \"text\"}"),
            credentials_file: None,
            expected: Ok(Some("{\"from\": \"text\"}")),
        },
        BigQueryKeyTestCase {
            description: "neither leaves sign-in to application default credentials",
            service_account_key: None,
            credentials_file: None,
            expected: Ok(None),
        },
        BigQueryKeyTestCase {
            description: "a missing key file says which",
            service_account_key: None,
            credentials_file: Some("missing.json"),
            expected: Err("missing.json: cannot read the key file"),
        },
    ];
    for test_case in test_cases {
        let key = test_case
            .service_account_key
            .map(|text| Secret(text.to_owned()));
        let path = test_case
            .credentials_file
            .map(|name| folder.path().join(name));
        let found = bigquery_key(key.as_ref(), path.as_deref());
        match test_case.expected {
            Ok(expected) => assert_eq!(
                found.as_ref().map(|key| key.as_ref().map(Secret::expose)),
                Ok(expected),
                "{}",
                test_case.description
            ),
            Err(text) => assert!(
                found.as_ref().is_err_and(|problem| problem.contains(text)),
                "{}",
                test_case.description
            ),
        }
    }
}
