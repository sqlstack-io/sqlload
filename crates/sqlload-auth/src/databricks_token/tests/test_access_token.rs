use crate::databricks_token::tests::helpers::{given_token, oauth, run_case};
use crate::databricks_token::tests::test_types::AccessTokenTestCase;

#[test]
fn given_a_sign_in_when_asking_for_a_token_then_an_oauth_one_is_kept_until_it_nears_expiry_or_is_refused_and_a_given_one_is_used_as_is()
-> Result<(), String> {
    let test_cases = [
        AccessTokenTestCase {
            description: "the first request fetches a token",
            kept: None,
            refused: None,
            sign_in: oauth("secret"),
            lifetime_secs: 3600,
            expected_outcome: "token-1",
            expected_issued: 1,
        },
        AccessTokenTestCase {
            description: "a fresh token is kept",
            kept: Some(("kept", 3600)),
            refused: None,
            sign_in: oauth("secret"),
            lifetime_secs: 3600,
            expected_outcome: "kept",
            expected_issued: 0,
        },
        AccessTokenTestCase {
            description: "a refusal of a token already replaced gets the kept one",
            kept: Some(("kept", 3600)),
            refused: Some("older"),
            sign_in: oauth("secret"),
            lifetime_secs: 3600,
            expected_outcome: "kept",
            expected_issued: 0,
        },
        AccessTokenTestCase {
            description: "a refusal of the kept token fetches a new one",
            kept: Some(("kept", 3600)),
            refused: Some("kept"),
            sign_in: oauth("secret"),
            lifetime_secs: 3600,
            expected_outcome: "token-1",
            expected_issued: 1,
        },
        AccessTokenTestCase {
            description: "a token within two minutes of its expiry is not kept",
            kept: Some(("kept", 60)),
            refused: None,
            sign_in: oauth("secret"),
            lifetime_secs: 3600,
            expected_outcome: "token-1",
            expected_issued: 1,
        },
        AccessTokenTestCase {
            description: "wrong credentials are refused by name",
            kept: None,
            refused: None,
            sign_in: oauth("wrong"),
            lifetime_secs: 3600,
            expected_outcome: "Databricks refused the OAuth client credentials",
            expected_issued: 0,
        },
        AccessTokenTestCase {
            description: "a token given as is is used without asking the server",
            kept: None,
            refused: None,
            sign_in: given_token("dapi-given"),
            lifetime_secs: 3600,
            expected_outcome: "dapi-given",
            expected_issued: 0,
        },
        AccessTokenTestCase {
            description: "a token given as is that the server refused fails, as no other can be had",
            kept: None,
            refused: Some("dapi-given"),
            sign_in: given_token("dapi-given"),
            lifetime_secs: 3600,
            expected_outcome: "Databricks refused the connection's token",
            expected_issued: 0,
        },
    ];
    for test_case in &test_cases {
        let (outcome, issued) = run_case(test_case)?;
        assert!(
            outcome.starts_with(test_case.expected_outcome),
            "{}: {outcome}",
            test_case.description
        );
        assert_eq!(
            issued, test_case.expected_issued,
            "{}",
            test_case.description
        );
    }
    Ok(())
}
