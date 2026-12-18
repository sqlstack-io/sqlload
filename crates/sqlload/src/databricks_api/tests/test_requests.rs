use sqlload_auth::http::errors::ApiError;

use crate::databricks_api::_helpers::requests::refused_token;
use crate::databricks_api::tests::test_types::RefusedTokenTestCase;

#[test]
fn given_a_refused_request_when_telling_why_then_only_a_refused_token_is_taken_for_one() {
    let test_cases = [
        RefusedTokenTestCase {
            description: "an expired token gets 401",
            status: 401,
            message: "",
            expected_refused: true,
        },
        RefusedTokenTestCase {
            description: "a revoked or mistyped personal access token gets 403, as Databricks answered one live",
            status: 403,
            message: "Invalid access token. [ReqId: 94630d98-d9cb-41e9-a5f8-c637f0cff4d1]",
            expected_refused: true,
        },
        RefusedTokenTestCase {
            description: "a missing permission is a 403 too, and no new token helps",
            status: 403,
            message: "User does not have USE CATALOG on Catalog 'main'.",
            expected_refused: false,
        },
        RefusedTokenTestCase {
            description: "a server error is not about the token",
            status: 500,
            message: "Invalid access token",
            expected_refused: false,
        },
    ];
    for test_case in test_cases {
        let error = ApiError::Status {
            status: test_case.status,
            code: String::new(),
            message: test_case.message.to_owned(),
        };
        assert_eq!(
            refused_token(&error),
            test_case.expected_refused,
            "{}",
            test_case.description
        );
    }
}
