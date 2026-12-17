use crate::snowflake_session::tests::helpers::session_renewal_outcome;
use crate::snowflake_session::tests::test_types::SessionRenewalTestCase;

#[test]
fn given_a_long_lived_session_when_its_token_is_due_or_expires_mid_poll_then_it_renews_without_logging_in_again()
 {
    let test_cases = [SessionRenewalTestCase {
        description: "one login: a due token renews with the master token, and so does one that expires while polling; a result shorter than Snowflake reported is refused",
        steps: &[
            ("FIRST", 0),
            ("DUE", 1000),
            ("SLOW", 0),
            ("COPY", 0),
            ("SHORT", 0),
        ],
        expected_outcome: "FIRST: 1 rows, DUE: 1 rows, SLOW: 1 rows, COPY: 1 rows, SHORT: unexpected response: the result has 1 rows of the 3 Snowflake reported",
        expected_requests: &[
            "/session/v1/login-request ",
            "/queries/v1/query-request session-1",
            "/session/token-request master",
            "/queries/v1/query-request session-2",
            "/queries/v1/query-request session-2",
            "/queries/q/result session-2",
            "/session/token-request master",
            "/queries/q/result session-3",
            "/queries/v1/query-request session-3",
            "/queries/v1/query-request session-3",
        ],
    }];
    for test_case in &test_cases {
        let (outcome, requests) = session_renewal_outcome(test_case);
        assert_eq!(
            outcome, test_case.expected_outcome,
            "{}",
            test_case.description
        );
        assert_eq!(
            requests, test_case.expected_requests,
            "{}",
            test_case.description
        );
    }
}
