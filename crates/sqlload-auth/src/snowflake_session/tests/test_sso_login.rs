use crate::auth::_helpers::sso::sso_answer;
use crate::snowflake_session::tests::helpers::sso_login_outcome;
use crate::snowflake_session::tests::test_types::{SsoAnswerTestCase, SsoLoginTestCase};

#[test]
fn given_single_sign_on_when_a_session_logs_in_then_it_signs_in_as_the_snowflake_connector_does() {
    let browser = |description| SsoLoginTestCase {
        description,
        okta_password: None,
        cache_id_token: true,
        cached_id_token: None,
        terminal: true,
        opens_browser: true,
        foreign_okta: false,
        foreign_post_back: false,
        declines_cache: false,
        refuses_role: false,
        bad_sso_url: false,
        runs: 1,
        expected_error: None,
        expected_requests: &[],
        expected_cached: Some("id-1"),
    };
    let okta = |description| SsoLoginTestCase {
        okta_password: Some("pw"),
        cache_id_token: false,
        expected_cached: None,
        ..browser(description)
    };
    let fresh_browser: &[&str] = &[
        "authenticator-request EXTERNALBROWSER",
        "login EXTERNALBROWSER saml-1 proof-1 -",
        "POST /queries/v1/query-request",
    ];
    let test_cases = [
        SsoLoginTestCase {
            runs: 2,
            expected_requests: &[
                "authenticator-request EXTERNALBROWSER",
                "login EXTERNALBROWSER saml-1 proof-1 -",
                "POST /queries/v1/query-request",
                "login ID_TOKEN id-1 - -",
                "POST /queries/v1/query-request",
            ],
            ..browser("the browser once, then the cached ID token")
        },
        SsoLoginTestCase {
            cached_id_token: Some("id-stale"),
            expected_requests: &[
                "login ID_TOKEN id-stale - -",
                "authenticator-request EXTERNALBROWSER",
                "login EXTERNALBROWSER saml-1 proof-1 -",
                "POST /queries/v1/query-request",
            ],
            ..browser("a refused ID token is forgotten and the browser asked instead")
        },
        SsoLoginTestCase {
            cache_id_token: false,
            runs: 2,
            expected_requests: &[
                "authenticator-request EXTERNALBROWSER",
                "login EXTERNALBROWSER saml-1 proof-1 -",
                "POST /queries/v1/query-request",
                "authenticator-request EXTERNALBROWSER",
                "login EXTERNALBROWSER saml-1 proof-1 -",
                "POST /queries/v1/query-request",
            ],
            expected_cached: None,
            ..browser("without the cache every run uses the browser")
        },
        SsoLoginTestCase {
            declines_cache: true,
            runs: 2,
            expected_requests: &[
                "authenticator-request EXTERNALBROWSER",
                "login EXTERNALBROWSER saml-1 proof-1 -",
                "POST /queries/v1/query-request",
                "authenticator-request EXTERNALBROWSER",
                "login EXTERNALBROWSER saml-1 proof-1 -",
                "POST /queries/v1/query-request",
            ],
            expected_cached: None,
            ..browser("declining in the browser to keep the ID token caches nothing")
        },
        SsoLoginTestCase {
            cached_id_token: Some("id-1"),
            refuses_role: true,
            expected_error: Some("login failed: \"390189\""),
            expected_requests: &["login ID_TOKEN id-1 - -"],
            ..browser("a login refused for another reason keeps the good ID token")
        },
        SsoLoginTestCase {
            bad_sso_url: true,
            expected_error: Some("which is not a web address"),
            expected_requests: &["authenticator-request EXTERNALBROWSER"],
            expected_cached: None,
            ..browser("a sign-in address that isn't a web address is never opened")
        },
        SsoLoginTestCase {
            opens_browser: false,
            expected_requests: fresh_browser,
            ..browser("no browser: the person pastes the address it ended on")
        },
        SsoLoginTestCase {
            terminal: false,
            expected_error: Some("signing in in the browser needs a terminal"),
            expected_cached: None,
            ..browser("no terminal and nothing cached fails before asking Snowflake")
        },
        SsoLoginTestCase {
            expected_requests: &[
                "authenticator-request okta",
                "POST /okta/token",
                "GET /okta/sso",
                "login - - - saml",
                "POST /queries/v1/query-request",
            ],
            ..okta("Okta's SAML response for the password")
        },
        SsoLoginTestCase {
            okta_password: Some("wrong"),
            expected_error: Some("refused user loader's password"),
            expected_requests: &["authenticator-request okta", "POST /okta/token"],
            ..okta("a wrong Okta password")
        },
        SsoLoginTestCase {
            foreign_okta: true,
            expected_error: Some("which are not on the authenticator"),
            expected_requests: &["authenticator-request okta"],
            ..okta("the password never goes to a host other than the authenticator's")
        },
        SsoLoginTestCase {
            foreign_post_back: true,
            expected_error: Some("not this Snowflake account"),
            expected_requests: &[
                "authenticator-request okta",
                "POST /okta/token",
                "GET /okta/sso",
            ],
            ..okta("a SAML response addressed to another site is refused")
        },
    ];
    for test_case in &test_cases {
        let (error, requests, cached) = sso_login_outcome(test_case);
        assert_eq!(
            error.is_some(),
            test_case.expected_error.is_some(),
            "{}: {error:?}",
            test_case.description
        );
        assert!(
            error
                .as_deref()
                .unwrap_or_default()
                .contains(test_case.expected_error.unwrap_or_default()),
            "{}: {error:?}",
            test_case.description
        );
        assert_eq!(
            requests, test_case.expected_requests,
            "{}",
            test_case.description
        );
        assert_eq!(
            cached.as_deref(),
            test_case.expected_cached,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_request_to_the_sign_in_listener_when_answering_then_only_the_accounts_token_is_taken() {
    const ACCOUNT: &str = "https://acct.snowflakecomputing.com";
    let test_cases = [
        SsoAnswerTestCase {
            description: "the browser's redirect, which has no origin",
            request: "GET /?token=t1 HTTP/1.1\r\nHost: localhost\r\n\r\n",
            expected_token: Some(("t1", true)),
            expected_status: "HTTP/1.1 200",
            expected_text: "Signed in to Snowflake",
        },
        SsoAnswerTestCase {
            description: "a page on another site can't hand over a token",
            request: "GET /?token=t1 HTTP/1.1\r\nOrigin: https://elsewhere.example.com\r\n\r\n",
            expected_token: None,
            expected_status: "HTTP/1.1 400",
            expected_text: "",
        },
        SsoAnswerTestCase {
            description: "the account's preflight before it posts the token",
            request: "OPTIONS / HTTP/1.1\r\nOrigin: https://acct.snowflakecomputing.com\r\nAccess-Control-Request-Method: POST\r\nAccess-Control-Request-Headers: content-type\r\n\r\n",
            expected_token: None,
            expected_status: "HTTP/1.1 200",
            expected_text: "Access-Control-Allow-Origin: https://acct.snowflakecomputing.com",
        },
        SsoAnswerTestCase {
            description: "the account's page posting the token",
            request: "POST / HTTP/1.1\r\nOrigin: https://acct.snowflakecomputing.com\r\nContent-Type: application/json\r\nContent-Length: 30\r\n\r\n{\"token\":\"t2\",\"consent\":true}",
            expected_token: Some(("t2", true)),
            expected_status: "HTTP/1.1 200",
            expected_text: "{\"consent\":true}",
        },
        SsoAnswerTestCase {
            description: "the account's page posting the token with the person declining to keep it",
            request: "POST / HTTP/1.1\r\nOrigin: https://acct.snowflakecomputing.com\r\nContent-Type: application/json\r\nContent-Length: 31\r\n\r\n{\"token\":\"t3\",\"consent\":false}",
            expected_token: Some(("t3", false)),
            expected_status: "HTTP/1.1 200",
            expected_text: "{\"consent\":false}",
        },
        SsoAnswerTestCase {
            description: "another site posting a token",
            request: "POST / HTTP/1.1\r\nOrigin: https://elsewhere.example.com\r\n\r\n{\"token\":\"t2\"}",
            expected_token: None,
            expected_status: "HTTP/1.1 400",
            expected_text: "",
        },
        SsoAnswerTestCase {
            description: "a request with no token, such as the favicon",
            request: "GET /favicon.ico HTTP/1.1\r\n\r\n",
            expected_token: None,
            expected_status: "HTTP/1.1 400",
            expected_text: "",
        },
    ];
    for test_case in test_cases {
        let (response, token) = sso_answer(test_case.request, ACCOUNT);
        assert_eq!(
            token
                .as_ref()
                .map(|(token, consent)| (token.as_str(), *consent)),
            test_case.expected_token,
            "{}",
            test_case.description
        );
        assert!(
            response.starts_with(test_case.expected_status)
                && response.contains(test_case.expected_text),
            "{}: {response}",
            test_case.description
        );
    }
}
