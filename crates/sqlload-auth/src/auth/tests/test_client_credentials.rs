use crate::auth::_helpers::client_credentials::checked_token_url;
use crate::auth::tests::helpers::{client_credentials_outcome, oauth_token_outcome};
use crate::auth::tests::test_types::{
    ClientCredentialsTestCase, OauthTokenTestCase, TokenUrlTestCase,
};

#[test]
fn given_oauth_client_credentials_when_a_token_is_needed_then_one_is_fetched_kept_while_fresh_and_renewed()
-> Result<(), String> {
    let test_cases = [
        ClientCredentialsTestCase {
            description: "Snowflake's token endpoint, asking for the connection's role, once while the token is fresh",
            client_secret: "secret",
            role: Some("LOADER"),
            token_path: None,
            scope: None,
            expires_in: 600,
            expected_outcome: "cc-1 OAUTH, cc-1 OAUTH",
            expected_requests: &[(
                "/oauth/token-request",
                "grant_type=client_credentials&scope=session%3Arole%3ALOADER",
            )],
        },
        ClientCredentialsTestCase {
            description: "an identity provider's endpoint and scope, with no role to ask for",
            client_secret: "secret",
            role: None,
            token_path: Some("/idp/v1/token"),
            scope: Some("api://snowflake/session:role-any"),
            expires_in: 600,
            expected_outcome: "cc-1 OAUTH, cc-1 OAUTH",
            expected_requests: &[(
                "/idp/v1/token",
                "grant_type=client_credentials&scope=api%3A%2F%2Fsnowflake%2Fsession%3Arole-any",
            )],
        },
        ClientCredentialsTestCase {
            description: "an empty scope asks for the connection's role, as the connector does",
            client_secret: "secret",
            role: Some("LOADER"),
            token_path: None,
            scope: Some(""),
            expires_in: 600,
            expected_outcome: "cc-1 OAUTH, cc-1 OAUTH",
            expected_requests: &[(
                "/oauth/token-request",
                "grant_type=client_credentials&scope=session%3Arole%3ALOADER",
            )],
        },
        ClientCredentialsTestCase {
            description: "a token that is already due is fetched again",
            client_secret: "secret",
            role: None,
            token_path: None,
            scope: None,
            expires_in: 0,
            expected_outcome: "cc-1 OAUTH, cc-2 OAUTH",
            expected_requests: &[
                ("/oauth/token-request", "grant_type=client_credentials"),
                ("/oauth/token-request", "grant_type=client_credentials"),
            ],
        },
        ClientCredentialsTestCase {
            description: "a refused secret names the endpoint, the client and the reason",
            client_secret: "wrong",
            role: None,
            token_path: None,
            scope: None,
            expires_in: 600,
            expected_outcome: "refused client client: invalid_client bad secret",
            expected_requests: &[("/oauth/token-request", "grant_type=client_credentials")],
        },
    ];
    for test_case in &test_cases {
        let (outcome, seen) = client_credentials_outcome(test_case)?;
        assert!(
            outcome.contains(test_case.expected_outcome),
            "{}: {outcome}",
            test_case.description
        );
        let expected: Vec<(String, String)> = test_case
            .expected_requests
            .iter()
            .map(|(path, form)| ((*path).to_owned(), (*form).to_owned()))
            .collect();
        assert_eq!(seen, expected, "{}", test_case.description);
    }
    Ok(())
}

#[test]
fn given_an_oauth_token_obtained_elsewhere_when_signing_in_then_snowflake_gets_it_as_an_oauth_token()
-> Result<(), String> {
    let test_cases = [OauthTokenTestCase {
        description: "the token goes as is, as an OAuth bearer and login token",
        token: "idp-token",
        expected_outcome: "idp-token OAUTH / {\"AUTHENTICATOR\":\"OAUTH\",\"TOKEN\":\"idp-token\"} / an OAuth access token",
    }];
    for test_case in &test_cases {
        let outcome = oauth_token_outcome(test_case.token)?;
        assert_eq!(
            outcome, test_case.expected_outcome,
            "{}",
            test_case.description
        );
    }
    Ok(())
}

#[test]
fn given_a_token_endpoint_when_checking_it_then_a_client_secret_goes_only_over_https_or_to_this_machine()
 {
    let test_cases = [
        TokenUrlTestCase {
            description: "an identity provider over https",
            url: "https://idp.example.com/oauth2/token",
            expected_outcome: "https://idp.example.com/oauth2/token",
        },
        TokenUrlTestCase {
            description: "an identity provider over plain http is refused",
            url: "http://idp.example.com/oauth2/token",
            expected_outcome: "refused: the OAuth token endpoint http://idp.example.com/oauth2/token must be https",
        },
        TokenUrlTestCase {
            description: "a local endpoint over http, such as a test's",
            url: "http://127.0.0.1:8080/token",
            expected_outcome: "http://127.0.0.1:8080/token",
        },
        TokenUrlTestCase {
            description: "localhost over http",
            url: "http://localhost:8080/token",
            expected_outcome: "http://localhost:8080/token",
        },
        TokenUrlTestCase {
            description: "the IPv6 loopback over http",
            url: "http://[::1]:8080/token",
            expected_outcome: "http://[::1]:8080/token",
        },
        TokenUrlTestCase {
            description: "a host merely named like localhost is refused",
            url: "http://localhost.example.com/token",
            expected_outcome: "refused: the OAuth token endpoint http://localhost.example.com/token must be https",
        },
        TokenUrlTestCase {
            description: "text that is no address is refused",
            url: "idp/token",
            expected_outcome: "refused: the OAuth token endpoint \"idp/token\" is not a web address",
        },
    ];
    for test_case in &test_cases {
        let outcome = checked_token_url(test_case.url.to_owned())
            .map_err(|error| format!("refused: {error}"))
            .unwrap_or_else(|error| error);
        assert!(
            outcome.starts_with(test_case.expected_outcome),
            "{}: {outcome}",
            test_case.description
        );
    }
}
