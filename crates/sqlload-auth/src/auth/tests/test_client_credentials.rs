use std::sync::{Arc, Mutex};

use crate::auth::constants::OAUTH;
use crate::auth::models::{AuthConfig, Authenticator, Secret, SnowflakeConfig};
use crate::auth::tests::helpers::{block_on, start_fake_client_credentials};
use crate::auth::tests::test_types::{ClientCredentialsTestCase, FakeClientCredentials};

fn config(base: &str, auth: AuthConfig, role: Option<&str>) -> SnowflakeConfig {
    SnowflakeConfig {
        account: "acct".to_owned(),
        user: "loader".to_owned(),
        auth,
        role: role.map(str::to_owned),
        warehouse: None,
        database: "RAW".to_owned(),
        schema: "PUBLIC".to_owned(),
        base_url: Some(base.to_owned()),
    }
}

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
            expected_tokens: Ok(["cc-1", "cc-1"]),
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
            expected_tokens: Ok(["cc-1", "cc-1"]),
            expected_requests: &[(
                "/idp/v1/token",
                "grant_type=client_credentials&scope=api%3A%2F%2Fsnowflake%2Fsession%3Arole-any",
            )],
        },
        ClientCredentialsTestCase {
            description: "a token that is already due is fetched again",
            client_secret: "secret",
            role: None,
            token_path: None,
            scope: None,
            expires_in: 0,
            expected_tokens: Ok(["cc-1", "cc-2"]),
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
            expected_tokens: Err("refused client client: invalid_client bad secret"),
            expected_requests: &[("/oauth/token-request", "grant_type=client_credentials")],
        },
    ];
    for test_case in test_cases {
        let fake = Arc::new(Mutex::new(FakeClientCredentials {
            expires_in: test_case.expires_in,
            ..FakeClientCredentials::default()
        }));
        let tokens: Result<Vec<String>, String> = block_on(async {
            let base = start_fake_client_credentials(fake.clone()).await?;
            let auth = AuthConfig::OauthClientCredentials {
                client_id: "client".to_owned(),
                client_secret: Secret(test_case.client_secret.to_owned()),
                token_request_url: test_case.token_path.map(|path| format!("{base}{path}")),
                scope: test_case.scope.map(str::to_owned),
            };
            let authenticator = Authenticator::from_config(&config(&base, auth, test_case.role))
                .map_err(|error| error.to_string())?;
            let mut tokens = Vec::new();
            for _ in 0..2 {
                match authenticator.bearer().await {
                    Ok(bearer) => {
                        assert_eq!(bearer.token_type, OAUTH, "{}", test_case.description);
                        tokens.push(bearer.token);
                    }
                    Err(error) => return Ok(vec![format!("error: {error}")]),
                }
            }
            Ok(tokens)
        });
        let tokens = tokens?;
        match test_case.expected_tokens {
            Ok(expected) => assert_eq!(tokens, expected, "{}", test_case.description),
            Err(text) => assert!(
                tokens.len() == 1 && tokens[0].contains(text),
                "{}: {tokens:?}",
                test_case.description
            ),
        }
        let seen: Vec<(String, String)> = fake
            .lock()
            .map_err(|error| error.to_string())?
            .requests
            .iter()
            .map(|(path, _, form)| (path.clone(), form.clone()))
            .collect();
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
    let auth = AuthConfig::Oauth {
        token: Secret("idp-token".to_owned()),
    };
    let authenticator = Authenticator::from_config(&config("http://127.0.0.1:1", auth, None))
        .map_err(|error| error.to_string())?;
    let (bearer, login) = block_on(async {
        Ok((
            authenticator
                .bearer()
                .await
                .map_err(|error| error.to_string())?,
            authenticator
                .login_fields(&serde_json::Map::new())
                .await
                .map_err(|error| error.to_string())?,
        ))
    })?;
    assert_eq!(
        (bearer.token.as_str(), bearer.token_type),
        ("idp-token", OAUTH)
    );
    assert_eq!(
        serde_json::Value::Object(login),
        serde_json::json!({"AUTHENTICATOR": OAUTH, "TOKEN": "idp-token"})
    );
    assert_eq!(authenticator.describe(), "an OAuth access token");
    Ok(())
}
