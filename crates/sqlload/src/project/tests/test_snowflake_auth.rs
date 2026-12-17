use sqlload_auth::auth::models::{AuthConfig, Secret};

use crate::project::main::snowflake_auth::snowflake_auth;
use crate::project::models::ConnectionConfig;
use crate::project::tests::test_types::SnowflakeAuthTestCase;

/// `auth` with its secrets shown, for comparing.
fn summary(auth: &AuthConfig) -> String {
    let shown = |secret: &Option<Secret>| secret.as_ref().map(|secret| secret.expose().to_owned());
    match auth {
        AuthConfig::Pat { token } => format!("pat {}", token.expose()),
        AuthConfig::Oauth { token } => format!("oauth {}", token.expose()),
        AuthConfig::KeyPair {
            private_key_file,
            private_key,
            passphrase,
        } => format!(
            "key pair {private_key_file:?} {:?} {:?}",
            shown(private_key),
            shown(passphrase)
        ),
        AuthConfig::OauthClientCredentials {
            client_id,
            client_secret,
            token_request_url,
            scope,
        } => format!(
            "client credentials {client_id} {} {token_request_url:?} {scope:?}",
            client_secret.expose()
        ),
        AuthConfig::Password {
            password,
            passcode,
            passcode_in_password,
            cache_mfa_token,
        } => format!(
            "password {} {:?} {passcode_in_password} {cache_mfa_token}",
            password.expose(),
            shown(passcode)
        ),
        AuthConfig::ExternalBrowser { cache_id_token } => format!("browser {cache_id_token}"),
        AuthConfig::Okta { url, password } => format!("okta {url} {}", password.expose()),
        AuthConfig::OauthAuthorizationCode { client_id, .. } => {
            format!("authorization code {client_id:?}")
        }
    }
}

#[test]
fn given_a_snowflake_connections_keys_when_reading_its_sign_in_then_it_follows_the_snowflake_connector()
 {
    let test_cases = [
        SnowflakeAuthTestCase {
            description: "a key file with the connector's passphrase key",
            keys: "private_key_file = \"k.p8\"\nprivate_key_file_pwd = \"pw\"",
            expected: Ok("key pair Some(\"k.p8\") None Some(\"pw\")"),
        },
        SnowflakeAuthTestCase {
            description: "an inline key with its own passphrase key",
            keys: "private_key = \"TUlJ\"\nprivate_key_passphrase = \"pw\"",
            expected: Ok("key pair None Some(\"TUlJ\") Some(\"pw\")"),
        },
        SnowflakeAuthTestCase {
            description: "the key file wins over an inline key, with the file's passphrase",
            keys: "private_key_file = \"k.p8\"\nprivate_key = \"TUlJ\"\nprivate_key_passphrase = \"inline-pw\"",
            expected: Ok("key pair Some(\"k.p8\") None None"),
        },
        SnowflakeAuthTestCase {
            description: "a private key means a key pair whatever the authenticator says",
            keys: "authenticator = \"oauth\"\ntoken = \"t\"\nprivate_key = \"TUlJ\"",
            expected: Ok("key pair None Some(\"TUlJ\") None"),
        },
        SnowflakeAuthTestCase {
            description: "an OAuth token, with the authenticator in any case",
            keys: "authenticator = \"OAUTH\"\ntoken = \"t\"",
            expected: Ok("oauth t"),
        },
        SnowflakeAuthTestCase {
            description: "client credentials with an identity provider's endpoint and scope",
            keys: "authenticator = \"oauth_client_credentials\"\noauth_client_id = \"c\"\noauth_client_secret = \"s\"\noauth_token_request_url = \"https://idp/t\"\noauth_scope = \"x\"",
            expected: Ok("client credentials c s Some(\"https://idp/t\") Some(\"x\")"),
        },
        SnowflakeAuthTestCase {
            description: "a password with no authenticator, as the connector's default",
            keys: "password = \"pw\"",
            expected: Ok("password pw None false false"),
        },
        SnowflakeAuthTestCase {
            description: "a Duo passcode with the password",
            keys: "authenticator = \"SNOWFLAKE\"\npassword = \"pw\"\npasscode = \"123456\"",
            expected: Ok("password pw Some(\"123456\") false false"),
        },
        SnowflakeAuthTestCase {
            description: "MFA with its token cached, as asked",
            keys: "authenticator = \"username_password_mfa\"\npassword = \"pw123456\"\npasscode_in_password = true\nclient_request_mfa_token = true",
            expected: Ok("password pw123456 None true true"),
        },
        SnowflakeAuthTestCase {
            description: "MFA caches its token by default on every system, as SQLBuild does",
            keys: "authenticator = \"username_password_mfa\"\npassword = \"pw\"",
            expected: Ok("password pw None false true"),
        },
        SnowflakeAuthTestCase {
            description: "MFA token caching turned off",
            keys: "authenticator = \"username_password_mfa\"\npassword = \"pw\"\nclient_request_mfa_token = false",
            expected: Ok("password pw None false false"),
        },
        SnowflakeAuthTestCase {
            description: "a private key wins over a password, as in the connector",
            keys: "password = \"pw\"\nprivate_key = \"TUlJ\"",
            expected: Ok("key pair None Some(\"TUlJ\") None"),
        },
        SnowflakeAuthTestCase {
            description: "browser single sign-on caches its ID token by default, as SQLBuild does",
            keys: "authenticator = \"externalbrowser\"",
            expected: Ok("browser true"),
        },
        SnowflakeAuthTestCase {
            description: "browser single sign-on with ID token caching turned off",
            keys: "authenticator = \"EXTERNALBROWSER\"\nclient_store_temporary_credential = false",
            expected: Ok("browser false"),
        },
        SnowflakeAuthTestCase {
            description: "native Okta keeps the address as written, with the password",
            keys: "authenticator = \"https://Acme.okta.com\"\npassword = \"pw\"",
            expected: Ok("okta https://Acme.okta.com pw"),
        },
        SnowflakeAuthTestCase {
            description: "native Okta without a password",
            keys: "authenticator = \"https://acme.okta.com\"",
            expected: Err("an Okta authenticator needs password"),
        },
        SnowflakeAuthTestCase {
            description: "the MFA authenticator without a password",
            keys: "authenticator = \"username_password_mfa\"",
            expected: Err("authenticator = \"username_password_mfa\" needs password"),
        },
        SnowflakeAuthTestCase {
            description: "an OAuth token authenticator without its token",
            keys: "authenticator = \"oauth\"",
            expected: Err("authenticator = \"oauth\" needs token"),
        },
        SnowflakeAuthTestCase {
            description: "client credentials without the secret",
            keys: "authenticator = \"oauth_client_credentials\"\noauth_client_id = \"c\"",
            expected: Err("needs oauth_client_id and oauth_client_secret"),
        },
        SnowflakeAuthTestCase {
            description: "the key-pair authenticator without a key",
            keys: "authenticator = \"snowflake_jwt\"",
            expected: Err("needs private_key_file or private_key"),
        },
    ];
    for test_case in test_cases {
        let text = format!(
            "kind = \"snowflake\"\naccount = \"a\"\nuser = \"u\"\n{}\n",
            test_case.keys
        );
        let connection: ConnectionConfig = toml::from_str(&text)
            .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        match (snowflake_auth(&connection), test_case.expected) {
            (Ok(auth), Ok(expected)) => {
                assert_eq!(summary(&auth), expected, "{}", test_case.description);
            }
            (Err(error), Err(expected)) => {
                assert!(
                    error.contains(expected),
                    "{}: {error}",
                    test_case.description
                );
            }
            (found, _) => panic!(
                "{}: {:?}",
                test_case.description,
                found.map(|auth| summary(&auth))
            ),
        }
    }
}
