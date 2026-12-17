use crate::project::tests::helpers::snowflake_auth_outcome;
use crate::project::tests::test_types::SnowflakeAuthTestCase;

#[test]
fn given_a_snowflake_connections_keys_when_reading_its_sign_in_then_it_follows_the_snowflake_connector()
 {
    let test_cases = [
        SnowflakeAuthTestCase {
            description: "a key file with the connector's passphrase key",
            keys: "private_key_file = \"k.p8\"\nprivate_key_file_pwd = \"pw\"",
            expected_outcome: "KeyPair { private_key_file: Some(\"k.p8\"), private_key: None, passphrase: Some(<redacted>) }",
        },
        SnowflakeAuthTestCase {
            description: "an inline key with its own passphrase key",
            keys: "private_key = \"TUlJ\"\nprivate_key_passphrase = \"pw\"",
            expected_outcome: "KeyPair { private_key_file: None, private_key: Some(<redacted>), passphrase: Some(<redacted>) }",
        },
        SnowflakeAuthTestCase {
            description: "the key file wins over an inline key, with the file's passphrase",
            keys: "private_key_file = \"k.p8\"\nprivate_key = \"TUlJ\"\nprivate_key_passphrase = \"inline-pw\"",
            expected_outcome: "KeyPair { private_key_file: Some(\"k.p8\"), private_key: None, passphrase: None }",
        },
        SnowflakeAuthTestCase {
            description: "a private key means a key pair whatever the authenticator says",
            keys: "authenticator = \"oauth\"\ntoken = \"t\"\nprivate_key = \"TUlJ\"",
            expected_outcome: "KeyPair { private_key_file: None, private_key: Some(<redacted>), passphrase: None }",
        },
        SnowflakeAuthTestCase {
            description: "an OAuth token, with the authenticator in any case",
            keys: "authenticator = \"OAUTH\"\ntoken = \"t\"",
            expected_outcome: "Oauth { token: <redacted> }",
        },
        SnowflakeAuthTestCase {
            description: "client credentials with an identity provider's endpoint and scope",
            keys: "authenticator = \"oauth_client_credentials\"\noauth_client_id = \"c\"\noauth_client_secret = \"s\"\noauth_token_request_url = \"https://idp/t\"\noauth_scope = \"x\"",
            expected_outcome: "OauthClientCredentials { client_id: \"c\", client_secret: <redacted>, token_request_url: Some(\"https://idp/t\"), scope: Some(\"x\") }",
        },
        SnowflakeAuthTestCase {
            description: "an OAuth token authenticator without its token",
            keys: "authenticator = \"oauth\"",
            expected_outcome: "authenticator = \"oauth\" needs token",
        },
        SnowflakeAuthTestCase {
            description: "client credentials without the secret",
            keys: "authenticator = \"oauth_client_credentials\"\noauth_client_id = \"c\"",
            expected_outcome: "needs oauth_client_id and oauth_client_secret",
        },
        SnowflakeAuthTestCase {
            description: "the key-pair authenticator without a key",
            keys: "authenticator = \"snowflake_jwt\"",
            expected_outcome: "needs private_key_file or private_key",
        },
    ];
    for test_case in &test_cases {
        let outcome = snowflake_auth_outcome(test_case.keys);
        assert!(
            outcome.contains(test_case.expected_outcome),
            "{}: {outcome}",
            test_case.description
        );
    }
}
