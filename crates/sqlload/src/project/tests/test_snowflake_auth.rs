use crate::project::main::config_schema::config_schema;
use crate::project::tests::helpers::{snowflake_auth_outcome, snowflake_auth_outcome_without_user};
use crate::project::tests::test_types::{ExportedAuthenticatorTestCase, SnowflakeAuthTestCase};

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
            description: "a password with no authenticator, as the connector's default",
            keys: "password = \"pw\"",
            expected_outcome: "Password { password: <redacted>, passcode: None, passcode_in_password: false, cache_mfa_token: false }",
        },
        SnowflakeAuthTestCase {
            description: "a Duo passcode with the password",
            keys: "authenticator = \"SNOWFLAKE\"\npassword = \"pw\"\npasscode = \"123456\"",
            expected_outcome: "Password { password: <redacted>, passcode: Some(<redacted>), passcode_in_password: false, cache_mfa_token: false }",
        },
        SnowflakeAuthTestCase {
            description: "MFA with its token cached, as asked",
            keys: "authenticator = \"username_password_mfa\"\npassword = \"pw123456\"\npasscode_in_password = true\nclient_request_mfa_token = true",
            expected_outcome: "Password { password: <redacted>, passcode: None, passcode_in_password: true, cache_mfa_token: true }",
        },
        SnowflakeAuthTestCase {
            description: "MFA caches its token by default on every system, as SQLBuild does",
            keys: "authenticator = \"username_password_mfa\"\npassword = \"pw\"",
            expected_outcome: "Password { password: <redacted>, passcode: None, passcode_in_password: false, cache_mfa_token: true }",
        },
        SnowflakeAuthTestCase {
            description: "MFA token caching turned off",
            keys: "authenticator = \"username_password_mfa\"\npassword = \"pw\"\nclient_request_mfa_token = false",
            expected_outcome: "Password { password: <redacted>, passcode: None, passcode_in_password: false, cache_mfa_token: false }",
        },
        SnowflakeAuthTestCase {
            description: "a private key wins over a password, as in the connector",
            keys: "password = \"pw\"\nprivate_key = \"TUlJ\"",
            expected_outcome: "KeyPair { private_key_file: None, private_key: Some(<redacted>), passphrase: None }",
        },
        SnowflakeAuthTestCase {
            description: "the MFA authenticator without a password",
            keys: "authenticator = \"username_password_mfa\"",
            expected_outcome: "authenticator = \"username_password_mfa\" needs password",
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
            description: "workload identity on AWS, the provider in any case",
            keys: "authenticator = \"WORKLOAD_IDENTITY\"\nworkload_identity_provider = \"aws\"\nworkload_identity_host = \"sts.example.test:8443\"",
            expected_outcome: "WorkloadIdentity { provider: Aws, token: None, entra_resource: None, host: Some(\"sts.example.test:8443\") }",
        },
        SnowflakeAuthTestCase {
            description: "workload identity on Azure, with its Entra resource",
            keys: "authenticator = \"workload_identity\"\nworkload_identity_provider = \"AZURE\"\nworkload_identity_entra_resource = \"api://custom\"",
            expected_outcome: "WorkloadIdentity { provider: Azure, token: None, entra_resource: Some(\"api://custom\"), host: None }",
        },
        SnowflakeAuthTestCase {
            description: "workload identity on GCP",
            keys: "authenticator = \"workload_identity\"\nworkload_identity_provider = \"GCP\"",
            expected_outcome: "WorkloadIdentity { provider: Gcp, token: None, entra_resource: None, host: None }",
        },
        SnowflakeAuthTestCase {
            description: "workload identity with an OIDC token",
            keys: "authenticator = \"workload_identity\"\nworkload_identity_provider = \"OIDC\"\ntoken = \"jwt\"",
            expected_outcome: "WorkloadIdentity { provider: Oidc, token: Some(<redacted>), entra_resource: None, host: None }",
        },
        SnowflakeAuthTestCase {
            description: "workload identity naming no provider",
            keys: "authenticator = \"workload_identity\"",
            expected_outcome: "authenticator = \"workload_identity\" needs workload_identity_provider = \"AWS\", \"GCP\", \"AZURE\" or \"OIDC\", not None",
        },
        SnowflakeAuthTestCase {
            description: "workload identity naming a provider there is none of",
            keys: "authenticator = \"workload_identity\"\nworkload_identity_provider = \"IBM\"",
            expected_outcome: "needs workload_identity_provider = \"AWS\", \"GCP\", \"AZURE\" or \"OIDC\", not Some(\"IBM\")",
        },
        SnowflakeAuthTestCase {
            description: "OIDC workload identity without a token",
            keys: "authenticator = \"workload_identity\"\nworkload_identity_provider = \"OIDC\"\ntoken = \"\"",
            expected_outcome: "workload_identity_provider = \"OIDC\" needs token",
        },
        SnowflakeAuthTestCase {
            description: "an impersonation path, which SQLLoad doesn't take yet, is refused by name",
            keys: "authenticator = \"workload_identity\"\nworkload_identity_provider = \"AWS\"\nworkload_identity_impersonation_path = [\"arn:aws:iam::1:role/r\"]",
            expected_outcome: "workload_identity_impersonation_path",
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

#[test]
fn given_the_authenticators_the_schema_exports_when_signing_in_with_each_then_sqlload_takes_every_one_and_refuses_others()
 {
    let exported: Vec<String> =
        config_schema()["x-connection-values"]["snowflake"]["authenticator"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|value| value.as_str().map(str::to_owned))
            .collect();
    let test_cases = [
        ExportedAuthenticatorTestCase {
            description: "every exported authenticator is one SQLLoad signs in with",
            authenticators: exported.clone(),
            expected_refused: false,
        },
        ExportedAuthenticatorTestCase {
            description: "an exported authenticator written in upper case is the same one, as the connector ignores case",
            authenticators: vec!["PROGRAMMATIC_ACCESS_TOKEN".to_owned()],
            expected_refused: false,
        },
        ExportedAuthenticatorTestCase {
            description: "browser single sign-on is not exported, and is refused",
            authenticators: vec!["externalbrowser".to_owned()],
            expected_refused: true,
        },
    ];
    for test_case in test_cases {
        let refused: Vec<String> = (test_case.authenticators.iter())
            .map(|authenticator| {
                snowflake_auth_outcome(&format!(
                    "authenticator = \"{authenticator}\"\npassword = \"p\"\ntoken = \"t\"\noauth_client_id = \"i\"\noauth_client_secret = \"s\"\noauth_redirect_uri = \"http://localhost:8001\"\nworkload_identity_provider = \"OIDC\""
                ))
            })
            .filter(|outcome| outcome.contains("is not one SQLLoad signs in with yet"))
            .collect();
        assert_eq!(
            (
                refused.len() == test_case.authenticators.len(),
                refused.is_empty()
            ),
            (test_case.expected_refused, !test_case.expected_refused),
            "{}: {refused:?} of {:?}",
            test_case.description,
            test_case.authenticators
        );
    }
    assert_eq!(
        exported.len(),
        8,
        "the eight sign-ins SQLLoad has: {exported:?}"
    );
}

#[test]
fn given_a_snowflake_connection_naming_no_user_when_reading_its_sign_in_then_only_token_oauth_and_workload_identity_sign_ins_take_it()
 {
    let test_cases = [
        SnowflakeAuthTestCase {
            description: "a programmatic access token",
            keys: "authenticator = \"programmatic_access_token\"\ntoken = \"t\"",
            expected_outcome: "Pat { token: <redacted> }",
        },
        SnowflakeAuthTestCase {
            description: "an OAuth token",
            keys: "authenticator = \"oauth\"\ntoken = \"t\"",
            expected_outcome: "Oauth { token: <redacted> }",
        },
        SnowflakeAuthTestCase {
            description: "OAuth client credentials",
            keys: "authenticator = \"oauth_client_credentials\"\noauth_client_id = \"c\"\noauth_client_secret = \"s\"",
            expected_outcome: "OauthClientCredentials {",
        },
        SnowflakeAuthTestCase {
            description: "an OAuth authorization code",
            keys: "authenticator = \"oauth_authorization_code\"",
            expected_outcome: "OauthAuthorizationCode {",
        },
        SnowflakeAuthTestCase {
            description: "workload identity, whose service user Snowflake finds from the attested identity",
            keys: "authenticator = \"workload_identity\"\nworkload_identity_provider = \"AWS\"",
            expected_outcome: "WorkloadIdentity {",
        },
        SnowflakeAuthTestCase {
            description: "a password needs the user it belongs to",
            keys: "password = \"p\"",
            expected_outcome: "this sign-in needs user; only a token, OAuth or workload identity sign-in may leave it out",
        },
        SnowflakeAuthTestCase {
            description: "a key pair needs the user its public key is registered on",
            keys: "private_key_file = \"k.p8\"",
            expected_outcome: "this sign-in needs user",
        },
    ];
    for test_case in &test_cases {
        let outcome = snowflake_auth_outcome_without_user(test_case.keys);
        assert!(
            outcome.contains(test_case.expected_outcome),
            "{}: {outcome}",
            test_case.description
        );
    }
}
