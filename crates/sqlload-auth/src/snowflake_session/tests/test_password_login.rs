use crate::snowflake_session::tests::helpers::{password_bearer_outcome, password_login_outcome};
use crate::snowflake_session::tests::test_types::{PasswordBearerTestCase, PasswordLoginTestCase};

#[test]
fn given_a_password_sign_in_when_a_session_logs_in_then_it_answers_duo_mfa_as_the_snowflake_connector_does()
 {
    let test_cases = [
        PasswordLoginTestCase {
            description: "a password alone, on an account without MFA",
            password: "pw",
            passcode: None,
            passcode_in_password: false,
            cache_mfa_token: false,
            mfa_required: false,
            cached_mfa_token: None,
            runs: 1,
            expected_outcome: "ok",
            expected_logins: &["pw - - - - false"],
            expected_cache: "nothing cached",
        },
        PasswordLoginTestCase {
            description: "a Duo passcode sent with the password",
            password: "pw",
            passcode: Some("123456"),
            passcode_in_password: false,
            cache_mfa_token: false,
            mfa_required: true,
            cached_mfa_token: None,
            runs: 1,
            expected_outcome: "ok",
            expected_logins: &["pw passcode 123456 - - false"],
            expected_cache: "nothing cached",
        },
        PasswordLoginTestCase {
            description: "a passcode at the end of the password",
            password: "pw123456",
            passcode: None,
            passcode_in_password: true,
            cache_mfa_token: false,
            mfa_required: true,
            cached_mfa_token: None,
            runs: 1,
            expected_outcome: "ok",
            expected_logins: &["pw123456 passcode - - - false"],
            expected_cache: "nothing cached",
        },
        PasswordLoginTestCase {
            description: "no passcode waits for the push, then logs in with the approval alone",
            password: "pw",
            passcode: None,
            passcode_in_password: false,
            cache_mfa_token: false,
            mfa_required: true,
            cached_mfa_token: None,
            runs: 1,
            expected_outcome: "ok",
            expected_logins: &[
                "pw - - - - false",
                "pw push - - ctx-push false",
                "- - - - ctx-done false",
            ],
            expected_cache: "nothing cached",
        },
        PasswordLoginTestCase {
            description: "a cached MFA token spares the second run the push",
            password: "pw",
            passcode: None,
            passcode_in_password: false,
            cache_mfa_token: true,
            mfa_required: true,
            cached_mfa_token: None,
            runs: 2,
            expected_outcome: "ok",
            expected_logins: &[
                "pw - - - - true",
                "pw push - - ctx-push true",
                "- - - - ctx-done false",
                "pw - - mfa-1 - true",
            ],
            expected_cache: "token \"mfa-1\" renewal due: false",
        },
        PasswordLoginTestCase {
            description: "a wrong password is refused with Snowflake's reason",
            password: "wrong",
            passcode: None,
            passcode_in_password: false,
            cache_mfa_token: false,
            mfa_required: false,
            cached_mfa_token: None,
            runs: 1,
            expected_outcome: "login failed: \"390100\" Incorrect username or password",
            expected_logins: &["wrong - - - - false"],
            expected_cache: "nothing cached",
        },
        PasswordLoginTestCase {
            description: "a password that must change first is refused, naming the user",
            password: "change",
            passcode: None,
            passcode_in_password: false,
            cache_mfa_token: false,
            mfa_required: false,
            cached_mfa_token: None,
            runs: 1,
            expected_outcome: "Snowflake wants a new password for user loader",
            expected_logins: &["change - - - - false"],
            expected_cache: "nothing cached",
        },
        PasswordLoginTestCase {
            description: "a refused login forgets the MFA token it sent",
            password: "wrong",
            passcode: None,
            passcode_in_password: false,
            cache_mfa_token: true,
            mfa_required: false,
            cached_mfa_token: Some("mfa-stale"),
            runs: 1,
            expected_outcome: "login failed: \"390100\"",
            expected_logins: &["wrong - - mfa-stale - true"],
            expected_cache: "token \"\" renewal due: true",
        },
    ];
    for test_case in &test_cases {
        let (outcome, logins, cache) = password_login_outcome(test_case);
        assert!(
            outcome.contains(test_case.expected_outcome),
            "{}: {outcome}",
            test_case.description
        );
        assert_eq!(
            logins, test_case.expected_logins,
            "{}",
            test_case.description
        );
        assert_eq!(cache, test_case.expected_cache, "{}", test_case.description);
    }
}

#[test]
fn given_a_password_sign_in_when_a_rest_api_asks_for_a_bearer_token_then_it_is_refused_by_name() {
    let test_cases = [PasswordBearerTestCase {
        description: "a password has no bearer token, and its debug output hides it",
        password: "pw-secret",
        expected_outcome: "works only over a driver session",
        expected_password_shown: false,
    }];
    for test_case in &test_cases {
        let (outcome, shown) = password_bearer_outcome(test_case.password);
        assert!(
            outcome.contains(test_case.expected_outcome),
            "{}: {outcome}",
            test_case.description
        );
        assert_eq!(
            shown, test_case.expected_password_shown,
            "{}",
            test_case.description
        );
    }
}
