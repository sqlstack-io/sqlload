use std::sync::Arc;

use crate::snowflake_source::main::connect_snowflake_source::connect_snowflake_source;
use sqlload_auth::auth::models::{AuthConfig, Secret, SnowflakeConfig};

fn config(user: &str, auth: AuthConfig) -> SnowflakeConfig {
    SnowflakeConfig {
        account: "acct".to_owned(),
        user: user.to_owned(),
        auth,
        role: None,
        warehouse: None,
        database: "RAW".to_owned(),
        schema: "PUBLIC".to_owned(),
        base_url: Some("http://127.0.0.1:1".to_owned()),
    }
}

#[test]
fn given_tables_read_through_one_connection_when_opening_each_then_a_password_sign_in_shares_one_session()
 {
    let password = || AuthConfig::Password {
        password: Secret("pw".to_owned()),
        passcode: None,
        passcode_in_password: false,
        cache_mfa_token: false,
    };
    let token = || AuthConfig::Pat {
        token: Secret("t".to_owned()),
    };
    for (description, first, second, expected_shared) in [
        (
            "one password connection",
            config("shared-pw", password()),
            config("shared-pw", password()),
            true,
        ),
        (
            "two password users",
            config("pw-a", password()),
            config("pw-b", password()),
            false,
        ),
        (
            "a token, which has its own sessions",
            config("pat", token()),
            config("pat", token()),
            false,
        ),
    ] {
        let first = connect_snowflake_source(first, None).expect("first");
        let second = connect_snowflake_source(second, None).expect("second");
        assert_eq!(
            Arc::ptr_eq(&first.driver, &second.driver),
            expected_shared,
            "{description}"
        );
    }
}
