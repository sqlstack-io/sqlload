use serde_json::{Value, json};

use crate::auth::models::SnowflakeSessionSettings;
use crate::snowflake_session::main::session_parameters::session_parameters;
use crate::snowflake_session::tests::test_types::SessionParametersTestCase;

#[test]
fn given_a_connections_session_parameters_when_a_session_starts_then_sqlloads_own_win() {
    let test_cases = [
        SessionParametersTestCase {
            description: "none of either: an empty set",
            configured: &[],
            own: Value::Null,
            expected_parameters: json!({}),
        },
        SessionParametersTestCase {
            description: "the connection's alone",
            configured: &[("QUERY_TAG", "nightly")],
            own: Value::Null,
            expected_parameters: json!({ "QUERY_TAG": "nightly" }),
        },
        SessionParametersTestCase {
            description: "both, with SQLLoad's TIMEZONE over the connection's",
            configured: &[("QUERY_TAG", "nightly"), ("TIMEZONE", "Europe/London")],
            own: json!({ "TIMEZONE": "UTC", "CLIENT_REQUEST_MFA_TOKEN": true }),
            expected_parameters: json!({ "QUERY_TAG": "nightly", "TIMEZONE": "UTC", "CLIENT_REQUEST_MFA_TOKEN": true }),
        },
    ];
    for test_case in &test_cases {
        let settings = SnowflakeSessionSettings {
            session_parameters: test_case
                .configured
                .iter()
                .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
                .collect(),
            ..SnowflakeSessionSettings::default()
        };
        assert_eq!(
            session_parameters(&settings, test_case.own.clone()),
            test_case.expected_parameters,
            "{}",
            test_case.description
        );
    }
}
