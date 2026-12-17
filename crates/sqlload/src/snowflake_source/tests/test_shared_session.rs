use crate::snowflake_source::tests::helpers::shares_session;
use crate::snowflake_source::tests::test_types::SharedSessionTestCase;

#[test]
fn given_tables_read_through_one_connection_when_opening_each_then_a_password_sign_in_shares_one_session()
 {
    let test_cases = [
        SharedSessionTestCase {
            description: "one password connection",
            first: ("shared-pw", true),
            second: ("shared-pw", true),
            expected_shared: true,
        },
        SharedSessionTestCase {
            description: "two password users",
            first: ("pw-a", true),
            second: ("pw-b", true),
            expected_shared: false,
        },
        SharedSessionTestCase {
            description: "a token, which has its own sessions",
            first: ("pat", false),
            second: ("pat", false),
            expected_shared: false,
        },
    ];
    for test_case in &test_cases {
        assert_eq!(
            shares_session(test_case),
            test_case.expected_shared,
            "{}",
            test_case.description
        );
    }
}
