use crate::project::tests::helpers::snowflake_settings_outcome;
use crate::project::tests::test_types::SnowflakeSettingsTestCase;

#[test]
fn given_snowflake_session_settings_when_parsing_a_connection_then_sessions_take_the_ones_their_route_allows()
 {
    let test_cases = [
        SnowflakeSettingsTestCase {
            description: "no settings: no parameters, the default timeouts",
            connection: "[connections.sf]\nkind = \"snowflake\"\naccount = \"a\"\nuser = \"u\"\nprivate_key_file = \"k.p8\"\n",
            expected_outcome: " - -",
        },
        SnowflakeSettingsTestCase {
            description: "a query tag, a number and a flag, by upper-case name, with both timeouts",
            connection: "[connections.sf]\nkind = \"snowflake\"\naccount = \"a\"\nuser = \"u\"\nprivate_key_file = \"k.p8\"\nsession_parameters = { query_tag = \"nightly\", CLIENT_RESULT_CHUNK_SIZE = 48, use_cached_result = false }\nlogin_timeout = 30\nnetwork_timeout = 90\n",
            expected_outcome: "CLIENT_RESULT_CHUNK_SIZE=48,QUERY_TAG=nightly,USE_CACHED_RESULT=false 30 90",
        },
        SnowflakeSettingsTestCase {
            description: "a parameter SQLLoad sets itself is refused, as its results must keep their form",
            connection: "[connections.sf]\nkind = \"snowflake\"\naccount = \"a\"\nuser = \"u\"\nprivate_key_file = \"k.p8\"\nsession_parameters = { timezone = \"Europe/London\" }\n",
            expected_outcome: "session_parameters.timezone is one SQLLoad sets itself",
        },
        SnowflakeSettingsTestCase {
            description: "a parameter Snowflake's SQL API refuses is refused for a bearer sign-in, naming those it takes",
            connection: "[connections.sf]\nkind = \"snowflake\"\naccount = \"a\"\nuser = \"u\"\nprivate_key_file = \"k.p8\"\nsession_parameters = { STATEMENT_TIMEOUT_IN_SECONDS = 60 }\n",
            expected_outcome: "session_parameters.STATEMENT_TIMEOUT_IN_SECONDS can't be set through Snowflake's SQL API",
        },
        SnowflakeSettingsTestCase {
            description: "a password session takes any parameter, as the driver protocol does",
            connection: "[connections.sf]\nkind = \"snowflake\"\naccount = \"a\"\nuser = \"u\"\npassword = \"p\"\ndatabase = \"D\"\nsession_parameters = { STATEMENT_TIMEOUT_IN_SECONDS = 60 }\n",
            expected_outcome: "STATEMENT_TIMEOUT_IN_SECONDS=60 - -",
        },
        SnowflakeSettingsTestCase {
            description: "a table is not a parameter value",
            connection: "[connections.sf]\nkind = \"snowflake\"\naccount = \"a\"\nuser = \"u\"\npassword = \"p\"\ndatabase = \"D\"\nsession_parameters = { QUERY_TAG = { a = 1 } }\n",
            expected_outcome: "session_parameters.QUERY_TAG must be text, a number or true or false",
        },
    ];
    for test_case in &test_cases {
        let outcome = snowflake_settings_outcome(test_case.connection);
        assert!(
            outcome.contains(test_case.expected_outcome),
            "{}: {outcome}",
            test_case.description
        );
    }
}
