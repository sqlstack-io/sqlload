//! A MotherDuck connection opens natively, through DuckDB's `motherduck` extension.

use crate::query::_helpers::duckdb::motherduck::connection_string;
use crate::query::_helpers::duckdb::session::connect_motherduck;
use crate::query::errors::QueryError;
use crate::query::tests::test_types::{ConnectionStringTestCase, NativeOpenTestCase};
use sqlload_auth::auth::models::Secret;

#[test]
fn given_a_motherduck_database_when_building_its_connection_then_the_token_is_an_encoded_option() {
    let test_cases = [
        ConnectionStringTestCase {
            description: "the connection's token is percent-encoded after the database's options",
            database: "md:shop?saas_mode=true",
            token: Some("a&b=c"),
            variable: None,
            expected_connection: Ok(("md:shop?saas_mode=true&motherduck_token=a%26b%3Dc", "md:shop")),
        },
        ConnectionStringTestCase {
            description: "without a token, the motherduck_token variable signs in",
            database: "shop",
            token: None,
            variable: Some("from-env"),
            expected_connection: Ok(("md:shop?motherduck_token=from-env", "md:shop")),
        },
        ConnectionStringTestCase {
            description: "without either, it is refused",
            database: "shop",
            token: None,
            variable: None,
            expected_connection: Err(QueryError::Connect(
                "md:shop needs a MotherDuck token: set token on the connection or the motherduck_token variable"
                    .to_owned(),
            )),
        },
        ConnectionStringTestCase {
            description: "a token in the database path is refused",
            database: "md:shop?motherduck_token=x",
            token: None,
            variable: None,
            expected_connection: Err(QueryError::Connect(
                "a motherduck connection's database holds a token; set it in token instead"
                    .to_owned(),
            )),
        },
    ];
    for test_case in test_cases {
        let token = test_case.token.map(|token| Secret(token.to_owned()));
        let built = connection_string(Some(test_case.database), token.as_ref(), |_| {
            test_case.variable.map(str::to_owned)
        });
        assert_eq!(
            built
                .as_ref()
                .map(|(path, shown)| (path.as_str(), shown.as_str())),
            test_case
                .expected_connection
                .as_ref()
                .map(|connection| *connection),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_an_md_path_when_opening_then_duckdb_loads_its_motherduck_extension_natively()
-> Result<(), String> {
    let test_cases = [NativeOpenTestCase {
        description: "DuckDB itself fetches the extension, and the token stays out of the message",
        path: "md:shop?motherduck_token=secret-token",
        shown: "md:shop",
        expected_start: "cannot open md:shop: ",
        expected_mentions: &["motherduck"],
        expected_absent: &["secret-token", "Python"],
    }];
    for test_case in test_cases {
        let extensions = tempfile::tempdir().map_err(|error| error.to_string())?;
        let config = duckdb::Config::default()
            .with(
                "extension_directory",
                extensions.path().display().to_string(),
            )
            .and_then(|config| {
                config.with("autoinstall_extension_repository", "http://127.0.0.1:9")
            })
            .and_then(|config| config.with("custom_extension_repository", "http://127.0.0.1:9"))
            .map_err(|error| error.to_string())?;
        let opened = connect_motherduck(test_case.path, test_case.shown, config);
        let reason = opened
            .err()
            .map(|error| error.to_string())
            .unwrap_or_default();
        assert!(
            reason.starts_with(test_case.expected_start),
            "{}: {reason}",
            test_case.description
        );
        for word in test_case.expected_mentions {
            assert!(reason.contains(word), "{}: {reason}", test_case.description);
        }
        for word in test_case.expected_absent {
            assert!(
                !reason.contains(word),
                "{}: {reason}",
                test_case.description
            );
        }
    }
    Ok(())
}
