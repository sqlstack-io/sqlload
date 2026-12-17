use crate::postgres_source::constants::SESSION_OPTIONS;
use crate::project::main::parse_project::parse_project;
use crate::project::main::postgres_address::postgres_address;
use crate::project::tests::helpers::no_libpq_environment;
use crate::project::tests::test_types::{PostgresAddressTestCase, PostgresSessionTestCase};

#[test]
fn given_a_postgres_connection_when_reading_its_address_then_the_database_is_dbname_else_the_users_name()
 {
    let test_cases = [
        PostgresAddressTestCase {
            description: "dbname names the database",
            connection: "[connections.app]\nkind = \"postgres\"\nhost = \"db\"\nuser = \"loader\"\ndbname = \"shop\"\n",
            expected_database: "shop",
        },
        PostgresAddressTestCase {
            description: "without dbname, libpq's default: the user's name",
            connection: "[connections.app]\nkind = \"postgres\"\nhost = \"db\"\nuser = \"loader\"\n",
            expected_database: "loader",
        },
    ];
    for test_case in test_cases {
        let project = parse_project(test_case.connection, &no_libpq_environment)
            .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        let address = postgres_address(&project, "app")
            .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        assert_eq!(
            address.database, test_case.expected_database,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_libpq_session_settings_when_reading_a_postgres_address_then_sessions_use_them_as_libpq_does()
 {
    let test_cases = [
        PostgresSessionTestCase {
            description: "no settings: SQLLoad's name and options, SQLBuild's 30-second timeout, which doesn't reach the socket, and the system's TCP defaults",
            connection: "[connections.app]\nkind = \"postgres\"\nhost = \"db\"\nuser = \"u\"\n",
            expected_application_name: "sqlload",
            expected_connect_timeout_secs: Some(30),
            expected_options: "-c TimeZone=UTC",
            expected_tunes_tcp: false,
            expected_keepalive_tuning: (None, None, None),
        },
        PostgresSessionTestCase {
            description: "the connection's name, and its options before SQLLoad's, which win",
            connection: "[connections.app]\nkind = \"postgres\"\nhost = \"db\"\nuser = \"u\"\napplication_name = \"nightly\"\noptions = \"-c statement_timeout=0\"\n",
            expected_application_name: "nightly",
            expected_connect_timeout_secs: Some(30),
            expected_options: "-c statement_timeout=0 -c TimeZone=UTC",
            expected_tunes_tcp: false,
            expected_keepalive_tuning: (None, None, None),
        },
        PostgresSessionTestCase {
            description: "a 1-second timeout waits 2 seconds, as in libpq",
            connection: "[connections.app]\nkind = \"postgres\"\nhost = \"db\"\nuser = \"u\"\nconnect_timeout = 1\n",
            expected_application_name: "sqlload",
            expected_connect_timeout_secs: Some(2),
            expected_options: "-c TimeZone=UTC",
            expected_tunes_tcp: true,
            expected_keepalive_tuning: (None, None, None),
        },
        PostgresSessionTestCase {
            description: "a timeout the connection sets wins over the default",
            connection: "[connections.app]\nkind = \"postgres\"\nhost = \"db\"\nuser = \"u\"\nconnect_timeout = 90\n",
            expected_application_name: "sqlload",
            expected_connect_timeout_secs: Some(90),
            expected_options: "-c TimeZone=UTC",
            expected_tunes_tcp: true,
            expected_keepalive_tuning: (None, None, None),
        },
        PostgresSessionTestCase {
            description: "through a bastion, an unset timeout gives the tunnel stage SQLBuild's 30 seconds",
            connection: "[connections.app]\nkind = \"postgres\"\nhost = \"db\"\nuser = \"u\"\n[connections.app.ssh]\nhost = \"bastion\"\nuser = \"jump\"\n",
            expected_application_name: "sqlload",
            expected_connect_timeout_secs: Some(30),
            expected_options: "-c TimeZone=UTC",
            expected_tunes_tcp: false,
            expected_keepalive_tuning: (None, None, None),
        },
        PostgresSessionTestCase {
            description: "through a bastion, a timeout the connection sets still applies",
            connection: "[connections.app]\nkind = \"postgres\"\nhost = \"db\"\nuser = \"u\"\nconnect_timeout = 90\n[connections.app.ssh]\nhost = \"bastion\"\nuser = \"jump\"\n",
            expected_application_name: "sqlload",
            expected_connect_timeout_secs: Some(90),
            expected_options: "-c TimeZone=UTC",
            expected_tunes_tcp: true,
            expected_keepalive_tuning: (None, None, None),
        },
        PostgresSessionTestCase {
            description: "a timeout of 0 waits for ever, as in libpq",
            connection: "[connections.app]\nkind = \"postgres\"\nhost = \"db\"\nuser = \"u\"\nconnect_timeout = 0\n",
            expected_application_name: "sqlload",
            expected_connect_timeout_secs: None,
            expected_options: "-c TimeZone=UTC",
            expected_tunes_tcp: true,
            expected_keepalive_tuning: (None, None, None),
        },
        PostgresSessionTestCase {
            description: "keepalive settings tune the TCP connection",
            connection: "[connections.app]\nkind = \"postgres\"\nhost = \"db\"\nuser = \"u\"\nkeepalives_idle = 30\nkeepalives_count = 3\n",
            expected_application_name: "sqlload",
            expected_connect_timeout_secs: Some(30),
            expected_options: "-c TimeZone=UTC",
            expected_tunes_tcp: true,
            expected_keepalive_tuning: (Some(30), None, Some(3)),
        },
        PostgresSessionTestCase {
            description: "a negative timeout waits for ever, as in libpq",
            connection: "[connections.app]\nkind = \"postgres\"\nhost = \"db\"\nuser = \"u\"\nconnect_timeout = -1\n",
            expected_application_name: "sqlload",
            expected_connect_timeout_secs: None,
            expected_options: "-c TimeZone=UTC",
            expected_tunes_tcp: true,
            expected_keepalive_tuning: (None, None, None),
        },
        PostgresSessionTestCase {
            description: "a keepalive setting of 0 leaves the system's default, as in libpq, rather than reaching the socket",
            connection: "[connections.app]\nkind = \"postgres\"\nhost = \"db\"\nuser = \"u\"\nkeepalives_idle = 0\nkeepalives_interval = 10\nkeepalives_count = 0\n",
            expected_application_name: "sqlload",
            expected_connect_timeout_secs: Some(30),
            expected_options: "-c TimeZone=UTC",
            expected_tunes_tcp: true,
            expected_keepalive_tuning: (None, Some(10), None),
        },
    ];
    for test_case in &test_cases {
        let project = parse_project(test_case.connection, &no_libpq_environment)
            .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        let address = postgres_address(&project, "app")
            .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        let session = &address.session;
        assert_eq!(
            session.keepalive_tuning(),
            test_case.expected_keepalive_tuning,
            "{}",
            test_case.description
        );
        assert_eq!(
            session.application_name(),
            test_case.expected_application_name,
            "{}",
            test_case.description
        );
        assert_eq!(
            session.connect_timeout().map(|limit| limit.as_secs()),
            test_case.expected_connect_timeout_secs,
            "{}",
            test_case.description
        );
        assert!(
            session
                .options_before(SESSION_OPTIONS)
                .starts_with(test_case.expected_options),
            "{}",
            test_case.description
        );
        assert!(
            session
                .options_before(SESSION_OPTIONS)
                .ends_with(SESSION_OPTIONS),
            "{}: SQLLoad's options come last",
            test_case.description
        );
        assert_eq!(
            session.tunes_tcp(),
            test_case.expected_tunes_tcp,
            "{}",
            test_case.description
        );
    }
}
