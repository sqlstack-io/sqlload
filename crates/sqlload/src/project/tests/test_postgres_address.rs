use crate::postgres_source::constants::SESSION_OPTIONS;
use crate::project::constants::PG_DEFAULT_HOST;
use crate::project::main::parse_project::parse_project;
use crate::project::main::postgres_address::postgres_address;
use crate::project::tests::helpers::{listed_project, no_libpq_environment, shown_servers};
use crate::project::tests::test_types::{
    PostgresAddressTestCase, PostgresServersTestCase, PostgresSessionTestCase,
};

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
            description: "a role follows the connection's options as one escaped option word, before SQLLoad's own",
            connection: "[connections.app]\nkind = \"postgres\"\nhost = \"db\"\nuser = \"u\"\noptions = \"-c statement_timeout=0\"\nrole = 'Load\\ Team'\n",
            expected_application_name: "sqlload",
            expected_connect_timeout_secs: Some(30),
            expected_options: "-c statement_timeout=0 -c role=Load\\\\\\ Team -c TimeZone=UTC",
            expected_tunes_tcp: false,
            expected_keepalive_tuning: (None, None, None),
        },
        PostgresSessionTestCase {
            description: "a tab in a role is escaped too, as the server splits options on any whitespace",
            connection: "[connections.app]\nkind = \"postgres\"\nhost = \"db\"\nuser = \"u\"\nrole = \"a\\tb\"\n",
            expected_application_name: "sqlload",
            expected_connect_timeout_secs: Some(30),
            expected_options: "-c role=a\\\tb -c TimeZone=UTC",
            expected_tunes_tcp: false,
            expected_keepalive_tuning: (None, None, None),
        },
        PostgresSessionTestCase {
            description: "an empty role is unset",
            connection: "[connections.app]\nkind = \"postgres\"\nhost = \"db\"\nuser = \"u\"\nrole = \"\"\n",
            expected_application_name: "sqlload",
            expected_connect_timeout_secs: Some(30),
            expected_options: "-c TimeZone=UTC",
            expected_tunes_tcp: false,
            expected_keepalive_tuning: (None, None, None),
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

#[test]
fn given_listed_servers_when_reading_a_postgres_address_then_hosts_addresses_and_ports_pair_up_as_in_libpq()
 {
    let test_cases = [
        PostgresServersTestCase {
            description: "one port serves every host",
            connection: "host = \"a,b\"\nport = 6000\n",
            environment: &[],
            expected_servers: "a:6000,b:6000",
        },
        PostgresServersTestCase {
            description: "one port per host, an empty entry being 5432",
            connection: "host = \"a,b,c\"\nport = \"6000,,6002\"\n",
            environment: &[],
            expected_servers: "a:6000,b:5432,c:6002",
        },
        PostgresServersTestCase {
            description: "a hostaddr per host, an empty one looking its host up",
            connection: "host = \"a,b\"\nhostaddr = \"10.0.0.1,\"\n",
            environment: &[],
            expected_servers: "a@10.0.0.1:5432,b:5432",
        },
        PostgresServersTestCase {
            description: "hostaddr alone names the servers, with no default socket folder",
            connection: "hostaddr = \"10.0.0.1,10.0.0.2\"\n",
            environment: &[],
            expected_servers: "@10.0.0.1:5432,@10.0.0.2:5432",
        },
        PostgresServersTestCase {
            description: "an entry with neither host nor hostaddr is the default host, as in libpq",
            connection: "host = \"a,\"\nhostaddr = \"10.0.0.1,\"\n",
            environment: &[],
            expected_servers: "a@10.0.0.1:5432,{default}:5432",
        },
        PostgresServersTestCase {
            description: "PGHOST, PGHOSTADDR and a PGPORT list, as libpq reads them",
            connection: "",
            environment: &[
                ("PGHOST", "a,b"),
                ("PGHOSTADDR", "10.0.0.1,10.0.0.2"),
                ("PGPORT", "6000,6001"),
            ],
            expected_servers: "a@10.0.0.1:6000,b@10.0.0.2:6001",
        },
    ];
    for test_case in test_cases {
        let project = listed_project(&test_case);
        let address = postgres_address(&project, "app")
            .unwrap_or_else(|problem| panic!("{}: {problem}", test_case.description));
        assert_eq!(
            shown_servers(&address),
            test_case
                .expected_servers
                .replace("{default}", PG_DEFAULT_HOST),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_mismatched_server_lists_when_reading_a_postgres_address_then_the_problem_is_named() {
    let test_cases = [
        PostgresServersTestCase {
            description: "two ports for three hosts",
            connection: "host = \"a,b,c\"\nport = \"6000,6001\"\n",
            environment: &[],
            expected_servers: "port lists 2 ports for 3 hosts",
        },
        PostgresServersTestCase {
            description: "one hostaddr for two hosts",
            connection: "host = \"a,b\"\nhostaddr = \"10.0.0.1\"\n",
            environment: &[],
            expected_servers: "hostaddr lists 1 addresses for 2 hosts",
        },
        PostgresServersTestCase {
            description: "a host name in hostaddr",
            connection: "host = \"a\"\nhostaddr = \"db.internal\"\n",
            environment: &[],
            expected_servers: "hostaddr \"db.internal\" is not a numeric IP address",
        },
        PostgresServersTestCase {
            description: "a socket folder with a hostaddr, which would need TCP",
            connection: "host = \"/var/run/postgresql\"\nhostaddr = \"10.0.0.1\"\n",
            environment: &[],
            expected_servers: "host /var/run/postgresql is a Unix socket folder, but hostaddr 10.0.0.1 reaches the server over TCP, so the two can't go together; to use the socket, leave its hostaddr entry empty, or to use TCP, set host to the server's name",
        },
        PostgresServersTestCase {
            description: "a port list entry that is no port",
            connection: "host = \"a,b\"\nport = \"6000,x\"\n",
            environment: &[],
            expected_servers: "port \"x\" is not a port number",
        },
    ];
    for test_case in test_cases {
        let project = listed_project(&test_case);
        let problem = postgres_address(&project, "app")
            .map_or_else(|problem| problem, |address| shown_servers(&address));
        assert!(
            problem.contains(test_case.expected_servers),
            "{}: {problem}",
            test_case.description
        );
    }
}
