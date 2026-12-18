use crate::project::tests::helpers::clickhouse_dsn_outcome;
use crate::project::tests::test_types::ClickHouseDsnTestCase;

#[test]
fn given_a_clickhouse_dsn_when_parsing_a_connection_then_it_fills_the_keys_the_connection_leaves_out()
 {
    let test_cases = [
        ClickHouseDsnTestCase {
            description: "a dsn alone gives the host, port, user, password and database, percent-decoded",
            connection: "[connections.ch]\nkind = \"clickhouse\"\ndsn = \"clickhouse://loader:p%40ss@ch.example.com:8443/analytics?secure=true\"\n",
            expected_outcome: "ch.example.com 8443 loader p@ss analytics true true",
        },
        ClickHouseDsnTestCase {
            description: "keys the connection sets win, the dsn's password with them when it sets its own",
            connection: "[connections.ch]\nkind = \"clickhouse\"\nhost = \"replica.example.com\"\nuser = \"reader\"\npassword = \"r\"\nverify = true\ndsn = \"clickhouse://loader:secret@ch.example.com:8443/analytics?verify=false\"\n",
            expected_outcome: "replica.example.com 8443 reader r analytics true true",
        },
        ClickHouseDsnTestCase {
            description: "username counts as the connection's user, so the dsn's user isn't taken",
            connection: "[connections.ch]\nkind = \"clickhouse\"\nusername = \"reader\"\ndsn = \"clickhouse://loader@ch.example.com\"\n",
            expected_outcome: "ch.example.com - reader - - false true",
        },
        ClickHouseDsnTestCase {
            description: "the dsn's password isn't sent for another user",
            connection: "[connections.ch]\nkind = \"clickhouse\"\nuser = \"reader\"\ndsn = \"clickhouse://loader:secret@ch.example.com\"\n",
            expected_outcome: "dsn holds a password for its own user, but the connection sets another user",
        },
        ClickHouseDsnTestCase {
            description: "a query key SQLLoad can't read from a dsn is refused by name",
            connection: "[connections.ch]\nkind = \"clickhouse\"\ndsn = \"clickhouse://ch.example.com?compress=lz4\"\n",
            expected_outcome: "dsn sets \"compress\", which SQLLoad doesn't read from a dsn",
        },
        ClickHouseDsnTestCase {
            description: "a timeout that isn't a whole number is refused",
            connection: "[connections.ch]\nkind = \"clickhouse\"\ndsn = \"clickhouse://ch.example.com?connect_timeout=soon\"\n",
            expected_outcome: "dsn sets connect_timeout = \"soon\", which is not a whole number",
        },
        ClickHouseDsnTestCase {
            description: "a TLS port means HTTPS, so the password never goes there in plain text",
            connection: "[connections.ch]\nkind = \"clickhouse\"\ndsn = \"clickhouse://loader:secret@ch.example.com:8443\"\n",
            expected_outcome: "ch.example.com 8443 loader secret - true true",
        },
        ClickHouseDsnTestCase {
            description: "clickhouses means HTTPS on any port",
            connection: "[connections.ch]\nkind = \"clickhouse\"\ndsn = \"clickhouses://ch.example.com:9440\"\n",
            expected_outcome: "ch.example.com 9440 default - - true true",
        },
        ClickHouseDsnTestCase {
            description: "the query's secure = false wins over a TLS port",
            connection: "[connections.ch]\nkind = \"clickhouse\"\ndsn = \"clickhouse://ch.example.com:443?secure=false\"\n",
            expected_outcome: "ch.example.com 443 default - - false true",
        },
        ClickHouseDsnTestCase {
            description: "a scheme ClickHouse dsns don't use is refused",
            connection: "[connections.ch]\nkind = \"clickhouse\"\ndsn = \"https://ch.example.com\"\n",
            expected_outcome: "dsn starts with \"https\"",
        },
        ClickHouseDsnTestCase {
            description: "a dsn that isn't a URL is refused",
            connection: "[connections.ch]\nkind = \"clickhouse\"\nhost = \"ch\"\ndsn = \"not a url\"\n",
            expected_outcome: "dsn is not a URL",
        },
    ];
    for test_case in &test_cases {
        let outcome = clickhouse_dsn_outcome(test_case.connection);
        assert!(
            outcome.contains(test_case.expected_outcome),
            "{}: {outcome}",
            test_case.description
        );
    }
}
