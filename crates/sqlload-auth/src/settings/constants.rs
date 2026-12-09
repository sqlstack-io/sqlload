use crate::settings::models::ParityCase;

/// The host a ClickHouse connection without one reaches, as SQLBuild's does.
pub const DEFAULT_CLICKHOUSE_HOST: &str = "localhost";

/// The user a ClickHouse connection without `user` or `username` signs in as.
pub const DEFAULT_CLICKHOUSE_USER: &str = "default";

/// Every setting each warehouse's connection takes, with the verdict SQLLoad and SQLBuild must both reach.
pub const PARITY_CASES: &[ParityCase] = &[
    ParityCase {
        description: "a host",
        warehouse: "clickhouse",
        settings: "host = \"h\"",
        expected_refusal: None,
    },
    ParityCase {
        description: "no host, so localhost",
        warehouse: "clickhouse",
        settings: "user = \"u\"",
        expected_refusal: None,
    },
    ParityCase {
        description: "HTTPS on a chosen port, with a password",
        warehouse: "clickhouse",
        settings: "host = \"h\"\nport = 9440\nsecure = true\npassword = \"p\"",
        expected_refusal: None,
    },
    ParityCase {
        description: "username for user",
        warehouse: "clickhouse",
        settings: "host = \"h\"\nusername = \"u\"",
        expected_refusal: None,
    },
    ParityCase {
        description: "both user and username",
        warehouse: "clickhouse",
        settings: "host = \"h\"\nuser = \"u\"\nusername = \"v\"",
        expected_refusal: None,
    },
    ParityCase {
        description: "a database",
        warehouse: "clickhouse",
        settings: "host = \"h\"\ndatabase = \"shop\"",
        expected_refusal: Some("SQLLoad doesn't support these ClickHouse settings yet: `database`"),
    },
    ParityCase {
        description: "certificate checks turned off",
        warehouse: "clickhouse",
        settings: "host = \"h\"\nsecure = true\nverify = false",
        expected_refusal: Some("SQLLoad doesn't support these ClickHouse settings yet: `verify`"),
    },
    ParityCase {
        description: "server settings",
        warehouse: "clickhouse",
        settings: "host = \"h\"\nsettings = { max_threads = 4 }",
        expected_refusal: Some("SQLLoad doesn't support these ClickHouse settings yet: `settings`"),
    },
    ParityCase {
        description: "a DSN",
        warehouse: "clickhouse",
        settings: "dsn = \"clickhouse://u:p@h:8123/shop\"",
        expected_refusal: Some("SQLLoad doesn't support these ClickHouse settings yet: `dsn`"),
    },
    ParityCase {
        description: "both timeouts",
        warehouse: "clickhouse",
        settings: "host = \"h\"\nconnect_timeout = 10\nsend_receive_timeout = 300",
        expected_refusal: Some(
            "SQLLoad doesn't support these ClickHouse settings yet: `connect_timeout`, `send_receive_timeout`",
        ),
    },
    ParityCase {
        description: "a key neither product knows",
        warehouse: "clickhouse",
        settings: "host = \"h\"\ncompression = \"lz4\"",
        expected_refusal: Some("unknown field `compression`"),
    },
    ParityCase {
        description: "a database file",
        warehouse: "duckdb",
        settings: "database = \"shop.duckdb\"",
        expected_refusal: None,
    },
    ParityCase {
        description: "an in-memory database",
        warehouse: "duckdb",
        settings: "database = \":memory:\"",
        expected_refusal: None,
    },
    ParityCase {
        description: "no database",
        warehouse: "duckdb",
        settings: "",
        expected_refusal: Some("missing field `database`"),
    },
    ParityCase {
        description: "read-only",
        warehouse: "duckdb",
        settings: "database = \"shop.duckdb\"\nread_only = true",
        expected_refusal: Some("SQLLoad doesn't support these DuckDB settings yet: `read_only`"),
    },
    ParityCase {
        description: "extensions, settings and attached databases",
        warehouse: "duckdb",
        settings: "database = \"shop.duckdb\"\nextensions = [\"httpfs\"]\nsettings = { threads = 4 }\nattach = [{ path = \"inventory.duckdb\", alias = \"inventory\" }]",
        expected_refusal: Some(
            "SQLLoad doesn't support these DuckDB settings yet: `extensions`, `settings`, `attach`",
        ),
    },
    ParityCase {
        description: "the account's default database",
        warehouse: "motherduck",
        settings: "",
        expected_refusal: None,
    },
    ParityCase {
        description: "a database with md:, and a token",
        warehouse: "motherduck",
        settings: "database = \"md:shop\"\ntoken = \"t\"",
        expected_refusal: None,
    },
    ParityCase {
        description: "an empty database",
        warehouse: "motherduck",
        settings: "database = \"\"",
        expected_refusal: None,
    },
    ParityCase {
        description: "extensions, settings and attached databases",
        warehouse: "motherduck",
        settings: "extensions = [\"httpfs\"]\nsettings = { threads = 4 }\nattach = [{ path = \"md:inventory\" }]",
        expected_refusal: Some(
            "SQLLoad doesn't support these MotherDuck settings yet: `extensions`, `settings`, `attach`",
        ),
    },
    ParityCase {
        description: "read-only, which neither product reads",
        warehouse: "motherduck",
        settings: "read_only = true",
        expected_refusal: Some("unknown field `read_only`"),
    },
];
