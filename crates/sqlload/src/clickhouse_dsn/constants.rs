/// The connection kind that takes a `dsn` this domain reads.
pub const CLICKHOUSE_KIND: &str = "clickhouse";

/// The key holding a connection's dsn.
pub const DSN_KEY: &str = "dsn";

/// The key naming the user, and the other name ClickHouse's clients take for it.
pub const USER_KEYS: [&str; 2] = ["user", "username"];

/// The key holding the user's password.
pub const PASSWORD_KEY: &str = "password";

/// The query keys a dsn may set, as connection keys, and whether each is a whole number (else true or false).
pub const QUERY_KEYS: &[(&str, bool)] = &[
    ("secure", false),
    ("verify", false),
    ("connect_timeout", true),
    ("send_receive_timeout", true),
];

/// How a dsn query writes true, as clickhouse-connect reads it.
pub const TRUE_WORDS: [&str; 2] = ["true", "1"];

/// How a dsn query writes false.
pub const FALSE_WORDS: [&str; 2] = ["false", "0"];

/// The dsn scheme for HTTP, which `secure` or a TLS port turns into HTTPS.
pub const PLAIN_SCHEME: &str = "clickhouse";

/// The dsn scheme for HTTPS.
pub const SECURE_SCHEME: &str = "clickhouses";

/// The key turning HTTPS on.
pub const SECURE_KEY: &str = "secure";

/// Ports that mean HTTPS when nothing sets `secure`, as clickhouse-connect reads them.
pub const TLS_PORTS: [u16; 2] = [443, 8443];
