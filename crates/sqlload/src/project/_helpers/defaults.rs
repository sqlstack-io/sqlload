use crate::project::constants::{DEFAULT_CLICKHOUSE_USER, DEFAULT_POSTGRES_PORT};

pub(crate) fn postgres_port() -> crate::postgres_source::models::PostgresPort {
    crate::postgres_source::models::PostgresPort::Number(DEFAULT_POSTGRES_PORT)
}

pub(crate) fn clickhouse_user() -> String {
    DEFAULT_CLICKHOUSE_USER.to_owned()
}

pub(crate) fn yes() -> bool {
    true
}
