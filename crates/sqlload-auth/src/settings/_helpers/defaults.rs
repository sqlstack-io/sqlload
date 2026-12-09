use crate::settings::constants::DEFAULT_CLICKHOUSE_HOST;

pub(crate) fn clickhouse_host() -> String {
    DEFAULT_CLICKHOUSE_HOST.to_owned()
}
