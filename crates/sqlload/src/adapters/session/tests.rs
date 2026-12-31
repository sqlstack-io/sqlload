#[path = "tests/arrow_sources/helpers.rs"]
pub(crate) mod arrow_helpers;
#[path = "tests/test_arrow_session_sources.rs"]
mod arrow_session_sources;
#[cfg(feature = "container-tests")]
#[path = "tests/clickhouse_sinks/helpers.rs"]
pub(crate) mod clickhouse_sink_helpers;
#[cfg(feature = "container-tests")]
#[path = "tests/test_clickhouse_sinks.rs"]
mod clickhouse_sinks;
#[path = "tests/helpers.rs"]
pub(crate) mod helpers;
#[path = "tests/test_session_calls.rs"]
mod session_calls;
#[path = "tests/test_session_loads.rs"]
mod session_loads;
#[path = "tests/test_session_options_schema.rs"]
mod session_options_schema;
#[path = "tests/test_session_parity.rs"]
mod session_parity;
#[path = "tests/test_session_routes.rs"]
mod session_routes;
#[path = "tests/test_session_sources.rs"]
mod session_sources;
#[path = "tests/test_types.rs"]
pub(crate) mod test_types;
