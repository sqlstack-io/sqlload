#[path = "tests/test_budget.rs"]
mod budget;
#[path = "tests/helpers.rs"]
mod helpers;
#[path = "tests/test_limit.rs"]
mod limit;
#[path = "tests/test_shared.rs"]
mod shared;
#[cfg(feature = "duckdb")]
#[path = "tests/test_shared_loads.rs"]
mod shared_loads;
#[path = "tests/test_types.rs"]
mod test_types;
#[path = "tests/test_watch.rs"]
mod watch;
