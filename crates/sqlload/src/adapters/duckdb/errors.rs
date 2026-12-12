/// Why a DuckDB operation failed.
#[derive(Debug, thiserror::Error)]
pub enum DuckDbError {
    #[cfg(feature = "duckdb")]
    #[error("DuckDB: {0}")]
    Engine(#[from] duckdb::Error),
    #[error("{0}")]
    Caller(String),
    #[error("MotherDuck: {0}")]
    MotherDuck(String),
    #[error("MotherDuck: {0}")]
    Bridge(#[from] crate::adapters::motherduck_bridge::errors::BridgeError),
    #[error("DuckDB task failed: {0}")]
    Task(String),
}
