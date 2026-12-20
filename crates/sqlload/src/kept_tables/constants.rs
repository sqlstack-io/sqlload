/// How long adding columns to a Postgres table SQLLoad didn't create waits for the table's lock before the load fails.
pub const ALTER_LOCK_TIMEOUT: &str = "5s";
