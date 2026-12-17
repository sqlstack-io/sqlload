//! Opening a Snowflake driver-protocol session.

use std::sync::Arc;

use crate::auth::models::{Authenticator, SnowflakeConfig};
use crate::snowflake_session::models::DriverSession;

/// A session on `destination`, signed in through `auth` when its first statement runs.
pub fn driver_session(
    http: reqwest::Client,
    auth: Arc<Authenticator>,
    destination: &SnowflakeConfig,
) -> DriverSession {
    DriverSession::new(http, auth, destination)
}
