//! The pooled HTTP client, for a connection that sets how long opening a connection may take.

use std::time::Duration;

use crate::http::_helpers::pooled_client::pooled_client;
use crate::http::errors::ApiError;
use crate::http::models::ConnectionCounter;

/// [`build_http_client`](crate::http::main::http_client::build_http_client), whose new connections may take `connect_timeout` to open.
pub fn build_http_client_with_connect_timeout(
    counter: &ConnectionCounter,
    connect_timeout: Duration,
) -> Result<reqwest::Client, ApiError> {
    pooled_client(counter, connect_timeout)
}
