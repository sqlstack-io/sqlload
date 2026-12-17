//! The one pooled HTTP client every endpoint shares.

use crate::http::_helpers::pooled_client::pooled_client;
use crate::http::constants::DEFAULT_CONNECT_TIMEOUT;
use crate::http::errors::ApiError;
use crate::http::models::ConnectionCounter;

/// A pooled HTTP/2-capable client whose new connections are counted in `counter`.
pub fn build_http_client(counter: &ConnectionCounter) -> Result<reqwest::Client, ApiError> {
    pooled_client(counter, DEFAULT_CONNECT_TIMEOUT)
}
