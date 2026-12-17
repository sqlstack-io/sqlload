//! The pooled HTTP client, for a connection that sets how it connects.

use crate::http::_helpers::pooled_client::pooled_client;
use crate::http::errors::ApiError;
use crate::http::models::{ConnectionCounter, HttpSettings};

/// [`build_http_client`](crate::http::main::http_client::build_http_client), opening connections and checking TLS servers as `settings` say.
pub fn build_http_client_with(
    counter: &ConnectionCounter,
    settings: &HttpSettings,
) -> Result<reqwest::Client, ApiError> {
    pooled_client(counter, settings)
}
