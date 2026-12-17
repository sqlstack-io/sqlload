//! The pooled HTTP client the public builders configure.

use std::time::Duration;

use crate::http::_helpers::counting::CountingLayer;
use crate::http::errors::ApiError;
use crate::http::main::install_tls_provider::install_tls_provider;
use crate::http::models::ConnectionCounter;

/// A pooled HTTP/2-capable client whose new connections are counted in `counter` and may take `connect_timeout` to open.
pub(crate) fn pooled_client(
    counter: &ConnectionCounter,
    connect_timeout: Duration,
) -> Result<reqwest::Client, ApiError> {
    install_tls_provider();
    reqwest::Client::builder()
        .connector_layer(CountingLayer(counter.clone()))
        .pool_idle_timeout(Duration::from_secs(90))
        .pool_max_idle_per_host(16)
        .tcp_keepalive(Duration::from_secs(30))
        .connect_timeout(connect_timeout)
        .timeout(Duration::from_secs(300))
        .user_agent(concat!("sqlload/", env!("CARGO_PKG_VERSION")))
        .build()
        .map_err(ApiError::from)
}
