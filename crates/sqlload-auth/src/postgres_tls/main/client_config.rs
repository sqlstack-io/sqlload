//! The rustls settings behind a Postgres connection's `sslmode`, `sslrootcert`, `sslcert` and `sslkey`.

use std::sync::Arc;

use rustls::ClientConfig;
use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::ServerCertVerifier;

use crate::postgres_tls::_helpers::pem::{certificates, private_key, trusted_roots};
use crate::postgres_tls::_helpers::verifiers::{AnyHost, Unchecked};
use crate::postgres_tls::main::certificate_check::certificate_check;
use crate::postgres_tls::models::{Encryption, PostgresTls};

/// The client settings for a TLS session under `tls`, or why they cannot be built (an unreadable certificate file, say).
pub fn client_config(tls: &PostgresTls<'_>) -> Result<Arc<ClientConfig>, String> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|error| error.to_string())?;
    let verifier: Arc<dyn ServerCertVerifier> = match certificate_check(tls) {
        Encryption::Unchecked | Encryption::None => Arc::new(Unchecked(provider)),
        check => {
            let roots = Arc::new(trusted_roots(tls.root_cert)?);
            let full = WebPkiServerVerifier::builder_with_provider(roots, provider)
                .build()
                .map_err(|error| error.to_string())?;
            match check {
                Encryption::HostChecked => full,
                _ => Arc::new(AnyHost(full)),
            }
        }
    };
    let builder = builder
        .dangerous()
        .with_custom_certificate_verifier(verifier);
    let config = match (tls.cert, tls.key) {
        (Some(cert), Some(key)) => builder
            .with_client_auth_cert(certificates(cert)?, private_key(key)?)
            .map_err(|error| {
                format!("sslcert and sslkey do not make a client certificate: {error}")
            })?,
        (None, None) => builder.with_no_client_auth(),
        _ => return Err("sslcert and sslkey must be set together".to_owned()),
    };
    Ok(Arc::new(config))
}
