//! What a TLS session checks of a Postgres server's certificate.

use crate::postgres_tls::models::{Encryption, PostgresTls, SslMode};

/// What a TLS session under `tls` checks of the server's certificate; as in libpq, `require` checks the chain when a root certificate is set.
pub fn certificate_check(tls: &PostgresTls<'_>) -> Encryption {
    match (tls.mode, tls.root_cert) {
        (SslMode::VerifyFull, _) => Encryption::HostChecked,
        (SslMode::VerifyCa, _) | (SslMode::Require, Some(_)) => Encryption::CaChecked,
        _ => Encryption::Unchecked,
    }
}
