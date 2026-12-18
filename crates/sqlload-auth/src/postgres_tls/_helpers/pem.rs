//! Certificates and keys read from PEM files.

use std::path::Path;

use rustls::RootCertStore;

use crate::postgres_tls::constants::SYSTEM_ROOTS;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};

/// The CA certificates in `root_cert`, the operating system's trusted roots for `system`, or the public roots built into SQLLoad when it is unset; a root file that doesn't exist is refused as libpq refuses it.
pub(crate) fn trusted_roots(root_cert: Option<&Path>) -> Result<RootCertStore, String> {
    let Some(path) = root_cert else {
        return Ok(RootCertStore {
            roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
        });
    };
    let mut roots = RootCertStore::empty();
    if path == Path::new(SYSTEM_ROOTS) {
        let found = rustls_native_certs::load_native_certs();
        let (added, _) = roots.add_parsable_certificates(found.certs);
        return match added {
            0 => Err(format!(
                "sslrootcert = \"system\" found no trusted root certificate on this machine ({})",
                found
                    .errors
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join("; ")
            )),
            _ => Ok(roots),
        };
    }
    if !path.exists() {
        return Err(format!(
            "root certificate file \"{}\" does not exist; provide the file, use the system's trusted roots with sslrootcert = \"system\", or change sslmode to one that doesn't check the server's certificate",
            path.display()
        ));
    }
    let (added, _) = roots.add_parsable_certificates(certificates(path)?);
    match added {
        0 => Err(format!(
            "sslrootcert {} holds no CA certificate",
            path.display()
        )),
        _ => Ok(roots),
    }
}

/// Every certificate in PEM file `path`.
pub(crate) fn certificates(path: &Path) -> Result<Vec<CertificateDer<'static>>, String> {
    let read = CertificateDer::pem_file_iter(path)
        .and_then(Iterator::collect::<Result<Vec<_>, _>>)
        .map_err(|error| format!("cannot read certificates from {}: {error}", path.display()))?;
    match read.is_empty() {
        true => Err(format!("{} holds no PEM certificate", path.display())),
        false => Ok(read),
    }
}

/// The private key in PEM file `path` (PKCS#8, PKCS#1 or SEC1).
pub(crate) fn private_key(path: &Path) -> Result<PrivateKeyDer<'static>, String> {
    if !path.exists() {
        return Err(format!(
            "the client certificate's private key file \"{}\" does not exist; set sslkey to the key for sslcert",
            path.display()
        ));
    }
    PrivateKeyDer::from_pem_file(path)
        .map_err(|error| format!("cannot read a private key from {}: {error}", path.display()))
}
