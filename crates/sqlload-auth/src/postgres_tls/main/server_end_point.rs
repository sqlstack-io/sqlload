//! The channel binding a Postgres server's certificate gives.

use sha2::{Digest, Sha256, Sha384, Sha512};

use crate::postgres_tls::_helpers::der::der_element;
use crate::postgres_tls::constants::{SHA256_SIGNATURES, SHA384_SIGNATURES, SHA512_SIGNATURES};

/// RFC 5929's `tls-server-end-point` for a server certificate (DER): its hash under its signature's digest, SHA-256 for MD5 and SHA-1; `None` for a signature whose digest Postgres would not bind to by this rule (RSA-PSS, Ed25519, anything unknown), so authentication proceeds unbound rather than failing.
pub fn server_end_point(certificate: &[u8]) -> Option<Vec<u8>> {
    let (body, _) = der_element(certificate)?;
    let (_, after_tbs) = der_element(body)?;
    let (algorithm, _) = der_element(after_tbs)?;
    let (oid, _) = der_element(algorithm)?;
    if SHA256_SIGNATURES.contains(&oid) {
        return Some(Sha256::digest(certificate).to_vec());
    }
    if SHA384_SIGNATURES.contains(&oid) {
        return Some(Sha384::digest(certificate).to_vec());
    }
    SHA512_SIGNATURES
        .contains(&oid)
        .then(|| Sha512::digest(certificate).to_vec())
}
