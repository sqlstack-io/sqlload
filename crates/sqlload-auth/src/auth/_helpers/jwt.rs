use std::path::{Path, PathBuf};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use rsa::RsaPrivateKey;
use rsa::pkcs1::{DecodeRsaPrivateKey, EncodeRsaPrivateKey};
use rsa::pkcs8::{DecodePrivateKey, EncodePublicKey};
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::auth::constants::{ENCRYPTED_PKCS8_LABEL, LEGACY_ENCRYPTED_PEM_MARK};

/// A loaded private key and the public key fingerprint Snowflake expects in `iss`.
pub(crate) struct KeyPair {
    pub(crate) encoding_key: EncodingKey,
    pub(crate) fingerprint: String,
}

/// Where a key pair's private key is: a PEM file, or the key itself as base64-encoded DER, as the Snowflake connector takes them.
pub(crate) enum KeySource<'a> {
    File(&'a Path),
    Inline(&'a str),
}

#[derive(Serialize)]
struct Claims<'a> {
    iss: String,
    sub: &'a str,
    iat: u64,
    exp: u64,
}

/// The key pair `source` holds, decrypted with `passphrase` when it is encrypted PKCS#8; an unencrypted key given a passphrase is refused, as the Snowflake connector refuses it.
pub(crate) fn read_key_pair(
    source: &KeySource<'_>,
    passphrase: Option<&str>,
) -> Result<KeyPair, String> {
    let private = match source {
        KeySource::File(path) => {
            let path = home_expanded(path);
            let pem = std::fs::read_to_string(&path)
                .map_err(|error| format!("cannot read {}: {error}", path.display()))?;
            pem_key(&pem, passphrase)
                .map_err(|reason| format!("the private key in {}: {reason}", path.display()))?
        }
        KeySource::Inline(text) => {
            let der = STANDARD
                .decode(text.split_whitespace().collect::<String>())
                .map_err(|error| {
                    format!("the inline private key is not base64-encoded DER: {error}")
                })?;
            der_key(&der, passphrase)
                .map_err(|reason| format!("the inline private key: {reason}"))?
        }
    };
    key_pair(&private)
}

/// `path` with a leading `~` read as the home folder.
fn home_expanded(path: &Path) -> PathBuf {
    match (path.strip_prefix("~"), std::env::var_os("HOME")) {
        (Ok(rest), Some(home)) => PathBuf::from(home).join(rest),
        _ => path.to_path_buf(),
    }
}

/// An RSA key from PEM: PKCS#8, encrypted PKCS#8 with `passphrase`, or PKCS#1.
fn pem_key(pem: &str, passphrase: Option<&str>) -> Result<RsaPrivateKey, String> {
    if pem.contains(LEGACY_ENCRYPTED_PEM_MARK) {
        return Err("it is encrypted in OpenSSL's old format, which SQLLoad can't read; convert it with `openssl pkcs8 -topk8 -v2 aes-256-cbc`".to_owned());
    }
    match (pem.contains(ENCRYPTED_PKCS8_LABEL), passphrase) {
        (true, Some(passphrase)) => RsaPrivateKey::from_pkcs8_encrypted_pem(pem, passphrase)
            .map_err(|error| format!("cannot decrypt it; check its passphrase ({error})")),
        (true, None) => Err("it is encrypted; give its passphrase".to_owned()),
        (false, Some(_)) => Err(
            "a passphrase is given, but the key is not encrypted; remove the passphrase".to_owned(),
        ),
        (false, None) => RsaPrivateKey::from_pkcs8_pem(pem)
            .or_else(|_| RsaPrivateKey::from_pkcs1_pem(pem))
            .map_err(|error| format!("it is not an RSA private key in PEM: {error}")),
    }
}

/// An RSA key from DER: encrypted PKCS#8 with `passphrase`, else PKCS#8 or PKCS#1.
fn der_key(der: &[u8], passphrase: Option<&str>) -> Result<RsaPrivateKey, String> {
    match passphrase {
        Some(passphrase) => {
            RsaPrivateKey::from_pkcs8_encrypted_der(der, passphrase).map_err(|error| {
                format!(
                    "cannot decrypt it; check its passphrase, and that it is encrypted PKCS#8 ({error})"
                )
            })
        }
        None => RsaPrivateKey::from_pkcs8_der(der)
            .or_else(|_| RsaPrivateKey::from_pkcs1_der(der))
            .map_err(|error| format!("it is not an unencrypted RSA private key: {error}")),
    }
}

/// The signing key and fingerprint of `private`.
fn key_pair(private: &RsaPrivateKey) -> Result<KeyPair, String> {
    let der = private
        .to_public_key()
        .to_public_key_der()
        .map_err(|error| format!("cannot derive the public key: {error}"))?;
    let fingerprint = format!("SHA256:{}", STANDARD.encode(Sha256::digest(der.as_bytes())));
    let pkcs1 = private
        .to_pkcs1_der()
        .map_err(|error| format!("cannot use the private key: {error}"))?;
    Ok(KeyPair {
        encoding_key: EncodingKey::from_rsa_der(pkcs1.as_bytes()),
        fingerprint,
    })
}

/// A key-pair JWT for `ACCOUNT.USER`, valid from `now` for `lifetime_secs`.
pub(crate) fn sign_jwt(
    key: &KeyPair,
    qualified_user: &str,
    now: u64,
    lifetime_secs: u64,
) -> Result<String, String> {
    let claims = Claims {
        iss: format!("{qualified_user}.{}", key.fingerprint),
        sub: qualified_user,
        iat: now,
        exp: now + lifetime_secs,
    };
    jsonwebtoken::encode(&Header::new(Algorithm::RS256), &claims, &key.encoding_key)
        .map_err(|error| format!("cannot sign the JWT: {error}"))
}

impl std::fmt::Debug for KeyPair {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("KeyPair(<redacted>)")
    }
}
