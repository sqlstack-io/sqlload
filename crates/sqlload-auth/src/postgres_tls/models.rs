use std::path::Path;

use serde::Deserialize;

/// How a connection uses TLS, under libpq's names.
#[derive(Debug, Clone, Copy, Default)]
pub struct PostgresTls<'a> {
    pub mode: SslMode,
    /// The CA certificates (PEM) to trust, or `system` for the operating system's trusted roots; as in libpq, setting one turns on chain checks under every `sslmode` that encrypts.
    pub root_cert: Option<&'a Path>,
    /// A client certificate chain (PEM), with `key`.
    pub cert: Option<&'a Path>,
    /// The client certificate's private key (PEM).
    pub key: Option<&'a Path>,
}

/// libpq's `sslmode`: whether to encrypt and what to check of the server's certificate.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub enum SslMode {
    /// Plain text only.
    Disable,
    /// Plain text, or TLS when the server refuses plain text; the certificate is checked only against `sslrootcert`.
    Allow,
    /// TLS when the server offers it, plain text otherwise; the certificate is checked only against `sslrootcert`.
    #[default]
    Prefer,
    /// TLS or no connection; the certificate is checked only against `sslrootcert`.
    Require,
    /// TLS, with a certificate signed by a trusted CA.
    VerifyCa,
    /// TLS, with a certificate signed by a trusted CA for the host connected to.
    VerifyFull,
}

/// What protects a connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Encryption {
    /// Plain text.
    None,
    /// TLS, without checking the server's certificate.
    Unchecked,
    /// TLS, with a certificate signed by a trusted CA.
    CaChecked,
    /// TLS, with a certificate signed by a trusted CA for the host connected to.
    HostChecked,
}

impl std::fmt::Display for Encryption {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::None => "not encrypted",
            Self::Unchecked => "TLS, certificate not checked",
            Self::CaChecked => "TLS, CA checked",
            Self::HostChecked => "TLS, CA and host name checked",
        })
    }
}
