/// Which store a location is in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreKind {
    S3 {
        bucket: String,
        region: Option<String>,
        /// A custom endpoint (MinIO, LocalStack, tests).
        endpoint: Option<String>,
        /// The shared credentials file's profile to take keys from, over `AWS_PROFILE`.
        profile: Option<String>,
        /// The connection's own keys, over the environment's, a profile's and the rest of the chain.
        keys: Option<Box<crate::stage_api::models::AwsCredentials>>,
    },
    /// A Google Cloud Storage bucket, read with `service_account_key`, else Google's application default credentials.
    Gcs {
        bucket: String,
        service_account_key: Option<sqlload_auth::auth::models::Secret>,
        /// A custom endpoint (tests).
        endpoint: Option<String>,
        /// The connection's HMAC key, with which DuckDB and MotherDuck read the bucket themselves.
        hmac: Option<HmacKey>,
    },
    /// A directory on the machine SQLLoad runs on.
    Filesystem { root: String },
    /// A folder on an SFTP server: below `/` when `root` is `/`, otherwise below the user's login folder (`root` empty).
    Sftp {
        server: Box<crate::ssh_tunnel::models::SshTunnel>,
        root: String,
    },
}

/// A folder in a store: the store, and a prefix within it that is empty or ends in `/`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Location {
    pub store: StoreKind,
    pub prefix: String,
}

impl std::fmt::Display for Location {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.store {
            StoreKind::S3 { bucket, .. } => write!(formatter, "s3://{bucket}/{}", self.prefix),
            StoreKind::Gcs { bucket, .. } => write!(formatter, "gs://{bucket}/{}", self.prefix),
            StoreKind::Filesystem { root } => {
                write!(formatter, "{}/{}", root.trim_end_matches('/'), self.prefix)
            }
            StoreKind::Sftp { server, root } => match root.as_str() {
                "/" => write!(formatter, "sftp://{}/{}", server.host, self.prefix),
                _ => write!(
                    formatter,
                    "sftp://{}@{}/~/{}",
                    server.user, server.host, self.prefix
                ),
            },
        }
    }
}

/// An HMAC key for a GCS bucket's S3-compatible API.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HmacKey {
    pub key_id: String,
    pub secret: sqlload_auth::auth::models::Secret,
}
