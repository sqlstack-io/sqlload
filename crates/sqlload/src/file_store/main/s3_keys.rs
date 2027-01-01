//! The keys SQLLoad's S3 clients and the warehouses it hands keys to use.

use crate::file_store::_helpers::aws_keys::{
    KeySource, environment_variable, key_source, profile_snapshot,
};
use crate::stage_api::models::AwsCredentials;

/// The connection's own `keys`, else keys from `AWS_*` variables, else from the shared credentials file under `profile` (else `AWS_PROFILE`, else `default`), else that profile's keys from the AWS config file (SSO, `credential_process`, an assumed role) as they are now, lasting at least half an hour, with the connection's `region` for the calls that fetch them; `None` leaves the rest of the chain (web identity, the instance or container role) to the client; or why a named profile gives no keys.
pub async fn s3_keys(
    credentials: (Option<&str>, Option<&AwsCredentials>),
    region: Option<&str>,
) -> Result<Option<AwsCredentials>, String> {
    match key_source(credentials, &environment_variable)? {
        source @ KeySource::Profile { .. } => profile_snapshot(&source, region).await.map(Some),
        source => Ok(source.keys()),
    }
}
