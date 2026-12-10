//! Where an S3 connection's keys come from, for `sqlload debug`.

use crate::file_store::_helpers::aws_keys::{environment_variable, key_source};
use crate::stage_api::models::AwsCredentials;

/// Where an S3 client's keys come from, its connection's own keys or those under its profile (never the keys themselves), or why that profile cannot be used.
pub fn s3_key_source(
    credentials: (Option<&str>, Option<&AwsCredentials>),
) -> Result<String, String> {
    key_source(credentials, &environment_variable).map(|source| source.describe())
}
