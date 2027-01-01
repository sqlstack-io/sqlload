//! The S3 client SQLLoad reads a bucket with.

use object_store::aws::AmazonS3Builder;

use std::sync::Arc;

use crate::file_store::_helpers::aws_keys::{
    KeySource, NamedChain, environment_variable, key_source, keyed_builder, refreshing_provider,
};
use crate::stage_api::models::AwsCredentials;

/// The S3 client builder for `bucket`, with the connection's own `keys`, else keys from `AWS_*` variables, else the shared credentials file under `profile` (else `AWS_PROFILE`), else that profile in the AWS config file (SSO, `credential_process`, an assumed role), else web identity or the instance/container role; keys from a profile are fetched again before they expire, and the chain's failure names what was tried. Or why a named profile cannot be used.
pub fn s3_builder(
    bucket: &str,
    region: Option<&str>,
    endpoint: Option<&str>,
    credentials: (Option<&str>, Option<&AwsCredentials>),
) -> Result<AmazonS3Builder, String> {
    let source = key_source(credentials, &environment_variable)?;
    let provider = refreshing_provider(&source, region)?;
    let chain = source == KeySource::Chain;
    let variables = std::env::vars_os().filter_map(|(name, value)| {
        match (name.into_string(), value.into_string()) {
            (Ok(name), Ok(value)) => Some((name, value)),
            _ => None,
        }
    });
    let mut builder = keyed_builder(variables, source.keys()).with_bucket_name(bucket);
    if let Some(provider) = provider {
        builder = builder.with_credentials(provider);
    }
    if let Some(region) = region {
        builder = builder.with_region(region);
    }
    if let Some(endpoint) = endpoint {
        builder = builder
            .with_endpoint(endpoint)
            .with_allow_http(endpoint.starts_with("http://"))
            .with_virtual_hosted_style_request(false);
    }
    if chain {
        let chain = builder
            .clone()
            .build()
            .map_err(|error| error.to_string())?
            .credentials()
            .clone();
        builder = builder.with_credentials(Arc::new(NamedChain(chain)));
    }
    Ok(builder)
}
