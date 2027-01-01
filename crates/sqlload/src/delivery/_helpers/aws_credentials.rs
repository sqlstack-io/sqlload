use crate::file_store::main::s3_keys::s3_keys;
use crate::stage_api::models::AwsCredentials;

/// AWS keys from `AWS_ACCESS_KEY_ID` and friends, else the shared credentials file (`AWS_SHARED_CREDENTIALS_FILE`, default `~/.aws/credentials`) under `AWS_PROFILE` or `default`, else that profile in `~/.aws/config`, read as the loader reads them, as they are now, with the bucket's `region` for the calls that fetch a profile's keys.
pub(crate) async fn load_credentials(region: &str) -> Result<AwsCredentials, String> {
    s3_keys((None, None), Some(region)).await?.ok_or_else(|| {
        "no AWS credentials: set AWS_ACCESS_KEY_ID, keys in the shared credentials file (AWS_SHARED_CREDENTIALS_FILE, default ~/.aws/credentials), or AWS_PROFILE for a profile in ~/.aws/config".to_owned()
    })
}
