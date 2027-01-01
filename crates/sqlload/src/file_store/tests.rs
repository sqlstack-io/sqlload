#[path = "tests/test_aws_keys.rs"]
mod aws_keys;
#[cfg(all(unix, feature = "aws-profiles"))]
#[path = "tests/test_aws_profile.rs"]
mod aws_profile;
#[path = "tests/test_gcs_keys.rs"]
mod gcs_keys;
#[path = "tests/test_types.rs"]
mod test_types;
