//! Forget the keys fetched for AWS profiles.

use crate::file_store::_helpers::aws_keys::forget_profiles;

/// Forget every AWS profile's keys, so a command starts without keys or clients an earlier command's runtime made, and keys S3 refused are fetched again.
pub fn forget_aws_profiles() {
    forget_profiles();
}
