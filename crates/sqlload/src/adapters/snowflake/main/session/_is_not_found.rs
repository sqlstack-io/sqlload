//! Recognise an object that is not there.

use crate::adapters::snowflake::constants::NOT_FOUND_CODES;
use sqlload_auth::http::errors::ApiError;

/// Whether `error` says the object asked about does not exist (or this role cannot see it).
pub(in crate::adapters) fn is_not_found(error: &ApiError) -> bool {
    matches!(error, ApiError::Status { code, .. } if NOT_FOUND_CODES.contains(&code.as_str()))
}
