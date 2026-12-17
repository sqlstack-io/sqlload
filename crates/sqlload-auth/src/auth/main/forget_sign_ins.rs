//! Forget an earlier run's Snowflake OAuth sign-ins, for a process running several commands.

use crate::auth::_helpers::shared_oauth::SHARED_OAUTH;

/// Drop the OAuth sign-ins a run shared, so a later command in the same process (the Python package runs several) signs in afresh instead of reusing an earlier run's tokens, its user or its failed sign-in.
pub fn forget_sign_ins() {
    SHARED_OAUTH
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clear();
}
