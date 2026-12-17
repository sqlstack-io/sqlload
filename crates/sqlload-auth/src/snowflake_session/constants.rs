pub(crate) const SESSION_EXPIRED: &str = "390112";
pub(crate) const QUERY_IN_PROGRESS: [&str; 2] = ["333333", "333334"];
/// A login's `nextAction` when Duo MFA waits for a push to be approved.
pub(crate) const MFA_PUSH_ACTIONS: [&str; 2] =
    ["EXT_AUTHN_DUO_ALL", "EXT_AUTHN_DUO_PUSH_N_PASSCODE"];
/// A login's `nextAction` once the push is approved: one more login request gets the session.
pub(crate) const MFA_APPROVED: &str = "EXT_AUTHN_SUCCESS";
/// A login's `nextAction` when the password must be changed first.
pub(crate) const PASSWORD_CHANGE: &str = "PWD_CHANGE";
/// The headers that give S3 the key of a result chunk encrypted with a customer key (SSE-C).
pub(crate) const SSE_C_ALGORITHM: &str = "x-amz-server-side-encryption-customer-algorithm";
pub(crate) const SSE_C_KEY: &str = "x-amz-server-side-encryption-customer-key";
pub(crate) const SSE_C_AES: &str = "AES256";
