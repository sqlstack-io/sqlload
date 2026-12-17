/// Where OAuth machine-to-machine tokens come from.
pub(crate) const TOKEN_PATH: &str = "/oidc/v1/token";

/// A token is fetched again this long before it expires.
pub(crate) const TOKEN_REFRESH_MARGIN_MS: i64 = 120_000;
