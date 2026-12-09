use std::collections::BTreeMap;

use crate::project::models::MaskMethod;
use sqlload_auth::auth::models::Secret;

/// The columns of one table to mask, and the key `hmac` uses.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MaskRules {
    pub columns: BTreeMap<String, MaskMethod>,
    pub key: Option<Secret>,
}
