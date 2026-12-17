//! The login fields of a password sign-in.

use serde_json::{Map, Value, json};

use crate::auth::_helpers::token_cache::read_entry;
use crate::auth::models::PasswordLogin;

/// The login fields of `login` at `now`: the password, how Duo MFA is answered, and a cached MFA token still fresh.
pub(crate) fn password_fields(login: &PasswordLogin, now: u64) -> Map<String, Value> {
    let mut fields = Map::from_iter([("PASSWORD".to_owned(), json!(login.password.expose()))]);
    if login.passcode_in_password || login.passcode.is_some() {
        fields.insert("EXT_AUTHN_DUO_METHOD".to_owned(), json!("passcode"));
    }
    if let (false, Some(passcode)) = (login.passcode_in_password, &login.passcode) {
        fields.insert("PASSCODE".to_owned(), json!(passcode.expose()));
    }
    if let Some((file, key)) = &login.mfa_cache {
        fields.insert(
            "SESSION_PARAMETERS".to_owned(),
            json!({ "CLIENT_REQUEST_MFA_TOKEN": true }),
        );
        if let Some(cached) = read_entry(file, key).filter(|cached| cached.renew_after > now) {
            fields.insert("TOKEN".to_owned(), json!(cached.access_token.expose()));
        }
    }
    fields
}
