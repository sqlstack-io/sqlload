//! How a Databricks connection signs in.

use sqlload_auth::databricks_token::models::{DatabricksOauth, DatabricksSignIn};

use crate::project::models::ConnectionConfig;

/// How Databricks connection `connection` signs in: with `token`, or as OAuth client `client_id` with `client_secret`; or why it can't, setting both, neither, or one half of the client.
pub fn databricks_sign_in(connection: &ConnectionConfig) -> Result<DatabricksSignIn, String> {
    let ConnectionConfig::Databricks {
        client_id,
        client_secret,
        token,
        ..
    } = connection
    else {
        return Err(format!(
            "a {} connection is not a Databricks one",
            connection.kind()
        ));
    };
    match (token, client_id, client_secret) {
        (Some(token), None, None) => Ok(DatabricksSignIn::Token(token.clone())),
        (None, Some(client_id), Some(client_secret)) => {
            Ok(DatabricksSignIn::Oauth(DatabricksOauth {
                client_id: client_id.clone(),
                client_secret: client_secret.clone(),
            }))
        }
        (Some(_), _, _) => Err(
            "sets token and an OAuth client; sign in with one: token, or client_id and client_secret"
                .to_owned(),
        ),
        (None, Some(_), None) => Err("sets client_id without client_secret".to_owned()),
        (None, None, Some(_)) => Err("sets client_secret without client_id".to_owned()),
        (None, None, None) => Err(
            "has no sign-in: set token, or a service principal's client_id and client_secret"
                .to_owned(),
        ),
    }
}
