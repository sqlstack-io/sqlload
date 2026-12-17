use crate::auth::models::Secret;

/// A Databricks service principal's OAuth client: its ID and secret.
#[derive(Debug, Clone)]
pub struct DatabricksOauth {
    pub client_id: String,
    pub client_secret: Secret,
}

/// How a connection signs in to a Databricks workspace: a service principal's OAuth client, whose tokens are fetched and renewed, or a token used as is, such as a personal access token.
#[derive(Debug, Clone)]
pub enum DatabricksSignIn {
    Oauth(DatabricksOauth),
    Token(Secret),
}
