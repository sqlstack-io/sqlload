use crate::auth::models::Secret;

/// A Databricks service principal's OAuth client: its ID and secret.
#[derive(Debug, Clone)]
pub struct DatabricksOauth {
    pub client_id: String,
    pub client_secret: Secret,
}
