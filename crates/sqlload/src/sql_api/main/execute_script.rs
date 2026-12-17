//! Run several statements in one session.

use crate::sql_api::_helpers::driver::run_in_driver;
use crate::sql_api::_helpers::requests::script_body;
use crate::sql_api::_helpers::run::run_body;
use crate::sql_api::models::SqlClient;
use sqlload_auth::http::errors::ApiError;

/// Run `statements` in order in one session (a `BEGIN` ... `COMMIT` among them is one transaction); stops at the first failure.
pub async fn execute_script(client: &SqlClient, statements: &[String]) -> Result<(), ApiError> {
    if !client.auth.has_bearer() {
        return run_in_driver(client, statements).await.map(|_| ());
    }
    run_body(client, script_body(client, statements))
        .await
        .map(|_| ())
}
