//! Run statements and scripts and reach stages over whichever link reaches Snowflake.

use crate::adapters::contract::constants::{BEGIN_STATEMENT, COMMIT_STATEMENT, ROLLBACK_STATEMENT};
use crate::adapters::contract::types::SqlAdapter;
use crate::adapters::session::errors::SessionErrorKind;
use crate::adapters::session::main::_execute_statement::execute_statement;
use crate::adapters::session::main::_query_named::query_named;
use crate::adapters::session::main::_run_statements::run_statements;
use crate::adapters::session::models::SessionDestination;
use crate::adapters::snowflake::_helpers::dialect::values::stage_location;
use crate::adapters::snowflake::constants::STAGE_FOLDER;
use crate::adapters::snowflake::models::{
    SnowflakeApi, SnowflakeDestination, SnowflakeLink, SnowflakeSql, StagedFile,
};
use crate::loader::errors::LoaderError;
use crate::sql_api::main::execute_script::execute_script;
use crate::sql_api::main::execute_script_rows::execute_script_rows;
use crate::sql_api::main::execute_sql::execute_sql;
use crate::sql_api::models::SqlRows;
use crate::stage_api::main::put_stage_file::put_stage_file;
use crate::stage_api::main::stage_info::stage_info;
use crate::stage_api::models::{PutOutcome, StageInfo};
use sqlload_auth::http::errors::ApiError;

/// Run one statement and return its result, its columns named.
pub(crate) async fn sql_rows(
    destination: &SnowflakeDestination,
    statement: &str,
) -> Result<SqlRows, ApiError> {
    match &destination.link {
        SnowflakeLink::Api(api) => execute_sql(&api.sql, statement).await,
        SnowflakeLink::Caller(session) => named(session, statement).await,
    }
}

/// Run `statements` in order in one session, so `BEGIN` ... `COMMIT` among them is one transaction: one script over the SQL API, whose failure ends the transaction, or one statement after another on a caller's session, which SQLLoad rolls back on a failure, since the session outlives the statements and the next DDL would commit what it holds.
pub(crate) async fn run_script(
    destination: &SnowflakeDestination,
    statements: &[String],
) -> Result<(), ApiError> {
    let session = match &destination.link {
        SnowflakeLink::Api(api) => return execute_script(&api.sql, statements).await,
        SnowflakeLink::Caller(session) => session,
    };
    run_statements(session, statements.to_vec())
        .await
        .map_err(caller_error)
}

/// Run `statements` in order in one session and return each one's result.
pub(crate) async fn script_rows(
    destination: &SnowflakeDestination,
    statements: &[String],
) -> Result<Vec<SqlRows>, ApiError> {
    let session = match &destination.link {
        SnowflakeLink::Api(api) => return execute_script_rows(&api.sql, statements).await,
        SnowflakeLink::Caller(session) => session,
    };
    let mut results: Vec<SqlRows> = Vec::with_capacity(statements.len());
    let mut in_transaction = false;
    for statement in statements {
        let opens = statement.trim() == BEGIN_STATEMENT;
        match named(session, statement).await {
            Ok(rows) => results.push(rows),
            Err(error) => {
                if (in_transaction || opens)
                    && let Err(rollback) = run(session, ROLLBACK_STATEMENT.to_owned()).await
                {
                    tracing::warn!(error = %rollback, "cannot roll back after a failed statement");
                }
                return Err(error);
            }
        }
        in_transaction = match statement.trim() {
            BEGIN_STATEMENT => true,
            COMMIT_STATEMENT | ROLLBACK_STATEMENT => false,
            _ => in_transaction,
        };
    }
    Ok(results)
}

/// Run one statement on the session that holds the temporary tables stage probes use: the driver's, or the caller's.
pub(crate) async fn driver_run(
    destination: &SnowflakeDestination,
    statement: &str,
) -> Result<(), ApiError> {
    match &destination.link {
        SnowflakeLink::Api(api) => api.driver.run(statement).await,
        SnowflakeLink::Caller(session) => run(session, statement.to_owned()).await,
    }
}

/// Check that files can be put on `stage` (without its `@`): the driver fetches its upload credentials with a no-bytes `PUT`; a caller's session `PUT`s an empty file into SQLLoad's folder of the stage, then removes it.
pub(crate) async fn probe_stage(
    destination: &SnowflakeDestination,
    stage: &str,
) -> Result<(), ApiError> {
    let session = match &destination.link {
        SnowflakeLink::Api(api) => return stage_info(&api.driver, stage).await.map(|_| ()),
        SnowflakeLink::Caller(session) => session,
    };
    let key = format!(
        "{STAGE_FOLDER}/probe/{}.parquet",
        uuid::Uuid::new_v4().simple()
    );
    caller_put(
        session,
        StagedFile {
            stage,
            key: &key,
            body: &[],
        },
    )
    .await?;
    run(session, format!("REMOVE @{stage}/{key}")).await
}

/// The upload credentials of `stage`, from a no-bytes `PUT`; SQLLoad's own connection only.
pub(crate) async fn stage_credentials(
    destination: &SnowflakeDestination,
    stage: &str,
) -> Result<StageInfo, ApiError> {
    stage_info(&api(destination)?.driver, stage).await
}

/// Write `body` as `key` with the stage's credentials `stage`; SQLLoad's own connection only.
pub(crate) async fn put_staged(
    destination: &SnowflakeDestination,
    stage: &StageInfo,
    key: &str,
    body: &[u8],
) -> Result<PutOutcome, ApiError> {
    put_stage_file(&api(destination)?.http, stage, key, body).await
}

/// `PUT` `file` on its stage through the caller's session, from a file of its key's name in a temporary folder on this machine, uncompressed and replacing one of that name.
pub(crate) async fn caller_put(
    session: &SessionDestination,
    file: StagedFile<'_>,
) -> Result<(), ApiError> {
    let (folder, name) = file.key.rsplit_once('/').unwrap_or(("", file.key));
    let body = file.body.to_vec();
    let name_on_disk = name.to_owned();
    let (directory, path) = tokio::task::spawn_blocking(move || {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join(name_on_disk);
        std::fs::write(&path, &body)?;
        Ok::<_, std::io::Error>((directory, path))
    })
    .await
    .map_err(|error| ApiError::Protocol(format!("the file writing thread failed: {error}")))?
    .map_err(|error| ApiError::Protocol(format!("cannot write a staged file: {error}")))?;
    let local = format!("file://{}", path.display().to_string().replace('\\', "/"));
    let statement = format!(
        "PUT {} {} AUTO_COMPRESS = FALSE OVERWRITE = TRUE",
        SnowflakeSql.render_loader_value_literal(&local),
        stage_location(&format!("@{}", file.stage), &format!("{folder}/"))
    );
    let put = run(session, statement).await;
    drop(directory);
    put
}

/// SQLLoad's own clients, which only it has.
fn api(destination: &SnowflakeDestination) -> Result<&SnowflakeApi, ApiError> {
    match &destination.link {
        SnowflakeLink::Api(api) => Ok(api),
        SnowflakeLink::Caller(_) => Err(ApiError::Protocol(
            "a caller's Snowflake session puts its stage files with PUT, not SQLLoad's credentials"
                .to_owned(),
        )),
    }
}

/// Run one statement on the caller's session.
async fn run(session: &SessionDestination, statement: String) -> Result<(), ApiError> {
    execute_statement(session, statement, ())
        .await
        .map_err(caller_error)
}

/// One query's result on the caller's session.
async fn named(session: &SessionDestination, query: &str) -> Result<SqlRows, ApiError> {
    query_named(session, query.to_owned(), ())
        .await
        .map_err(caller_error)
}

/// A caller's error as Snowflake's own: not found as a 404, which `is_not_found` reads as no such object, and a transient failure as a transport one, which is retried.
fn caller_error(error: LoaderError) -> ApiError {
    let LoaderError::Session(error) = error else {
        return ApiError::Protocol(error.to_string());
    };
    match error.kind {
        SessionErrorKind::NotFound => ApiError::Status {
            status: 404,
            code: "002003".to_owned(),
            message: error.message,
        },
        SessionErrorKind::Transient => ApiError::Transport(error.message),
        SessionErrorKind::Failed => ApiError::Protocol(error.message),
    }
}
