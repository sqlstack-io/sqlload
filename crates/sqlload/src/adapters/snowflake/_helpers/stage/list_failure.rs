use crate::adapters::snowflake::models::ExternalStage;
use crate::file_store::errors::StoreError;

/// Why SQLLoad could not list `stage`'s URL; when `load_method` names no s3 connection, also which credentials it listed with and the two ways to change them.
pub(crate) fn list_failure(stage: &ExternalStage, error: &StoreError) -> String {
    let fixes = match stage.connection_named {
        true => "",
        false => {
            " (SQLLoad listed it with this process's own AWS credentials; if they can't read this bucket, name the bucket's s3 connection in load_method's connection, or give this process AWS credentials that can)"
        }
    };
    format!("SQLLoad {error}{fixes}")
}
