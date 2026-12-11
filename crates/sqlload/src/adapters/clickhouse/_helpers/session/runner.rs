use crate::adapters::clickhouse::_helpers::session::link::{run_statement, text_query};
use crate::adapters::clickhouse::constants::EXCEPTION_CODE_PREFIX;
use crate::adapters::clickhouse::models::ClickHouseDestination;
use crate::adapters::clickhouse::types::StepRunner;
use sqlload_auth::http::errors::ApiError;

impl StepRunner for ClickHouseDestination {
    type Error = ApiError;

    async fn run(&self, statement: &str) -> Result<(), ApiError> {
        run_statement(self, statement).await
    }

    async fn rows(&self, query: &str) -> Result<Vec<Vec<Option<String>>>, ApiError> {
        text_query(self, query).await
    }

    fn code(error: &ApiError) -> Option<String> {
        error
            .code()
            .filter(|code| !code.is_empty())
            .map(str::to_owned)
    }

    fn ddl(&self) -> &tokio::sync::Mutex<()> {
        &self.ddl
    }
}

/// The error code in a ClickHouse exception's text, `Code: 48. DB::Exception: ...`, as every client reports it.
pub(crate) fn exception_code(message: &str) -> Option<String> {
    let (_, rest) = message.split_once(EXCEPTION_CODE_PREFIX)?;
    let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
    (!digits.is_empty()).then_some(digits)
}
