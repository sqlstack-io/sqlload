//! A Snowflake driver-protocol session: logged in with login-request, renewed with its master token, running statements over query-request.

pub(crate) mod constants;
pub mod main;
pub mod models;

#[cfg(test)]
mod tests;
