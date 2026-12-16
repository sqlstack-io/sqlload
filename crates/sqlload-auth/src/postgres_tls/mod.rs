//! TLS for Postgres connections under libpq's `sslmode` and certificate settings, and the channel binding SCRAM sends.

pub(crate) mod _helpers;
pub(crate) mod constants;
pub mod main;
pub mod models;
