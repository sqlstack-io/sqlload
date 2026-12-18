//! Connect to the test server, waiting for it to accept connections.

use sqlload::postgres_source::main::connect_postgres::connect_postgres;
use sqlload::postgres_source::models::{PostgresAddress, PostgresSession};
use sqlload_auth::postgres_tls::models::PostgresTls;
use tokio_postgres::Client;

use crate::postgres::constants::{CONNECT_ATTEMPTS, CONNECT_RETRY_DELAY, DATABASE, PASSWORD, USER};
use crate::postgres::models::Postgres;

/// A client for `postgres`, retried until the server is ready.
pub async fn connect(postgres: &Postgres) -> Result<Client, String> {
    let mut last_error = String::new();
    for _ in 0..CONNECT_ATTEMPTS {
        let address = PostgresAddress {
            host: &postgres.host,
            hostaddr: None,
            port: postgres.port,
            servers: Vec::new(),
            target_session_attrs: Default::default(),
            load_balance_hosts: Default::default(),
            pins: None,
            user: USER,
            password: Some(PASSWORD),
            passfile: None,
            database: DATABASE,
            tls: PostgresTls::default(),
            ssh: None,
            session: PostgresSession::default(),
        };
        match connect_postgres(address).await {
            Ok((client, _)) => return Ok(client),
            Err(error) => last_error = error.to_string(),
        }
        tokio::time::sleep(CONNECT_RETRY_DELAY).await;
    }
    Err(last_error)
}
