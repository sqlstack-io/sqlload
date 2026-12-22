//! Start PgBouncer in front of a test Postgres server.

use std::time::Duration;

use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{GenericImage, ImageExt};

use crate::pgbouncer::_helpers::join_network::join_network;
use crate::pgbouncer::constants::{
    IGNORED_PARAMETERS, IMAGE, POOLER_PORT, SERVER_ALIAS, START_LIMIT, TAG,
};
use crate::pgbouncer::models::PgBouncer;
use crate::postgres::constants::{PASSWORD, USER};
use crate::postgres::models::Postgres;

/// PgBouncer pooling `postgres` in `pool_mode` (`session`, `transaction` or `statement`), signing [`USER`] in with [`PASSWORD`], on a free host port.
pub async fn start_pgbouncer(postgres: &Postgres, pool_mode: &str) -> Result<PgBouncer, String> {
    let network = format!("sqlload-pgbouncer-{}", uuid::Uuid::new_v4().simple());
    let starting = GenericImage::new(IMAGE, TAG)
        .with_exposed_port(POOLER_PORT.tcp())
        .with_wait_for(WaitFor::message_on_stderr("process up"))
        .with_env_var("DB_HOST", SERVER_ALIAS)
        .with_env_var("DB_USER", USER)
        .with_env_var("DB_PASSWORD", PASSWORD)
        .with_env_var("AUTH_TYPE", "scram-sha-256")
        .with_env_var("POOL_MODE", pool_mode)
        .with_env_var("IGNORE_STARTUP_PARAMETERS", IGNORED_PARAMETERS)
        .with_network(network.clone())
        .with_startup_timeout(Duration::from_secs(120))
        .start();
    let container = tokio::time::timeout(START_LIMIT, starting)
        .await
        .map_err(|_| {
            format!(
                "pulling and starting PgBouncer ({IMAGE}:{TAG}) took over {} s",
                START_LIMIT.as_secs()
            )
        })?
        .map_err(|error| format!("cannot start PgBouncer: {error}"))?;
    join_network(&network, postgres.container.id(), SERVER_ALIAS)?;
    let port = container
        .get_host_port_ipv4(POOLER_PORT.tcp())
        .await
        .map_err(|error| error.to_string())?;
    Ok(PgBouncer {
        port,
        network,
        container,
    })
}
