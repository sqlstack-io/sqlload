use testcontainers::{ContainerAsync, GenericImage};

/// A running PgBouncer in front of a test Postgres server; the container stops when this is dropped.
#[derive(Debug)]
pub struct PgBouncer {
    /// The host port PgBouncer answers on, at 127.0.0.1, for every database of the server as the server's own user.
    pub port: u16,
    /// PgBouncer's Docker network, on which the server is [`SERVER_ALIAS`](crate::pgbouncer::constants::SERVER_ALIAS).
    pub network: String,
    pub container: ContainerAsync<GenericImage>,
}
