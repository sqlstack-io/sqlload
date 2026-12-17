//! Where and how a Postgres connection connects.

use crate::postgres_source::models::{PostgresAddress, PostgresSession};
use crate::project::models::{ConnectionConfig, ProjectConfig};
use sqlload_auth::postgres_tls::models::PostgresTls;

/// Postgres connection `name`'s address and TLS settings, or why it has none.
pub fn postgres_address<'a>(
    project: &'a ProjectConfig,
    name: &str,
) -> Result<PostgresAddress<'a>, String> {
    let Some(ConnectionConfig::Postgres {
        host,
        port,
        user,
        password,
        dbname,
        sslmode,
        sslrootcert,
        sslcert,
        sslkey,
        ssh,
        connect_timeout,
        application_name,
        options,
        keepalives,
        keepalives_idle,
        keepalives_interval,
        keepalives_count,
        tcp_user_timeout,
        passfile,
        ..
    }) = project.connections.get(name)
    else {
        return Err(format!("connection {name:?} is not a Postgres connection"));
    };
    if ssh.is_some() && host.starts_with('/') {
        return Err(format!(
            "connection {name:?} sets ssh, so its host must be a host name or address the bastion can reach, not the Unix socket folder {host}"
        ));
    }
    Ok(PostgresAddress {
        host,
        port: *port,
        user,
        password: password.as_ref().map(|secret| secret.expose()),
        passfile: passfile.as_deref(),
        database: dbname.as_deref().unwrap_or(user),
        tls: PostgresTls {
            mode: *sslmode,
            root_cert: sslrootcert.as_deref(),
            cert: sslcert.as_deref(),
            key: sslkey.as_deref(),
        },
        ssh: ssh.as_ref(),
        session: PostgresSession {
            connect_timeout: *connect_timeout,
            application_name: application_name.clone(),
            options: options.clone(),
            keepalives: *keepalives,
            keepalives_idle: *keepalives_idle,
            keepalives_interval: *keepalives_interval,
            keepalives_count: *keepalives_count,
            tcp_user_timeout: *tcp_user_timeout,
        },
    })
}
