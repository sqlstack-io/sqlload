//! Where and how a Postgres connection connects.

use std::path::Path;

use crate::postgres_source::models::{
    PostgresAddress, PostgresPort, PostgresServer, PostgresSession, ServerPins,
};
use crate::project::constants::{DEFAULT_POSTGRES_PORT, PG_DEFAULT_HOST};
use crate::project::models::{ConnectionConfig, ProjectConfig};

use sqlload_auth::postgres_tls::constants::SYSTEM_ROOTS;
use sqlload_auth::postgres_tls::models::{PostgresTls, SslMode};

/// Postgres connection `name`'s address and TLS settings, or why it has none; a connection listing several servers starts at the first, and its sessions pick among them in the run's pins.
pub fn postgres_address<'a>(
    project: &'a ProjectConfig,
    name: &'a str,
) -> Result<PostgresAddress<'a>, String> {
    connection_address(
        name,
        project.connections.get(name),
        Some((&project.postgres_servers, name)),
    )
}

/// Postgres connection `name`'s address from its settings alone, with the run's `pins` when a load keeps its sessions on one server.
pub(crate) fn connection_address<'a>(
    name: &str,
    connection: Option<&'a ConnectionConfig>,
    pins: Option<(&'a ServerPins, &'a str)>,
) -> Result<PostgresAddress<'a>, String> {
    let Some(ConnectionConfig::Postgres {
        host,
        hostaddr,
        port,
        target_session_attrs,
        load_balance_hosts,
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
        role,
        keepalives,
        keepalives_idle,
        keepalives_interval,
        keepalives_count,
        tcp_user_timeout,
        passfile,
        ..
    }) = connection
    else {
        return Err(format!("connection {name:?} is not a Postgres connection"));
    };
    let servers = servers(host, hostaddr.as_deref(), port)
        .map_err(|reason| format!("connection {name:?}: {reason}"))?;
    if let Some(socket) = servers.iter().find(|server| server.host.starts_with('/'))
        && ssh.is_some()
    {
        return Err(format!(
            "connection {name:?} sets ssh, so its host must be a host name or address the bastion can reach, not the Unix socket folder {}",
            socket.host
        ));
    }
    if ssh.is_some() && hostaddr.is_some() {
        return Err(format!(
            "connection {name:?} sets ssh, so the bastion looks its host up; remove hostaddr"
        ));
    }
    let first = servers[0];
    Ok(PostgresAddress {
        host: first.host,
        hostaddr: first.hostaddr,
        port: first.port,
        servers,
        target_session_attrs: *target_session_attrs,
        load_balance_hosts: *load_balance_hosts,
        pins,
        user,
        password: password.as_ref().map(|secret| secret.expose()),
        passfile: passfile.as_deref(),
        database: dbname.as_deref().unwrap_or(user),
        tls: PostgresTls {
            mode: *sslmode,
            root_cert: sslrootcert.as_deref().filter(|root| {
                matches!(sslmode, SslMode::VerifyCa | SslMode::VerifyFull)
                    || *root == Path::new(SYSTEM_ROOTS)
                    || root.exists()
            }),
            cert: sslcert.as_deref(),
            key: sslkey.as_deref(),
        },
        ssh: ssh.as_ref(),
        session: PostgresSession {
            connect_timeout: *connect_timeout,
            application_name: application_name.clone(),
            options: options.clone(),
            role: role.clone(),
            keepalives: *keepalives,
            keepalives_idle: *keepalives_idle,
            keepalives_interval: *keepalives_interval,
            keepalives_count: *keepalives_count,
            tcp_user_timeout: *tcp_user_timeout,
            keeps_time_zone: false,
        },
    })
}

/// The servers `host`, `hostaddr` and `port` list, as libpq pairs them: comma-separated, `hostaddr` one per host (an empty entry looks the host up) or naming the servers alone when `host` is empty, an entry with neither being libpq's default host, and `port` one for all or one per server (an empty entry is 5432).
fn servers<'a>(
    host: &'a str,
    hostaddr: Option<&'a str>,
    port: &PostgresPort,
) -> Result<Vec<PostgresServer<'a>>, String> {
    let addresses: Option<Vec<&str>> = hostaddr.map(|text| text.split(',').collect());
    let hosts: Vec<&str> = match &addresses {
        Some(addresses) if host.is_empty() => vec![""; addresses.len()],
        _ => host.split(',').collect(),
    };
    if let Some(addresses) = &addresses
        && addresses.len() != hosts.len()
    {
        return Err(format!(
            "hostaddr lists {} addresses for {} hosts; list one per host",
            addresses.len(),
            hosts.len()
        ));
    }
    for address in addresses.iter().flatten().filter(|text| !text.is_empty()) {
        if address.parse::<std::net::IpAddr>().is_err() {
            return Err(format!(
                "hostaddr {address:?} is not a numeric IP address; put host names in host"
            ));
        }
    }
    let ports: Vec<u16> = match port {
        PostgresPort::Number(number) => vec![*number],
        PostgresPort::List(text) => text
            .split(',')
            .map(|entry| match entry.trim() {
                "" => Ok(DEFAULT_POSTGRES_PORT),
                entry => entry
                    .parse::<u16>()
                    .map_err(|_| format!("port {entry:?} is not a port number")),
            })
            .collect::<Result<_, _>>()?,
    };
    if ports.len() != 1 && ports.len() != hosts.len() {
        return Err(format!(
            "port lists {} ports for {} hosts; list one for all or one per host",
            ports.len(),
            hosts.len()
        ));
    }
    let mut servers: Vec<PostgresServer<'a>> = Vec::new();
    for (index, host) in hosts.iter().enumerate() {
        let hostaddr: Option<&str> = addresses
            .as_ref()
            .map(|addresses| addresses[index])
            .filter(|address| !address.is_empty());
        if let Some(address) = hostaddr.filter(|_| host.starts_with('/')) {
            return Err(format!(
                "host {host} is a Unix socket folder, but hostaddr {address} reaches the server over TCP, so the two can't go together; to use the socket, leave its hostaddr entry empty, or to use TCP, set host to the server's name"
            ));
        }
        servers.push(PostgresServer {
            host: match (*host, hostaddr) {
                ("", None) => PG_DEFAULT_HOST,
                (host, _) => host,
            },
            hostaddr,
            port: ports[index.min(ports.len() - 1)],
        });
    }
    Ok(servers)
}
