//! Where and how a Postgres connection connects.

use crate::postgres_source::main::connection_address::connection_address;
use crate::postgres_source::models::PostgresAddress;
use crate::project::models::ProjectConfig;

/// Postgres connection `name`'s address and TLS settings, or why it has none; a connection listing several servers starts at the first, and its sessions pick among them in the run's pins.
pub fn postgres_address<'a>(
    project: &'a ProjectConfig,
    name: &'a str,
) -> Result<PostgresAddress<'a>, String> {
    let mut address = connection_address(name, project.connections.get(name))?;
    address.pins = Some((&project.postgres_servers, name));
    Ok(address)
}
