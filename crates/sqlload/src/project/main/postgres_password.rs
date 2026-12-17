//! The password a Postgres session signs in with.

use crate::postgres_source::models::PostgresAddress;
use crate::project::_helpers::libpq_files::passfile_password;

/// The password a session at `address` signs in with: the connection's own, else the one its password file gives for the host, port, database and user the session uses, as libpq picks it.
pub fn postgres_password(address: &PostgresAddress<'_>) -> Option<String> {
    match (address.password, address.passfile) {
        (Some(password), _) => Some(password.to_owned()),
        (None, Some(file)) => passfile_password(file, address),
        (None, None) => None,
    }
}
