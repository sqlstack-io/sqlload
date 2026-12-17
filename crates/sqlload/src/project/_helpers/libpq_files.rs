//! libpq's connection service file and password file, read for Postgres connections as libpq reads them.

use std::path::{Path, PathBuf};

use sqlload_auth::connection_keys::main::connection_keys::connection_keys;
use sqlload_auth::connection_keys::models::KeyOwner;

use crate::postgres_source::models::PostgresAddress;
use crate::project::constants::{
    PASSFILE_ANY, PASSFILE_LOCAL_HOST, PASSFILE_MATCHED_FIELDS, PG_PASSFILE_NAME,
    PG_SERVICE_FILE_NAME, PG_SYSTEM_SERVICE_FILE_NAME, POSTGRES_INTEGER_KEYS, POSTGRES_KIND,
    WINDOWS_PG_FOLDER,
};

/// `value` with each Postgres connection's `service` filled in from libpq's service files, for the keys the connection doesn't set itself, and the password file libpq would read for it when it sets no password; `lookup` reads environment variables. Every problem, such as a service no file defines or one setting a key SQLLoad can't use, is returned.
pub(crate) fn with_libpq_files(
    mut value: toml::Value,
    lookup: &dyn Fn(&str) -> Option<String>,
) -> Result<toml::Value, Vec<String>> {
    let Some(toml::Value::Table(connections)) = value.get_mut("connections") else {
        return Ok(value);
    };
    let mut problems: Vec<String> = Vec::new();
    for (name, connection) in connections.iter_mut() {
        let toml::Value::Table(table) = connection else {
            continue;
        };
        if table.get("kind").and_then(toml::Value::as_str) != Some(POSTGRES_KIND) {
            continue;
        }
        let completed = with_service(std::mem::take(table), lookup)
            .and_then(|table| with_passfile(table, lookup));
        match completed {
            Ok(completed) => *table = completed,
            Err(problem) => problems.push(format!("[connections.{name}]: {problem}")),
        }
    }
    match problems.is_empty() {
        true => Ok(value),
        false => Err(problems),
    }
}

/// The service file a person keeps, as libpq finds it: `PGSERVICEFILE`, else `.pg_service.conf` in the home folder (`%APPDATA%\postgresql` on Windows).
fn user_service_file(lookup: &dyn Fn(&str) -> Option<String>) -> Option<PathBuf> {
    lookup("PGSERVICEFILE")
        .map(PathBuf::from)
        .or_else(|| user_folder(lookup).map(|folder| folder.join(PG_SERVICE_FILE_NAME)))
}

/// The folder libpq keeps a person's files in: the home folder, or `%APPDATA%\postgresql` on Windows.
fn user_folder(lookup: &dyn Fn(&str) -> Option<String>) -> Option<PathBuf> {
    match cfg!(windows) {
        true => lookup("APPDATA").map(|folder| Path::new(&folder).join(WINDOWS_PG_FOLDER)),
        false => lookup("HOME").map(PathBuf::from),
    }
}

/// `connection` with the keys of its `service` it doesn't set, from the person's service file, else the system's in `PGSYSCONFDIR`.
fn with_service(
    mut connection: toml::Table,
    lookup: &dyn Fn(&str) -> Option<String>,
) -> Result<toml::Table, String> {
    let Some(service) = connection.get("service").and_then(toml::Value::as_str) else {
        return Ok(connection);
    };
    let service = service.to_owned();
    let files: Vec<PathBuf> = user_service_file(lookup)
        .into_iter()
        .chain(
            lookup("PGSYSCONFDIR")
                .map(|folder| Path::new(&folder).join(PG_SYSTEM_SERVICE_FILE_NAME)),
        )
        .collect();
    let mut found: Option<(&PathBuf, Vec<(String, String)>)> = None;
    for file in &files {
        if let Some(section) = service_section(file, &service) {
            found = Some((file, section));
            break;
        }
    }
    let Some((file, section)) = found else {
        let searched: Vec<String> = files
            .iter()
            .map(|file| file.display().to_string())
            .collect();
        return Err(format!(
            "service {service:?} is defined in none of the service files libpq reads ({})",
            searched.join(", ")
        ));
    };
    let keys = connection_keys(POSTGRES_KIND);
    for (key, text) in section {
        let owner = keys
            .iter()
            .find(|known| known.key == key)
            .map(|known| known.owner);
        match owner {
            Some(KeyOwner::Connection | KeyOwner::NotYetInSqlBuild) => {}
            Some(KeyOwner::NotYetInSqlLoad | KeyOwner::SqlBuild) => {
                return Err(format!(
                    "service {service:?} in {} sets {key}, a postgres connection key SQLLoad can't use yet",
                    file.display()
                ));
            }
            None => {
                return Err(format!(
                    "service {service:?} in {} sets {key}, which is not a libpq connection key",
                    file.display()
                ));
            }
        }
        if !connection.contains_key(&key) {
            let typed = typed_value(&key, text).map_err(|reason| {
                format!(
                    "service {service:?} in {} sets {key}: {reason}",
                    file.display()
                )
            })?;
            connection.insert(key, typed);
        }
    }
    Ok(connection)
}

/// The `key = value` lines of `service`'s section in the service file `file`, or `None` when the file is missing or has no such section.
fn service_section(file: &Path, service: &str) -> Option<Vec<(String, String)>> {
    let text = match std::fs::read_to_string(file) {
        Ok(text) => text,
        Err(error) => {
            tracing::debug!(%error, file = %file.display(), "no service file to read");
            return None;
        }
    };
    let header = format!("[{service}]");
    let mut lines = text.lines().map(str::trim);
    lines.find(|line| *line == header)?;
    let section: Vec<(String, String)> = lines
        .take_while(|line| !line.starts_with('['))
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .filter_map(|line| line.split_once('='))
        .map(|(key, text)| (key.trim().to_owned(), text.trim().to_owned()))
        .collect();
    Some(section)
}

/// A service file's `text` for `key` as the connection table holds it: a number for libpq's numeric keys, else text.
fn typed_value(key: &str, text: String) -> Result<toml::Value, String> {
    if !POSTGRES_INTEGER_KEYS.contains(&key) {
        return Ok(toml::Value::String(text));
    }
    match text.parse::<i64>() {
        Ok(number) => Ok(toml::Value::Integer(number)),
        Err(error) => Err(format!("{text:?} is not a whole number ({error})")),
    }
}

/// `connection` with the password file libpq would read for it in `passfile`, when it sets no password: its own `passfile`, else `PGPASSFILE`, else `.pgpass` in the home folder (`%APPDATA%\\postgresql\\pgpass.conf` on Windows). The file is matched only when a session connects, against the database it connects to, which a target may change. An empty path is unset. As in libpq, a missing file is skipped, and so is a folder or other non-file, with a warning; so is an unreadable `PGPASSFILE` or default file, so a machine-level file never fails a run. A `passfile` the connection names is stricter than libpq, which skips it too: one that exists but can't be opened is a problem, so a wrong permission doesn't silently drop the password it points at.
fn with_passfile(
    mut connection: toml::Table,
    lookup: &dyn Fn(&str) -> Option<String>,
) -> Result<toml::Table, String> {
    if connection.contains_key("password")
        || connection
            .get("passfile")
            .is_some_and(|value| !value.is_str())
    {
        return Ok(connection);
    }
    let named = connection
        .get("passfile")
        .and_then(toml::Value::as_str)
        .filter(|path| !path.is_empty())
        .map(PathBuf::from);
    let found = named
        .clone()
        .or_else(|| {
            lookup("PGPASSFILE")
                .filter(|path| !path.is_empty())
                .map(PathBuf::from)
        })
        .or_else(|| user_folder(lookup).map(|folder| folder.join(PG_PASSFILE_NAME)));
    let Some(file) = found else {
        return Ok(connection);
    };
    let usable = match std::fs::metadata(&file) {
        Err(error) => {
            tracing::debug!(%error, file = %file.display(), "no password file to read");
            false
        }
        Ok(found) if !found.is_file() => {
            tracing::warn!(file = %file.display(), "the password file is not a plain file, so it is ignored");
            false
        }
        Ok(_) => match (std::fs::File::open(&file), &named) {
            (Ok(_), _) => true,
            (Err(error), Some(_)) => {
                return Err(format!(
                    "passfile {} can't be read: {error}",
                    file.display()
                ));
            }
            (Err(error), None) => {
                tracing::debug!(%error, file = %file.display(), "the password file can't be read");
                false
            }
        },
    };
    match usable {
        true => {
            connection.insert(
                "passfile".to_owned(),
                toml::Value::String(file.display().to_string()),
            );
        }
        false if named.is_some() => {
            connection.remove("passfile");
        }
        false => {}
    }
    Ok(connection)
}

/// The password `file` gives a session at `address`, as libpq reads it: the first line matching its host, port, database and user, with `localhost` for a Unix socket host; `None` when no line matches, the file can't be read, or others can read it, which libpq refuses.
pub(crate) fn passfile_password(file: &Path, address: &PostgresAddress<'_>) -> Option<String> {
    let text = match std::fs::read_to_string(file) {
        Ok(text) => text,
        Err(error) => {
            tracing::debug!(%error, file = %file.display(), "no password file to read");
            return None;
        }
    };
    if !private_file(file) {
        tracing::warn!(file = %file.display(), "the password file is readable by other users, so it is ignored, as libpq ignores it; make it readable only by you (chmod 0600)");
        return None;
    }
    let host = match address.host {
        host if host.is_empty() || host.starts_with('/') => PASSFILE_LOCAL_HOST,
        host => host,
    };
    let wanted = [
        host.to_owned(),
        address.port.to_string(),
        address.database.to_owned(),
        address.user.to_owned(),
    ];
    text.lines()
        .filter(|line| !line.trim().is_empty() && !line.starts_with('#'))
        .filter_map(passfile_line)
        .find(|(fields, _)| matches_fields(fields, &wanted))
        .map(|(_, password)| password)
}

/// Whether each field of a password file line matches the wanted value: `None`, an unescaped `*`, matches any.
fn matches_fields(fields: &[Option<String>], wanted: &[String]) -> bool {
    fields
        .iter()
        .zip(wanted)
        .all(|(field, value)| field.as_ref().is_none_or(|field| field == value))
}

/// A password file line's host, port, database and user, each `None` for an unescaped `*`, and its password, which ends at the next unescaped `:`, as libpq reads it; `None` for a line with fewer fields. A backslash escapes the character after it, so `\*` is a literal `*`.
fn passfile_line(line: &str) -> Option<(Vec<Option<String>>, String)> {
    let mut fields: Vec<Option<String>> = Vec::new();
    let mut field = String::new();
    let mut escaped = false;
    let mut characters = line.chars();
    while let Some(character) = characters.next() {
        match character {
            '\\' => {
                field.extend(characters.next());
                escaped = true;
            }
            ':' if fields.len() == PASSFILE_MATCHED_FIELDS => break,
            ':' => {
                let any = !escaped && field == PASSFILE_ANY;
                let taken = std::mem::take(&mut field);
                fields.push((!any).then_some(taken));
                escaped = false;
            }
            other => field.push(other),
        }
    }
    (fields.len() == PASSFILE_MATCHED_FIELDS).then_some((fields, field))
}

/// Whether only its owner can read `file`, which libpq requires of a password file on Unix.
fn private_file(file: &Path) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::metadata(file).is_ok_and(|metadata| metadata.permissions().mode() & 0o077 == 0)
    }
    #[cfg(not(unix))]
    {
        let _ = file;
        true
    }
}
