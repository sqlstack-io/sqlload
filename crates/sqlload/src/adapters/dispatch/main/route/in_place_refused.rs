//! Whether a destination reached through a caller's session can read a files table's files itself.

use crate::adapters::clickhouse::models::ClickHouseLink;
use crate::adapters::dispatch::models::Destination;
use crate::adapters::session::models::Primitive;
use crate::loader::models::TableSpec;
use crate::project::models::MaskMethod;

/// Why `destination` doesn't read `spec`'s files itself through a caller's session, so SQLLoad reads them: the session hashes masked columns only in rows SQLLoad sends, or a ClickHouse session cannot report the rows an `INSERT ... SELECT` wrote (`write_rows`), which every in-place read checks; `None` otherwise.
pub fn in_place_refused(destination: &Destination, spec: &TableSpec) -> Option<String> {
    let hashes = spec
        .masked
        .columns
        .values()
        .any(|method| *method == MaskMethod::Hash);
    match destination {
        Destination::Session(_) if hashes => {
            Some("a caller's session hashes masked columns as SQLLoad reads the files".to_owned())
        }
        Destination::ClickHouse(clickhouse) => match &clickhouse.link {
            ClickHouseLink::Caller(session)
                if !session.connection.caller.supports(Primitive::WriteRows) =>
            {
                Some("the caller's ClickHouse session does not implement write_rows, which reports the rows ClickHouse reads from S3".to_owned())
            }
            _ => None,
        },
        _ => None,
    }
}
