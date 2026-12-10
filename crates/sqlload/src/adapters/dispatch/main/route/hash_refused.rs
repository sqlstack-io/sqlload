//! Whether a destination hashes a files table's masked columns as it reads the files itself.

use crate::adapters::dispatch::models::Destination;
use crate::loader::models::TableSpec;
use crate::project::models::MaskMethod;

/// Why `destination` doesn't read `spec`'s files itself when the table hashes a masked column, so SQLLoad reads them: a caller's session hashes only rows SQLLoad sends; `None` otherwise.
pub fn hash_refused(destination: &Destination, spec: &TableSpec) -> Option<String> {
    let hashes = spec
        .masked
        .columns
        .values()
        .any(|method| *method == MaskMethod::Hash);
    (hashes && matches!(destination, Destination::Session(_)))
        .then(|| "a caller's session hashes masked columns as SQLLoad reads the files".to_owned())
}
