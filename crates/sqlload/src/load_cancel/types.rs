//! The pieces of a load's cancel.

/// An interrupt a table's connection registered, and whether it outlasts the table's close: a source's, whose reads a table may go on with after its load closed (see [`TableCancel::quiet`](crate::load_cancel::models::TableCancel::quiet)).
pub(crate) type Interrupt = (Box<dyn FnOnce() + Send>, bool);
