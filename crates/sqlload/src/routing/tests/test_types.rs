use crate::routing::models::{ReaderOffer, RouteOverrides, WriterAccepts};

pub(crate) struct PlanRouteTestCase {
    pub(crate) description: &'static str,
    pub(crate) reader: ReaderOffer,
    pub(crate) writer: WriterAccepts,
    pub(crate) overrides: RouteOverrides,
    /// The route's steps as they print.
    pub(crate) expected_steps: &'static [&'static str],
}

pub(crate) struct PlanRouteErrorTestCase {
    pub(crate) description: &'static str,
    pub(crate) reader: ReaderOffer,
    pub(crate) writer: WriterAccepts,
    pub(crate) overrides: RouteOverrides,
    pub(crate) expected_message: &'static str,
}

pub(crate) struct PlanRouteReasonTestCase {
    pub(crate) description: &'static str,
    pub(crate) reader: ReaderOffer,
    pub(crate) writer: WriterAccepts,
    /// How the route's reason starts.
    pub(crate) expected_reason: &'static str,
}

/// A planned files route, and whether the destination reads its files where they are or only loads them itself.
pub(crate) struct InPlaceRouteTestCase {
    pub(crate) description: &'static str,
    pub(crate) reader: ReaderOffer,
    pub(crate) writer: WriterAccepts,
    /// `(is_in_place, is_direct)`.
    pub(crate) expected_flags: (bool, bool),
}
