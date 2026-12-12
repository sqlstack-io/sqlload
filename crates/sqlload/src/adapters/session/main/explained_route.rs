//! Say why a caller's session has SQLLoad read files that SQLLoad's own connection could have the warehouse read in place.

use crate::adapters::dispatch::models::Destination;
use crate::adapters::session::_helpers::unsupported_reason::unsupported_reason;
use crate::routing::constants::SESSION_READS_BECAUSE;
use crate::routing::models::Route;

/// `route`, with the reason `UNSUPPORTED_ROUTES` declares when `destination` is a caller's session that reads through SQLLoad a files table SQLLoad's own connection could leave in place (`in_place_files`).
pub fn explained_route(destination: &Destination, in_place_files: bool, route: Route) -> Route {
    match destination {
        Destination::Session(session) if in_place_files && !route.is_direct() => {
            match unsupported_reason(session) {
                Some(reason) => Route {
                    reason: format!("{SESSION_READS_BECAUSE} {reason}"),
                    ..route
                },
                None => route,
            }
        }
        _ => route,
    }
}
