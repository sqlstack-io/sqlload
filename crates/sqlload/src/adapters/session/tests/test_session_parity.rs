use crate::adapters::session::tests::helpers::parity_cases;

/// Every route SQLLoad's own connection to a warehouse takes, a caller's session given the same
/// settings takes too, or `UNSUPPORTED_ROUTES` says why not; a declared route that no longer
/// differs fails as well, so the list only shrinks. Prints every case that breaks, not only the first.
#[test]
fn given_each_route_of_each_warehouse_when_a_callers_session_takes_it_then_it_matches_or_is_declared()
 {
    let test_cases = parity_cases().unwrap_or_else(|error| panic!("{error}"));
    let broken: Vec<String> = test_cases
        .iter()
        .filter_map(|test_case| {
            let differs = test_case.session.as_ref() != Ok(&test_case.own);
            match (differs, test_case.expected_reason) {
                (true, None) => Some(format!(
                    "{}: undeclared: own {:?}, session {:?}",
                    test_case.description, test_case.own, test_case.session
                )),
                (false, Some(_)) => Some(format!(
                    "{}: declared unsupported but the session matches",
                    test_case.description
                )),
                _ => None,
            }
        })
        .collect();
    assert!(broken.is_empty(), "{}", broken.join("\n"));
}
