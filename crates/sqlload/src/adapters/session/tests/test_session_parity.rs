use crate::adapters::session::tests::helpers::parity_cases;

/// Every route SQLLoad's own connection to a warehouse takes, a caller's session given the same settings takes too, or `UNSUPPORTED_ROUTES` says why not; a declared route that no longer differs fails as well, so the list only shrinks.
#[test]
fn given_each_route_of_each_warehouse_when_a_callers_session_takes_it_then_it_matches_or_is_declared()
 {
    let test_cases = parity_cases().expect("every route's capability builds");
    for test_case in test_cases {
        assert_eq!(
            test_case.session.as_ref() != Ok(&test_case.own),
            test_case.expected_reason.is_some(),
            "{}: own {:?}, session {:?}, declared {:?}",
            test_case.description,
            test_case.own,
            test_case.session,
            test_case.expected_reason
        );
    }
}
