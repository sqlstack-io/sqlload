use crate::memory_budget::models::MemorySetting;
use crate::memory_budget::tests::helpers::loads::{library_load, refused_load, shared_loads};
use crate::memory_budget::tests::helpers::{GIB, MIB};
use crate::memory_budget::tests::test_types::{
    LibraryLoadTestCase, RefusedLoadTestCase, SharedLoadsTestCase,
};

#[test]
fn given_two_loads_sharing_one_budget_when_they_run_at_once_into_duckdb_then_the_second_waits_only_when_both_dont_fit_and_both_load_their_rows()
-> Result<(), String> {
    let test_cases = [
        SharedLoadsTestCase {
            description: "at concurrency 1 each load's one table takes the whole budget: the second waits until the first is done",
            rows: (3, 5),
            concurrency: 1,
            expected_loads: ((3, 5), &["Waiting", "Resumed", "reserved at the end: 0"]),
            expected_peak_runs: 1,
        },
        SharedLoadsTestCase {
            description: "at concurrency 4 each load's one table takes a quarter of what the DuckDB share leaves: both load at once",
            rows: (2, 4),
            concurrency: 4,
            expected_loads: ((2, 4), &["reserved at the end: 0"]),
            expected_peak_runs: 2,
        },
    ];
    for test_case in test_cases {
        let (outcomes, rows, trace, peak_runs) = shared_loads(&test_case)?;
        let trace: Vec<&str> = (trace.iter())
            .map(|line| {
                line.split_once(" {")
                    .map_or(line.as_str(), |(name, _)| name)
            })
            .collect();
        assert_eq!(
            outcomes,
            (
                Ok(vec![Ok(test_case.rows.0 as u64)]),
                Ok(vec![Ok(test_case.rows.1 as u64)])
            ),
            "{}",
            test_case.description
        );
        assert_eq!(
            (rows, trace.as_slice()),
            test_case.expected_loads,
            "{}",
            test_case.description
        );
        assert_eq!(
            peak_runs, test_case.expected_peak_runs,
            "{}",
            test_case.description
        );
    }
    Ok(())
}

#[test]
fn given_a_shared_budget_when_the_load_sets_the_memory_limit_flag_or_can_never_fit_then_its_plan_fails_before_it_loads()
 {
    let test_cases = [
        RefusedLoadTestCase {
            description: "--memory-limit with a shared budget",
            project: ("", ""),
            memory_limit: Some(MemorySetting::Limit(GIB)),
            budget: 2 * GIB,
            expected_problem: "--memory-limit and a shared memory budget both set this load's budget",
        },
        RefusedLoadTestCase {
            description: "two DuckDB targets' least shares past what the budget leaves",
            project: (
                "default_target = \"local\"",
                "[connections.other]\nkind = \"duckdb\"\ndatabase = \":memory:\"\n[targets.spare]\nconnection = \"other\"\nloader_schema = \"raw\"\n",
            ),
            memory_limit: None,
            budget: 600 * MIB,
            expected_problem: "can't hold this load even alone",
        },
    ];
    for test_case in test_cases {
        let refused = refused_load(&test_case);
        assert!(
            refused
                .as_ref()
                .is_err_and(|problems| problems.contains(test_case.expected_problem)),
            "{}: {refused:?}",
            test_case.description
        );
    }
}

#[test]
fn given_a_duckdb_target_opened_at_its_own_memory_limit_above_its_share_when_loading_through_the_library_then_the_reservation_covers_it()
-> Result<(), String> {
    let test_cases = [
        LibraryLoadTestCase {
            description: "a budget past what DuckDB opened with: the load reserves at least that, and loads",
            budget: |opened| (opened + 2 * GIB, None),
            expected_outcome: Ok(1),
            expected_covered: true,
        },
        LibraryLoadTestCase {
            description: "a budget under what DuckDB opened with: the plan fails at once, saying so",
            budget: |opened| (opened - 1, None),
            expected_outcome: Err("what it opened with"),
            expected_covered: false,
        },
    ];
    for test_case in test_cases {
        let (outcome, covered) = library_load(&test_case)?;
        assert!(
            match test_case.expected_outcome {
                Ok(rows) => outcome == Ok(rows),
                Err(phrase) => outcome
                    .as_ref()
                    .is_err_and(|problem| problem.contains(phrase)),
            },
            "{}: {outcome:?}",
            test_case.description
        );
        assert_eq!(
            covered, test_case.expected_covered,
            "{}",
            test_case.description
        );
    }
    Ok(())
}

#[test]
fn given_a_project_memory_limit_under_a_shared_budget_when_loading_through_the_library_then_it_caps_the_loads_reservation_and_fails_only_under_its_least()
-> Result<(), String> {
    let test_cases = [
        LibraryLoadTestCase {
            description: "memory_limit 512 MiB past what DuckDB opened with, under a budget 4 GiB past it: the load reserves within the cap, and loads",
            budget: |opened| (opened + 4 * GIB, Some(opened + 512 * MIB)),
            expected_outcome: Ok(1),
            expected_covered: true,
        },
        LibraryLoadTestCase {
            description: "memory_limit 100 MiB: under the load's least, so its plan fails, naming the cap",
            budget: |opened| (opened + 4 * GIB, Some(100 * MIB)),
            expected_outcome: Err(
                "the project's 100 MiB memory_limit caps this load's part of the ",
            ),
            expected_covered: false,
        },
    ];
    for test_case in test_cases {
        let (outcome, covered) = library_load(&test_case)?;
        assert!(
            match test_case.expected_outcome {
                Ok(rows) => outcome == Ok(rows),
                Err(phrase) => outcome
                    .as_ref()
                    .is_err_and(|problem| problem.contains(phrase)),
            },
            "{}: {outcome:?}",
            test_case.description
        );
        assert_eq!(
            covered, test_case.expected_covered,
            "{}",
            test_case.description
        );
    }
    Ok(())
}
