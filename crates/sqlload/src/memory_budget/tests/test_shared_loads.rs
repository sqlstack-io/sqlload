use crate::memory_budget::models::MemorySetting;
use crate::memory_budget::tests::helpers::loads::{
    cancelled_load, library_load, refused_load, shared_loads,
};
use crate::memory_budget::tests::helpers::{GIB, MIB};
use crate::memory_budget::tests::test_types::{
    CancelledLoadTestCase, LibraryLoadTestCase, RefusedLoadTestCase, SharedLoadsTestCase,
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
fn given_a_duckdb_target_opened_at_its_own_memory_limit_when_loading_through_the_library_under_a_shared_budget_then_it_loads_within_the_share_it_reserved()
-> Result<(), String> {
    let test_cases = [
        LibraryLoadTestCase {
            description: "a 2 GiB budget, far under the 160% of memory DuckDB opened at would need: the load reserves its share, DuckDB takes it, and the load loads",
            budget: (2 * GIB, None),
            expected_outcome: Ok(1),
            expected_held: (true, true),
        },
        LibraryLoadTestCase {
            description: "memory_limit 1 GiB under a 4 GiB budget: the load reserves within the cap, DuckDB takes the capped share, and the load loads",
            budget: (4 * GIB, Some(GIB)),
            expected_outcome: Ok(1),
            expected_held: (true, true),
        },
        LibraryLoadTestCase {
            description: "memory_limit 100 MiB: under the load's least, so its plan fails, naming the cap",
            budget: (4 * GIB, Some(100 * MIB)),
            expected_outcome: Err(
                "the project's 100 MiB memory_limit caps this load's part of the ",
            ),
            expected_held: (true, false),
        },
    ];
    for test_case in test_cases {
        let (outcome, within, share) = library_load(&test_case)?;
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
            (within, share),
            test_case.expected_held,
            "{}",
            test_case.description
        );
    }
    Ok(())
}

#[test]
fn given_a_load_waiting_for_a_shared_budget_when_its_future_is_dropped_then_it_stops_waiting_without_resuming_and_its_runtime_shuts_down()
-> Result<(), String> {
    let test_cases = [CancelledLoadTestCase {
        description: "the second load is dropped as it waits: its runtime shuts down at once, it never resumes or reserves, and the first loads",
        expected_trace: &[
            "the second's runtime shut down while the first held the budget: Ok(Ok(\"it was dropped while waiting\"))",
            "Waiting",
            "the first loaded Ok([Ok(3)])",
            "reserved at the end: 0",
            "most reserved at once, in the first's reservations: 1",
        ],
    }];
    for test_case in test_cases {
        assert_eq!(
            cancelled_load(&test_case)?,
            test_case.expected_trace,
            "{}",
            test_case.description
        );
    }
    Ok(())
}
