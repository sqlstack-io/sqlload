use crate::memory_budget::models::MemorySetting;
use crate::memory_budget::tests::helpers::loads::{refused_load, shared_loads};
use crate::memory_budget::tests::helpers::{GIB, MIB};
use crate::memory_budget::tests::test_types::{RefusedLoadTestCase, SharedLoadsTestCase};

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
fn given_a_shared_budget_when_the_load_sets_memory_limit_too_or_can_never_fit_then_its_plan_fails_before_it_loads()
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
            description: "the project's memory_limit with a shared budget",
            project: ("memory_limit = \"1GiB\"", ""),
            memory_limit: None,
            budget: 2 * GIB,
            expected_problem: "memory_limit and a shared memory budget both set this load's budget",
        },
        RefusedLoadTestCase {
            description: "two DuckDB targets' least shares past what the budget leaves",
            project: (
                "default_target = \"local\"",
                "[connections.other]\nkind = \"duckdb\"\ndatabase = \":memory:\"\n[targets.spare]\nconnection = \"other\"\nloader_schema = \"raw\"\n",
            ),
            memory_limit: None,
            budget: 600 * MIB,
            expected_problem: "and its 2 DuckDB targets' 488 MiB each; raise memory_limit to at least",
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
