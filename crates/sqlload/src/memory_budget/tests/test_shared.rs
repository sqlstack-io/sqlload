use crate::memory_budget::_helpers::limit::memory_limit;
use crate::memory_budget::_helpers::plan_budget::detected_share;
use crate::memory_budget::constants::RUN_STOP_GRACE;
use crate::memory_budget::models::{BudgetOrigin, LimitOrigin, MemoryLimit, MemorySetting};
use crate::memory_budget::tests::helpers::{
    GIB, MIB, capped_plan, conflicting_memory, default_budgets, fails, grace_watch, impossible_run,
    panics, release_trace, remeasured_wait, reserved_plan, settable_share, share_of, shared_watch,
    snapshots_in_callback, step_readings, wait_trace,
};
use crate::memory_budget::tests::test_types::{
    CallbackSnapshotTestCase, CappedTestCase, ConflictTestCase, DefaultBudgetTestCase,
    DetectedShareTestCase, GraceWatchTestCase, ImpossibleTestCase, ReleaseTestCase,
    RemeasureTestCase, ReserveTestCase, SettableShareTestCase, SharedWatchTestCase, StepsTestCase,
    WaitTestCase,
};

/// Why a run setting `--memory-limit` can't share a budget.
const FLAG_CONFLICT: &str = "--memory-limit and a shared memory budget both set this load's budget; set only one: the shared budget keeps the process's loads within it together, and the project's memory_limit caps the load's part of it";

/// Why a run whose project's `memory_limit` is 32 MiB can't reserve from a budget of 1 GiB.
const UNDER_LEAST: &str = "the project's 32 MiB memory_limit caps this load's part of the 1 GiB shared memory budget under the 64 MiB it needs at the least: one table's 64 MiB; raise memory_limit to at least 64MiB";

#[test]
fn given_runs_reserving_from_a_shared_budget_when_memory_is_short_then_a_run_takes_fewer_tables_down_to_one_of_what_is_left()
 {
    let test_cases = [
        ReserveTestCase {
            description: "alone, a run of 4 tables at concurrency 4 takes the whole budget",
            before: &[],
            run: (0, 4, 4),
            expected_plan: (256 * MIB, 4, GIB),
        },
        ReserveTestCase {
            description: "a run of one table reserves one table's share, not its concurrency's",
            before: &[],
            run: (0, 4, 1),
            expected_plan: (256 * MIB, 1, 256 * MIB),
        },
        ReserveTestCase {
            description: "with 768 MiB reserved, a run of 4 tables gets the one share left",
            before: &[(0, 4, 3)],
            run: (0, 4, 4),
            expected_plan: (256 * MIB, 1, 256 * MIB),
        },
        ReserveTestCase {
            description: "with 896 MiB reserved, a run whose share is 512 MiB gets one table of the 128 MiB left",
            before: &[(0, 8, 7)],
            run: (0, 2, 2),
            expected_plan: (128 * MIB, 1, 128 * MIB),
        },
        ReserveTestCase {
            description: "with 960 MiB reserved, the last 64 MiB still holds one table",
            before: &[(0, 16, 15)],
            run: (0, 1, 1),
            expected_plan: (64 * MIB, 1, 64 * MIB),
        },
        ReserveTestCase {
            description: "a DuckDB target's least share of 512MB comes first, the tables share the rest",
            before: &[],
            run: (1, 4, 4),
            expected_plan: (140_435_456, 4, GIB),
        },
        ReserveTestCase {
            description: "with 256 MiB reserved, the DuckDB share and 2 of 4 tables fit",
            before: &[(0, 4, 1)],
            run: (1, 4, 4),
            expected_plan: (140_435_456, 2, 512_000_000 + 2 * 140_435_456),
        },
    ];
    for test_case in test_cases {
        let before: u64 = (test_case.before.iter())
            .map(|(_, concurrency, tables)| GIB / *concurrency as u64 * *tables as u64)
            .sum();
        assert_eq!(
            reserved_plan(&test_case),
            (test_case.expected_plan, before + test_case.expected_plan.2),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_two_runs_sharing_a_budget_too_small_for_both_when_the_second_reserves_then_it_waits_and_resumes_once_the_first_releases()
 {
    let test_cases = [
        WaitTestCase {
            description: "a run of one table waits for its 64 MiB, then plans the whole budget",
            second: (0, 1, 1),
            expected_trace: &[
                "Waiting { needed: 67108864, free: 0 }",
                "reserved while the first holds: false",
                "the first released",
                "Resumed",
                "the second reserved Ok(Ok((1073741824, 1, 1073741824)))",
                "heard more: false",
                "reserved at the end: 0",
            ],
        },
        WaitTestCase {
            description: "a run with a DuckDB target waits for its 512MB share and one table",
            second: (1, 4, 4),
            expected_trace: &[
                "Waiting { needed: 579108864, free: 0 }",
                "reserved while the first holds: false",
                "the first released",
                "Resumed",
                "the second reserved Ok(Ok((140435456, 4, 1073741824)))",
                "heard more: false",
                "reserved at the end: 0",
            ],
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            wait_trace(&test_case),
            test_case.expected_trace,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_run_holding_a_reservation_when_it_fails_or_panics_then_the_reservation_is_released_and_a_waiting_run_resumes()
 {
    let test_cases = [
        ReleaseTestCase {
            description: "the holding run returns an error",
            end: fails,
            expected_trace: &[
                "the holder reserved: Ok(())",
                "Waiting { needed: 67108864, free: 0 }",
                "the holder ended: Ok(Err(\"the load failed\"))",
                "Resumed",
                "the waiting run reserved Ok(Ok(1073741824))",
                "reserved at the end: 0",
            ],
        },
        ReleaseTestCase {
            description: "the holding run panics",
            end: panics,
            expected_trace: &[
                "the holder reserved: Ok(())",
                "Waiting { needed: 67108864, free: 0 }",
                "the holder ended: Err(\"panicked\")",
                "Resumed",
                "the waiting run reserved Ok(Ok(1073741824))",
                "reserved at the end: 0",
            ],
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            release_trace(&test_case),
            test_case.expected_trace,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_run_whose_least_plan_exceeds_the_shared_budget_when_it_reserves_then_it_fails_at_once_without_waiting()
 {
    let test_cases = [
        ImpossibleTestCase {
            description: "two DuckDB targets' least shares and a table, while another run holds the whole budget",
            duckdb: 2,
            others: 1,
            expected_failure: (
                Err(
                    "the 1 GiB shared memory budget can't hold this load even alone: past the 0 bytes SQLLoad holds, it needs at the least one table's 64 MiB and its 2 DuckDB targets' 488 MiB each; raise the shared memory budget to at least 1.1GiB",
                ),
                false,
            ),
        },
        ImpossibleTestCase {
            description: "three DuckDB targets, with nothing reserved",
            duckdb: 3,
            others: 0,
            expected_failure: (
                Err(
                    "the 1 GiB shared memory budget can't hold this load even alone: past the 0 bytes SQLLoad holds, it needs at the least one table's 64 MiB and its 3 DuckDB targets' 488 MiB each; raise the shared memory budget to at least 1.5GiB",
                ),
                false,
            ),
        },
    ];
    for test_case in test_cases {
        let ((failure, waited), planned) = impossible_run(&test_case);
        let expected = test_case.expected_failure.0.map_err(str::to_owned);
        assert_eq!(
            (&failure, waited),
            (&expected, test_case.expected_failure.1),
            "{}",
            test_case.description
        );
        assert_eq!(
            planned,
            expected.err(),
            "{}: plan names the same problem before the load",
            test_case.description
        );
    }
}

#[test]
fn given_a_shared_budget_when_the_project_sets_memory_limit_or_the_run_sets_the_flag_then_the_project_caps_its_part_and_the_flag_fails_the_plan()
 {
    let test_cases = [
        ConflictTestCase {
            description: "the project's memory_limit of 512 MiB caps the run's part: 4 tables of 128 MiB, and the line says so",
            set: Some((MemorySetting::Limit(512 * MIB), BudgetOrigin::Setting)),
            expected_memory: (
                None,
                Some(
                    "1 GiB budget (shared with this process's other loads, 512 MiB of it reserved for this one, at most its memory_limit of 512 MiB); 0 bytes held before loading; 128 MiB per table, 4 at once",
                ),
                512 * MIB,
            ),
        },
        ConflictTestCase {
            description: "a memory_limit above the shared budget caps nothing: the run reserves all of it",
            set: Some((MemorySetting::Limit(4 * GIB), BudgetOrigin::Setting)),
            expected_memory: (
                None,
                Some(
                    "1 GiB budget (shared with this process's other loads, 1 GiB of it reserved for this one, at most its memory_limit of 4 GiB); 0 bytes held before loading; 256 MiB per table, 4 at once",
                ),
                GIB,
            ),
        },
        ConflictTestCase {
            description: "a memory_limit under one table's 64 MiB fails the plan, naming both",
            set: Some((MemorySetting::Limit(32 * MIB), BudgetOrigin::Setting)),
            expected_memory: (Some(UNDER_LEAST), None, 0),
        },
        ConflictTestCase {
            description: "the project's memory_limit = \"off\" caps nothing",
            set: Some((MemorySetting::Off, BudgetOrigin::Setting)),
            expected_memory: (
                None,
                Some(
                    "1 GiB budget (shared with this process's other loads, 1 GiB of it reserved for this one); 0 bytes held before loading; 256 MiB per table, 4 at once",
                ),
                GIB,
            ),
        },
        ConflictTestCase {
            description: "--memory-limit fails the plan and reserves nothing",
            set: Some((MemorySetting::Limit(GIB), BudgetOrigin::Flag)),
            expected_memory: (Some(FLAG_CONFLICT), None, 0),
        },
        ConflictTestCase {
            description: "neither: the run reserves, and plan's line says from what",
            set: None,
            expected_memory: (
                None,
                Some(
                    "1 GiB budget (shared with this process's other loads, 1 GiB of it reserved for this one); 0 bytes held before loading; 256 MiB per table, 4 at once",
                ),
                GIB,
            ),
        },
    ];
    for test_case in test_cases {
        let (memory, planned) = conflicting_memory(&test_case);
        assert_eq!(
            memory,
            (
                test_case.expected_memory.0.map(str::to_owned),
                test_case.expected_memory.1.map(str::to_owned),
                test_case.expected_memory.2
            ),
            "{}",
            test_case.description
        );
        assert_eq!(
            planned,
            test_case.expected_memory.0.map(str::to_owned),
            "{}: plan names it too",
            test_case.description
        );
    }
}

#[test]
fn given_a_duckdb_target_whose_memory_limit_cant_be_set_opened_above_its_share_when_a_run_reserves_then_the_reservation_counts_what_it_opened_with()
 {
    let test_cases = [
        CappedTestCase {
            description: "not opened yet: its share, 30% of the budget, and one table of a quarter of the rest",
            budget: 4 * GIB,
            opened: &[0],
            cap: None,
            run: (4, 1),
            expected_plan: Ok((751_619_277, 1, 1_288_490_188 + 751_619_277)),
        },
        CappedTestCase {
            description: "opened at 1 GiB, under its 1.2 GiB share: its share",
            budget: 4 * GIB,
            opened: &[GIB],
            cap: None,
            run: (4, 1),
            expected_plan: Ok((751_619_277, 1, 1_288_490_188 + 751_619_277)),
        },
        CappedTestCase {
            description: "opened at 2 GiB, above its share: 2 GiB, and the tables share the other 2 GiB",
            budget: 4 * GIB,
            opened: &[2 * GIB],
            cap: None,
            run: (4, 1),
            expected_plan: Ok((512 * MIB, 1, 2 * GIB + 512 * MIB)),
        },
        CappedTestCase {
            description: "opened at 3.5 GiB: 4 tables share the 512 MiB left",
            budget: 4 * GIB,
            opened: &[3584 * MIB],
            cap: None,
            run: (4, 4),
            expected_plan: Ok((128 * MIB, 4, 4 * GIB)),
        },
        CappedTestCase {
            description: "two targets, one opened at 2 GiB: it counts 2 GiB, the other its share",
            budget: 4 * GIB,
            opened: &[2 * GIB, 0],
            cap: None,
            run: (4, 1),
            expected_plan: Ok((375_809_638, 1, 2 * GIB + 644_245_094 + 375_809_638)),
        },
        CappedTestCase {
            description: "opened at the whole budget: no table fits, and the run fails at once, saying what it opened with",
            budget: 4 * GIB,
            opened: &[4 * GIB],
            cap: None,
            run: (4, 1),
            expected_plan: Err(
                "the 4 GiB shared memory budget can't hold this load even alone: past the 0 bytes SQLLoad holds, it needs at the least one table's 64 MiB and its DuckDB targets' 4 GiB (the more of each one's least 488 MiB and what it opened with); raise the shared memory budget to at least 4.1GiB",
            ),
        },
    ];
    for test_case in test_cases {
        let (reserved, planned) = capped_plan(&test_case);
        assert_eq!(
            reserved,
            test_case.expected_plan.map_err(str::to_owned),
            "{}",
            test_case.description
        );
        assert_eq!(
            planned,
            test_case.expected_plan.err().map(str::to_owned),
            "{}: plan names it too",
            test_case.description
        );
    }
}

#[test]
fn given_a_project_memory_limit_under_a_shared_budget_when_a_run_reserves_then_it_reserves_at_most_that_and_fails_only_under_its_least()
 {
    let test_cases = [
        CappedTestCase {
            description: "a cap of 1 GiB: 4 tables of 256 MiB, not of 1 GiB",
            budget: 4 * GIB,
            opened: &[],
            cap: Some(GIB),
            run: (4, 4),
            expected_plan: Ok((256 * MIB, 4, GIB)),
        },
        CappedTestCase {
            description: "a cap above the budget: the budget",
            budget: 4 * GIB,
            opened: &[],
            cap: Some(8 * GIB),
            run: (4, 4),
            expected_plan: Ok((GIB, 4, 4 * GIB)),
        },
        CappedTestCase {
            description: "a cap of 1 GiB with a DuckDB target: its least 512MB share, the tables the rest",
            budget: 4 * GIB,
            opened: &[0],
            cap: Some(GIB),
            run: (4, 4),
            expected_plan: Ok((140_435_456, 4, GIB)),
        },
        CappedTestCase {
            description: "a cap under one table's 64 MiB fails, naming both",
            budget: 4 * GIB,
            opened: &[],
            cap: Some(32 * MIB),
            run: (4, 4),
            expected_plan: Err(
                "the project's 32 MiB memory_limit caps this load's part of the 4 GiB shared memory budget under the 64 MiB it needs at the least: one table's 64 MiB; raise memory_limit to at least 64MiB",
            ),
        },
        CappedTestCase {
            description: "a cap of 1 GiB under a DuckDB target opened at 2 GiB fails, naming both",
            budget: 4 * GIB,
            opened: &[2 * GIB],
            cap: Some(GIB),
            run: (4, 4),
            expected_plan: Err(
                "the project's 1 GiB memory_limit caps this load's part of the 4 GiB shared memory budget under the 2.1 GiB it needs at the least: one table's 64 MiB and its DuckDB targets' 2 GiB (the more of each one's least 488 MiB and what it opened with); raise memory_limit to at least 2.1GiB",
            ),
        },
    ];
    for test_case in test_cases {
        let (reserved, planned) = capped_plan(&test_case);
        assert_eq!(
            reserved,
            test_case.expected_plan.map_err(str::to_owned),
            "{}",
            test_case.description
        );
        assert_eq!(
            planned,
            test_case.expected_plan.err().map(str::to_owned),
            "{}: plan names it too",
            test_case.description
        );
    }
}

#[test]
fn given_reservations_taken_and_released_when_reading_the_snapshot_then_its_peaks_are_the_most_held_at_once()
 {
    let test_cases = [
        StepsTestCase {
            description: "two at once, one replacing the first, then all released: the peaks stay",
            steps: &[
                (&[], Some(1), 100 * MIB),
                (&[], Some(2), 100 * MIB),
                (&[0], Some(1), 100 * MIB),
                (&[1, 2], None, 100 * MIB),
            ],
            expected_readings: &[
                (1, 100 * MIB, 256 * MIB, 256 * MIB, 356 * MIB),
                (1, 100 * MIB, 768 * MIB, 768 * MIB, 868 * MIB),
                (1, 100 * MIB, 768 * MIB, 768 * MIB, 868 * MIB),
                (1, 100 * MIB, 0, 768 * MIB, 868 * MIB),
            ],
        },
        StepsTestCase {
            description: "one at a time: the peak is the largest alone, not their sum",
            steps: &[
                (&[], Some(2), 100 * MIB),
                (&[0], Some(1), 100 * MIB),
                (&[1], None, 100 * MIB),
            ],
            expected_readings: &[
                (1, 100 * MIB, 512 * MIB, 512 * MIB, 612 * MIB),
                (2, 100 * MIB, 256 * MIB, 512 * MIB, 612 * MIB),
                (2, 100 * MIB, 0, 512 * MIB, 612 * MIB),
            ],
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            step_readings(&test_case),
            test_case.expected_readings,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_shared_budget_when_runs_reserve_and_release_then_the_overhead_is_measured_again_only_at_the_first_reservation_after_none_is_held()
 {
    let test_cases = [StepsTestCase {
        description: "held reservations keep the overhead, a release doesn't measure, and the first reservation after none is held measures once",
        steps: &[
            (&[], Some(1), 100 * MIB),
            (&[], Some(1), 100 * MIB),
            (&[0], Some(1), 150 * MIB),
            (&[1, 2], None, 200 * MIB),
            (&[], Some(1), 200 * MIB),
            (&[], Some(1), 250 * MIB),
        ],
        expected_readings: &[
            (1, 100 * MIB, 256 * MIB, 256 * MIB, 356 * MIB),
            (1, 100 * MIB, 512 * MIB, 512 * MIB, 612 * MIB),
            (1, 100 * MIB, 512 * MIB, 512 * MIB, 612 * MIB),
            (1, 100 * MIB, 0, 512 * MIB, 612 * MIB),
            (2, 200 * MIB, 231 * MIB, 512 * MIB, 612 * MIB),
            (2, 200 * MIB, 462 * MIB, 512 * MIB, 662 * MIB),
        ],
    }];
    for test_case in test_cases {
        assert_eq!(
            step_readings(&test_case),
            test_case.expected_readings,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_runs_sharing_a_budget_when_memory_passes_80_90_and_95_percent_of_it_then_every_run_holds_the_largest_table_across_them_stops_and_then_its_run()
 {
    let test_cases = [
        SharedWatchTestCase {
            description: "at 85% of the shared budget no table starts in either run",
            held: (10, 20),
            shares: (100, 100),
            readings: vec![850],
            expected_runs: [(true, false, false), (true, false, false)],
            expected_phrases: &[],
        },
        SharedWatchTestCase {
            description: "at 91% the largest table across the runs stops, here the second run's, naming the shared budget",
            held: (10, 20),
            shares: (100, 100),
            readings: vec![910],
            expected_runs: [(true, false, false), (true, true, false)],
            expected_phrases: &[
                "table_20 stopped: the loads sharing the 1000 bytes shared memory budget held 910 bytes of it (91%)",
                "; raise the shared memory budget, or lower batch_size",
            ],
        },
        SharedWatchTestCase {
            description: "at 91% with the first run's table the largest, it stops",
            held: (30, 20),
            shares: (100, 100),
            readings: vec![910],
            expected_runs: [(true, true, false), (true, false, false)],
            expected_phrases: &["shared memory budget"],
        },
        SharedWatchTestCase {
            description: "at 96% past the grace, the run owning the stopping table stops, and the other loads on",
            held: (10, 20),
            shares: (100, 100),
            readings: vec![960; RUN_STOP_GRACE as usize + 1],
            expected_runs: [(true, false, false), (true, true, true)],
            expected_phrases: &["shared memory budget"],
        },
        SharedWatchTestCase {
            description: "one more reading at 96% after a run stops: the grace starts again, and the other run loads on",
            held: (10, 20),
            shares: (100, 100),
            readings: vec![960; RUN_STOP_GRACE as usize + 2],
            expected_runs: [(true, false, false), (true, true, true)],
            expected_phrases: &["shared memory budget"],
        },
        SharedWatchTestCase {
            description: "at 96% with no table holding large values, the run whose plan reserves the most stops, saying to raise the shared budget",
            held: (0, 0),
            shares: (300, 100),
            readings: vec![960],
            expected_runs: [(true, true, true), (true, false, false)],
            expected_phrases: &[
                "stopped: the loads sharing the 1000 bytes shared memory budget held 960 bytes of it (96%)",
                "here this one, the load whose reservation holds the most, as no table held large values to stop",
                "; raise the shared memory budget, or lower concurrency",
            ],
        },
        SharedWatchTestCase {
            description: "back under 80%, both runs start tables again",
            held: (10, 20),
            shares: (100, 100),
            readings: vec![850, 500],
            expected_runs: [(false, false, false), (false, false, false)],
            expected_phrases: &[],
        },
    ];
    for test_case in test_cases {
        let (runs, reasons) = shared_watch(&test_case);
        assert_eq!(runs, test_case.expected_runs, "{}", test_case.description);
        let missing: Vec<(&String, &&str)> = (reasons.iter())
            .flat_map(|reason| {
                test_case
                    .expected_phrases
                    .iter()
                    .map(move |phrase| (reason, phrase))
            })
            .filter(|(reason, phrase)| !reason.contains(**phrase))
            .collect();
        assert_eq!(
            missing,
            Vec::<(&String, &&str)>::new(),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_run_waiting_for_a_shared_budget_when_the_overhead_measured_again_leaves_it_no_room_then_it_plans_against_the_overhead_it_started_waiting_with()
 {
    let test_cases = [RemeasureTestCase {
        description: "the overhead grows to the whole budget as the other run releases: the waiting run resumes and reserves, rather than failing",
        remeasured: GIB + 100 * MIB,
        expected_trace: &[
            "Waiting { needed: 67108864, free: 0 }",
            "Resumed",
            "the second reserved Ok(Ok(1073741824))",
            "overhead at the end: 1178599424",
        ],
    }];
    for test_case in test_cases {
        assert_eq!(
            remeasured_wait(&test_case),
            test_case.expected_trace,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_run_waiting_for_a_shared_budget_when_its_callback_reads_the_budgets_snapshot_then_it_reads_it_without_deadlocking()
 {
    let test_cases = [CallbackSnapshotTestCase {
        description: "the callback reads the snapshot as the run waits and as it resumes",
        second: (0, 1, 1),
        expected_trace: &[
            "Waiting { needed: 67108864, free: 0 } sees 1073741824 reserved",
            "Resumed sees 1073741824 reserved",
            "Ok(Ok(()))",
        ],
    }];
    for test_case in test_cases {
        assert_eq!(
            snapshots_in_callback(&test_case),
            test_case.expected_trace,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_limits_the_os_sets_when_working_out_the_default_budget_then_it_is_80_percent_of_a_container_or_job_limit_and_50_percent_of_the_machine()
 {
    let test_cases = [
        DetectedShareTestCase {
            description: "a container's limit",
            limit: (2 * GIB, LimitOrigin::Container),
            expected_budget: 1_717_986_918,
        },
        DetectedShareTestCase {
            description: "a job object's limit",
            limit: (4 * GIB, LimitOrigin::JobObject),
            expected_budget: 3_435_973_836,
        },
        DetectedShareTestCase {
            description: "the machine's memory",
            limit: (16 * GIB, LimitOrigin::Machine),
            expected_budget: 8 * GIB,
        },
    ];
    for test_case in test_cases {
        let (bytes, origin) = test_case.limit;
        assert_eq!(
            detected_share(MemoryLimit { bytes, origin }),
            test_case.expected_budget,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_this_machines_limit_when_reading_the_default_budget_then_it_and_the_detected_shared_budget_are_its_share_of_the_limit_read()
-> Result<(), String> {
    let test_cases = [DefaultBudgetTestCase {
        description: "default_budget and SharedBudget::detected agree with the limit read here",
        budgets: default_budgets,
        expected_limit: memory_limit,
    }];
    for test_case in test_cases {
        assert_eq!(
            (test_case.budgets)()?,
            (test_case.expected_limit)()?
                .map(|limit| (share_of(limit), share_of(limit)))
                .unzip(),
            "{}",
            test_case.description
        );
    }
    Ok(())
}

#[test]
fn given_a_load_stopped_by_the_shared_watchdog_with_no_tables_left_when_memory_stays_at_96_percent_then_the_next_load_stops_only_after_the_grace()
 {
    let test_cases = [
        GraceWatchTestCase {
            description: "the grace's readings after the first stop: only the load reserving the most stopped",
            reserved: (300, 100),
            readings: vec![960; RUN_STOP_GRACE as usize + 1],
            expected_stopped: [true, false],
        },
        GraceWatchTestCase {
            description: "one reading past the grace: the other load stops too",
            reserved: (300, 100),
            readings: vec![960; RUN_STOP_GRACE as usize + 2],
            expected_stopped: [true, true],
        },
        GraceWatchTestCase {
            description: "the second load reserving the most stops first",
            reserved: (100, 300),
            readings: vec![960; RUN_STOP_GRACE as usize + 1],
            expected_stopped: [false, true],
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            grace_watch(&test_case),
            test_case.expected_stopped,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_duckdb_targets_opened_above_their_shares_beside_one_sqlload_sets_when_a_run_reserves_then_the_set_share_is_the_share_counted_and_all_fit_the_budget()
-> Result<(), String> {
    let test_cases = [
        SettableShareTestCase {
            description: "one target opened at 3482 MiB and one local target in 4 GiB: the local one takes the 550 MiB the other and one table leave",
            budget: 4 * GIB,
            opened: &[3482 * MIB, 0],
            expected_share: 550 * MIB,
        },
        SettableShareTestCase {
            description: "one target opened at 1 GiB and one local target in 4 GiB: both fit at their shares, the local one at its whole 15%",
            budget: 4 * GIB,
            opened: &[GIB, 0],
            expected_share: 644_245_094,
        },
        SettableShareTestCase {
            description: "a local target alone in 4 GiB: its whole 30%",
            budget: 4 * GIB,
            opened: &[0],
            expected_share: 1_288_490_188,
        },
    ];
    for test_case in test_cases {
        let (share, set, counted, committed) = settable_share(&test_case)?;
        assert_eq!(
            (share, set, counted),
            (
                test_case.expected_share,
                test_case.expected_share,
                test_case.expected_share
            ),
            "{}: the share, what DuckDB holds at the memory_limit set, and what is counted",
            test_case.description
        );
        assert!(
            committed <= test_case.budget,
            "{}: {committed} committed past the {} budget",
            test_case.description,
            test_case.budget
        );
    }
    Ok(())
}
