use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::load_cancel::main::interrupt_on_cancel::interrupt_on_cancel;
use crate::load_cancel::main::interrupt_reads_on_cancel::interrupt_reads_on_cancel;
use crate::load_cancel::main::quiet_interrupts::quiet_interrupts;
use crate::load_cancel::main::with_cancel::with_cancel;
use crate::load_cancel::models::LoadCancel;
use crate::loader::tests::helpers::{cancelled_load, cancelled_replace};
use crate::loader::tests::test_types::{
    CancelledLoadTestCase, CancelledReplaceTestCase, ClosedTableInterruptTestCase,
};

#[test]
fn given_tables_loading_one_at_a_time_when_the_load_is_cancelled_at_its_first_commit_then_the_running_table_stops_and_the_next_never_starts()
 {
    let test_cases = [CancelledLoadTestCase {
        description: "the delete_insert keeps its first day's commit and stops before the next; the replace never starts",
        bulk_rows: 5,
        expected_outcomes: &[
            "raw.a__events: failed: the load was cancelled",
            "raw.b__bulk: failed: not started: the load was cancelled",
        ],
        expected_heard: &[2],
        expected_rows: ["2:0:6", "3:1:3"],
    }];
    for test_case in test_cases {
        assert_eq!(
            cancelled_load(&test_case),
            Ok((
                test_case
                    .expected_outcomes
                    .iter()
                    .map(|outcome| (*outcome).to_owned())
                    .collect(),
                test_case.expected_heard.to_vec(),
                test_case.expected_rows.map(str::to_owned).to_vec(),
            )),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_replace_that_has_started_when_its_load_is_cancelled_then_it_never_swaps_in_and_its_table_keeps_its_rows()
 {
    let test_cases = [CancelledReplaceTestCase {
        description: "the replace reads its source but stops before its first write, and the table keeps its three earlier rows",
        bulk_rows: 100_000,
        expected_outcome: "raw.b__bulk: failed: the load was cancelled",
        expected_rows: ["1:0:0", "3:1:3"],
    }];
    for test_case in test_cases {
        assert_eq!(
            cancelled_replace(&test_case),
            Ok((
                test_case.expected_outcome.to_owned(),
                test_case.expected_rows.map(str::to_owned).to_vec(),
            )),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_table_that_closed_when_its_load_is_cancelled_then_only_its_source_reads_are_interrupted()
-> Result<(), String> {
    let test_cases = [
        ClosedTableInterruptTestCase {
            description: "a destination statement's interrupt goes with the close, so clean-up statements finish",
            register: |interrupt| interrupt_on_cancel(interrupt),
            expected_sent: false,
        },
        ClosedTableInterruptTestCase {
            description: "a source session's interrupt outlasts the close, so a read after it, such as the key scan, still stops",
            register: |interrupt| interrupt_reads_on_cancel(interrupt),
            expected_sent: true,
        },
    ];
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .map_err(|error| error.to_string())?;
    for test_case in test_cases {
        let sent = Arc::new(AtomicBool::new(false));
        let cancel = LoadCancel::default();
        let heard = Arc::clone(&sent);
        let cancels = cancel.clone();
        runtime.block_on(with_cancel(Some(cancel), async move {
            (test_case.register)(Box::new(move || heard.store(true, Ordering::SeqCst)));
            quiet_interrupts();
            cancels.cancel();
        }));
        assert_eq!(
            sent.load(Ordering::SeqCst),
            test_case.expected_sent,
            "{}",
            test_case.description
        );
    }
    Ok(())
}
