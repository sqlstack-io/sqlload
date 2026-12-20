use crate::adapters::contract::types::TableWriter;
use crate::adapters::duckdb::main::_apply_share::apply_share;
use crate::adapters::duckdb::main::_open_duckdb::open_duckdb;
use crate::adapters::duckdb::models::{DuckDbDestination, DuckDbWriter, InstanceShare};
use crate::adapters::duckdb::tests::helpers::local;
use crate::adapters::duckdb::tests::test_types::UnvacuumedRebuildTestCase;
use crate::memory_budget::models::DuckDbShare;

/// A merge's read-back too large for the share below, on a table no foreign key names: [`merge_route`](crate::memory_budget::main::merge_route::merge_route) rebuilds it.
const REBUILT_READ_BACK: &str = "SELECT '2048,2048,1000000000,0'";

/// Part of the error a refused rebuild gives.
const REFUSED: &str = "DuckDB couldn't checkpoint the database as the load started";

#[test]
fn given_a_load_whose_start_could_not_checkpoint_when_a_merge_would_rebuild_then_it_refuses()
-> Result<(), String> {
    let test_cases = [
        UnvacuumedRebuildTestCase {
            description: "the share's checkpoint ran: its merge and a later share's rebuild",
            other: ("SELECT 1", "SELECT 1"),
            expected_routes: ("Rebuild", "Rebuild"),
        },
        UnvacuumedRebuildTestCase {
            description: "another connection's open update refused the share's checkpoint: its rebuild is refused, and a later share, once the update ends, checkpoints again and rebuilds",
            other: ("BEGIN; UPDATE t SET id = id + 1", "ROLLBACK"),
            expected_routes: (REFUSED, "Rebuild"),
        },
        UnvacuumedRebuildTestCase {
            description: "the update stays open: a later share's checkpoint is refused too, and so is its rebuild",
            other: ("BEGIN; UPDATE t SET id = id + 1", "SELECT 1"),
            expected_routes: (REFUSED, REFUSED),
        },
    ];
    let failed = |error: duckdb::Error| error.to_string();
    let share = DuckDbShare {
        bytes: 1,
        memory_limit: 256 << 20,
        threads: 1,
        commit_bytes: 1 << 20,
        checkpoint_bytes: 1 << 20,
        row_group_bytes: 1 << 20,
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| error.to_string())?;
    let route = |destination: &DuckDbDestination| -> Result<(String, InstanceShare), String> {
        let (limited, held) = apply_share(destination, share)
            .map_err(|error| error.to_string())?
            .ok_or("SQLLoad's own DuckDB takes a share")?;
        let mut writer = DuckDbWriter {
            destination: limited,
            open_transaction: false,
            staged: Default::default(),
        };
        let route = runtime
            .block_on(writer.merge_route(Some(REBUILT_READ_BACK.to_owned()), ("t", true)))
            .map_or_else(|error| error.to_string(), |route| format!("{route:?}"));
        Ok((route, held))
    };
    for test_case in test_cases {
        let directory = tempfile::tempdir().map_err(|error| error.to_string())?;
        let path = directory.path().join("shop.duckdb");
        let destination =
            open_duckdb(&path.to_string_lossy(), None).map_err(|error| error.to_string())?;
        let other = {
            let connection = local(&destination)?;
            let connection = connection.lock().map_err(|error| error.to_string())?;
            connection
                .execute_batch("CREATE TABLE t AS SELECT range AS id FROM range(10)")
                .map_err(failed)?;
            connection.try_clone().map_err(failed)?
        };
        other.execute_batch(test_case.other.0).map_err(failed)?;
        let (first, _first_held) = route(&destination)?;
        other.execute_batch(test_case.other.1).map_err(failed)?;
        let (second, _second_held) = route(&destination)?;
        assert!(
            first.contains(test_case.expected_routes.0)
                && second.contains(test_case.expected_routes.1),
            "{}: {first} / {second}",
            test_case.description
        );
    }
    Ok(())
}
