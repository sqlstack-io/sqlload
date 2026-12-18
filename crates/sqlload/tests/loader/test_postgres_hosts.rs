use std::collections::BTreeSet;

use sqlload_testkit::postgres::main::connect::connect;

use crate::helpers::{run_async, run_sqlload};
use crate::postgres_helpers::{
    drop_slots, hosts_project, servers_loaded, slot_servers, two_servers,
};
use crate::test_types::{HostsPinTestCase, SessionAttrsTestCase};

/// With `host = "a,b"` and `load_balance_hosts = "random"`, each load reads every table, and a captured-changes load also keeps its replication slot, on the one server its first session picked, and loads spread over both.
#[test]
fn given_random_hosts_when_loading_then_each_load_stays_on_one_server() -> Result<(), String> {
    let test_cases = [
        HostsPinTestCase {
            description: "a postgres source: a fair draw misses a server in 16 loads 2 times in 65,536",
            source: ("postgres", "write_strategy = \"replace\""),
            loads: 16,
            expected_servers_per_load: 1,
            expected_servers_used: 2,
        },
        HostsPinTestCase {
            description: "a postgres_cdc source, its slot on the server its snapshot read",
            source: ("postgres_cdc", ""),
            loads: 8,
            expected_servers_per_load: 1,
            expected_servers_used: 2,
        },
    ];
    run_async(|| async {
        let servers = two_servers().await?;
        let mut clients = Vec::new();
        for postgres in &servers {
            clients.push(connect(postgres).await?);
        }
        for test_case in &test_cases {
            let mut used = BTreeSet::new();
            for load in 0..test_case.loads {
                drop_slots(&clients).await?;
                let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
                let database = folder.path().join("out.duckdb");
                let config = folder.path().join("sqlload.toml");
                let project = hosts_project(
                    &servers,
                    test_case.source,
                    "load_balance_hosts = \"random\"",
                    &database,
                );
                std::fs::write(&config, project).map_err(|error| error.to_string())?;
                let (ok, output) = run_sqlload(&config, &["load", "--yes"], ("", ""))?;
                let read = servers_loaded(&database);
                assert!(ok, "{} load {load}\n{output}", test_case.description);
                assert_eq!(
                    read.split(',').count(),
                    test_case.expected_servers_per_load,
                    "{} load {load} read from {read:?}\n{output}",
                    test_case.description
                );
                let slots = slot_servers(&clients).await?;
                assert!(
                    slots.is_empty() || slots == read,
                    "{} load {load}: read from {read:?}, slot on {slots:?}\n{output}",
                    test_case.description
                );
                used.insert(read);
            }
            assert_eq!(
                used.len(),
                test_case.expected_servers_used,
                "{}: loads read from {used:?}",
                test_case.description
            );
        }
        Ok(())
    })
}

/// `target_session_attrs` picks the first listed server of the kind it asks for, checked as libpq checks it, with `a` read-only.
#[test]
fn given_target_session_attrs_when_loading_then_the_first_server_of_that_kind_is_read()
-> Result<(), String> {
    let test_cases = [
        SessionAttrsTestCase {
            description: "read-write skips the read-only server",
            setting: "read-write",
            expected_loaded: "b",
            expected_output: "",
        },
        SessionAttrsTestCase {
            description: "read-only takes it",
            setting: "read-only",
            expected_loaded: "a",
            expected_output: "",
        },
        SessionAttrsTestCase {
            description: "primary takes the first, as neither is in recovery",
            setting: "primary",
            expected_loaded: "a",
            expected_output: "",
        },
        SessionAttrsTestCase {
            description: "prefer-standby falls back to the first server",
            setting: "prefer-standby",
            expected_loaded: "a",
            expected_output: "",
        },
        SessionAttrsTestCase {
            description: "standby finds none, naming each server",
            setting: "standby",
            expected_loaded: "",
            expected_output: "no standby server accepted a session",
        },
    ];
    run_async(|| async {
        let servers = two_servers().await?;
        connect(&servers[0])
            .await?
            .batch_execute("ALTER DATABASE app SET default_transaction_read_only = on")
            .await
            .map_err(|error| error.to_string())?;
        for test_case in &test_cases {
            let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
            let database = folder.path().join("out.duckdb");
            let config = folder.path().join("sqlload.toml");
            let settings = format!("target_session_attrs = \"{}\"", test_case.setting);
            let project = hosts_project(
                &servers,
                ("postgres", "write_strategy = \"replace\""),
                &settings,
                &database,
            );
            std::fs::write(&config, project).map_err(|error| error.to_string())?;
            let (ok, output) = run_sqlload(&config, &["load", "--yes"], ("", ""))?;
            assert_eq!(
                (ok, servers_loaded(&database).as_str()),
                (
                    !test_case.expected_loaded.is_empty(),
                    test_case.expected_loaded
                ),
                "{}\n{output}",
                test_case.description
            );
            assert!(
                output.contains(test_case.expected_output),
                "{}\n{output}",
                test_case.description
            );
        }
        Ok(())
    })
}
