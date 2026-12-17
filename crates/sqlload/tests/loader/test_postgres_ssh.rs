use std::time::Duration;

use sqlload::loader::main::debug_project::debug_project;
use sqlload_testkit::postgres::constants::USER;
use sqlload_testkit::postgres::main::connect::connect;
use sqlload_testkit::postgres::main::start_postgres::start_postgres;
use sqlload_testkit::postgres::main::start_postgres_tls::start_postgres_tls;
use sqlload_testkit::ssh::main::behind_bastion::behind_bastion;
use sqlload_testkit::ssh::main::start_bastion::start_bastion;

use crate::helpers::{
    CDC_CHANGES, cdc_project, described_project, duckdb_text, run_async, run_sqlload,
    spawn_sqlload, ssh_settings, stop_sqlload, tls_project,
};
use crate::test_postgres_cdc::{MERGED_QUERY, MERGED_RESULT, SETUP};
use crate::test_types::{
    CdcSshTestCase, SshDebugTestCase, TlsServer, TunnelDropTestCase, TunnelStageTestCase,
};

/// How `debug` starts a source line that connected.
const OK: &str = "ok    source app  ";
/// The servers' names on the bastion's network, which only the bastion resolves, indexed by [`TlsServer`].
const HOSTS: [&str; 2] = ["db-tls", "db-plain"];
/// Waits, up to a minute, until the server streams changes to a replication session (past its snapshot).
const STREAMING: &str = "DO $$ BEGIN FOR attempt IN 1..120 LOOP EXIT WHEN EXISTS (SELECT 1 FROM pg_stat_replication WHERE state = 'streaming'); PERFORM pg_sleep(0.5); END LOOP; END $$;";
/// How `debug` starts a source line that failed.
const FAIL: &str = "fail  source app  ";
/// A tunnel the bastion accepts: the right key, and its host keys known.
const TUNNEL: &str = "ssh = { host = \"127.0.0.1\", port = SSH_PORT, user = \"loader\", private_key_file = \"KEYS/client.key\", known_hosts = \"KEYS/known_hosts\" }";

/// `debug` through a bastion: which hop failed, and what protects the connection when it opens; TLS runs end to end with the database, whose own name `verify-full` checks.
#[test]
fn given_a_bastion_when_debugging_then_it_names_the_hop_that_failed() -> Result<(), String> {
    let test_cases = [
        SshDebugTestCase {
            description: "a known bastion and an accepted key reach a plain server",
            server: TlsServer::Plain,
            port: 5432,
            user: USER,
            settings: TUNNEL,
            expected_status: OK,
            expected_text: ", not encrypted, via ssh loader@127.0.0.1:",
        },
        SshDebugTestCase {
            description: "TLS runs end to end through the tunnel",
            server: TlsServer::TlsOnly,
            port: 5432,
            user: USER,
            settings: "sslmode = \"verify-ca\"\nsslrootcert = \"FILES/ca.pem\"\nssh = { host = \"127.0.0.1\", port = SSH_PORT, user = \"loader\", private_key_file = \"KEYS/client.key\", known_hosts = \"KEYS/known_hosts\" }",
            expected_status: OK,
            expected_text: ", TLS, CA checked, via ssh loader@127.0.0.1:",
        },
        SshDebugTestCase {
            description: "verify-full checks the database's name, not the bastion's",
            server: TlsServer::TlsOnly,
            port: 5432,
            user: USER,
            settings: "sslmode = \"verify-full\"\nsslrootcert = \"FILES/ca.pem\"\nssh = { host = \"127.0.0.1\", port = SSH_PORT, user = \"loader\", private_key_file = \"KEYS/client.key\", known_hosts = \"KEYS/known_hosts\" }",
            expected_status: FAIL,
            expected_text: "certificate not valid for name",
        },
        SshDebugTestCase {
            description: "an unknown bastion is refused with its fingerprint",
            server: TlsServer::Plain,
            port: 5432,
            user: USER,
            settings: "ssh = { host = \"127.0.0.1\", port = SSH_PORT, user = \"loader\", private_key_file = \"KEYS/client.key\", known_hosts = \"KEYS/empty_hosts\" }",
            expected_status: FAIL,
            expected_text: "host key SHA256:",
        },
        SshDebugTestCase {
            description: "a bastion whose key changed is refused",
            server: TlsServer::Plain,
            port: 5432,
            user: USER,
            settings: "ssh = { host = \"127.0.0.1\", port = SSH_PORT, user = \"loader\", private_key_file = \"KEYS/client.key\", known_hosts = \"KEYS/changed_hosts\" }",
            expected_status: FAIL,
            expected_text: "host key changed",
        },
        SshDebugTestCase {
            description: "a password signs in when no key file is set",
            server: TlsServer::Plain,
            port: 5432,
            user: USER,
            settings: "ssh = { host = \"127.0.0.1\", port = SSH_PORT, user = \"loader\", password = \"loader-test-password\", known_hosts = \"KEYS/known_hosts\" }",
            expected_status: OK,
            expected_text: ", not encrypted, via ssh loader@127.0.0.1:",
        },
        SshDebugTestCase {
            description: "a wrong password is refused",
            server: TlsServer::Plain,
            port: 5432,
            user: USER,
            settings: "ssh = { host = \"127.0.0.1\", port = SSH_PORT, user = \"loader\", password = \"wrong\", known_hosts = \"KEYS/known_hosts\" }",
            expected_status: FAIL,
            expected_text: "the server refused loader's password",
        },
        SshDebugTestCase {
            description: "a key the bastion does not know is refused",
            server: TlsServer::Plain,
            port: 5432,
            user: USER,
            settings: "ssh = { host = \"127.0.0.1\", port = SSH_PORT, user = \"loader\", private_key_file = \"KEYS/other.key\", known_hosts = \"KEYS/known_hosts\" }",
            expected_status: FAIL,
            expected_text: "the server refused loader's key",
        },
        SshDebugTestCase {
            description: "a database the bastion cannot reach",
            server: TlsServer::Plain,
            port: 5433,
            user: USER,
            settings: TUNNEL,
            expected_status: FAIL,
            expected_text: "the bastion cannot reach db-plain:5433",
        },
        SshDebugTestCase {
            description: "a database that refuses the user, past the tunnel",
            server: TlsServer::Plain,
            port: 5432,
            user: "nobody",
            settings: TUNNEL,
            expected_status: FAIL,
            expected_text: ":5432/app via ssh loader@127.0.0.1:",
        },
    ];
    run_async(|| async move {
        let bastion = start_bastion().await?;
        let tls = start_postgres_tls().await?;
        let plain = start_postgres().await?;
        behind_bastion(&bastion, tls.postgres.container.id(), HOSTS[0])?;
        behind_bastion(&bastion, plain.container.id(), HOSTS[1])?;
        let files = tls.files.path().display().to_string();
        for test_case in test_cases {
            let settings = ssh_settings(test_case.settings, &bastion, &files);
            let host = HOSTS[test_case.server as usize];
            let text = tls_project((host, test_case.port, test_case.user), &settings);
            let project = described_project(&text).await?;
            let (lines, _) = debug_project(&project, true).await;
            let source = lines
                .iter()
                .find(|line| line.contains("source app  "))
                .cloned()
                .unwrap_or_default();
            assert!(
                source.starts_with(test_case.expected_status)
                    && source.contains(test_case.expected_text),
                "{}: {lines:?}",
                test_case.description
            );
        }
        Ok(())
    })
}

/// A `postgres_cdc` source behind a bastion: the plan names the route, the snapshot reads through the tunnel and the changes stream through the relay over it.
#[test]
fn given_a_bastion_when_capturing_changes_then_they_land_once() -> Result<(), String> {
    let test_cases = [
        CdcSshTestCase {
            description: "a plain server with TLS off, still relayed through the tunnel",
            server: TlsServer::Plain,
            settings: "sslmode = \"disable\"",
            expected_result: MERGED_RESULT,
        },
        CdcSshTestCase {
            description: "a plain server under the default prefer, falling back to plain text inside the tunnel",
            server: TlsServer::Plain,
            settings: "",
            expected_result: MERGED_RESULT,
        },
        CdcSshTestCase {
            description: "a TLS-only server under the default prefer, encrypted inside the tunnel",
            server: TlsServer::TlsOnly,
            settings: "",
            expected_result: MERGED_RESULT,
        },
        CdcSshTestCase {
            description: "a TLS-only server, its CA checked end to end",
            server: TlsServer::TlsOnly,
            settings: "sslmode = \"verify-ca\"\nsslrootcert = \"FILES/ca.pem\"",
            expected_result: MERGED_RESULT,
        },
    ];
    for test_case in test_cases {
        run_async(|| async move {
            let bastion = start_bastion().await?;
            let tls = start_postgres_tls().await?;
            let plain = start_postgres().await?;
            behind_bastion(&bastion, tls.postgres.container.id(), HOSTS[0])?;
            behind_bastion(&bastion, plain.container.id(), HOSTS[1])?;
            let server = [&tls.postgres, &plain][test_case.server as usize];
            let client = connect(server).await?;
            client
                .batch_execute(SETUP)
                .await
                .map_err(|error| error.to_string())?;
            let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
            let config = folder.path().join("sqlload.toml");
            let database = folder.path().join("out.duckdb");
            let settings = ssh_settings(
                &format!("{}\n{TUNNEL}", test_case.settings),
                &bastion,
                &tls.files.path().display().to_string(),
            );
            let text = cdc_project(server.port, &database).replacen(
                &format!("host = \"127.0.0.1\"\nport = {}", server.port),
                &format!(
                    "host = \"{}\"\nport = 5432\n{settings}",
                    HOSTS[test_case.server as usize]
                ),
                1,
            );
            std::fs::write(&config, text).map_err(|error| error.to_string())?;
            let plan = run_sqlload(&config, &["plan", "app"], ("", ""))?;
            let snapshot = run_sqlload(&config, &["load", "app"], ("", ""))?;
            client
                .batch_execute(CDC_CHANGES)
                .await
                .map_err(|error| error.to_string())?;
            let streamed = run_sqlload(&config, &["load", "app"], ("", ""))?;
            let route = format!("via ssh loader@127.0.0.1:{}", bastion.port);
            assert_eq!(
                (
                    plan.1.contains(&route),
                    snapshot.0,
                    streamed.0,
                    duckdb_text(&database, MERGED_QUERY)?
                ),
                (true, true, true, test_case.expected_result.to_owned()),
                "{}:\n{}\n{}\n{}",
                test_case.description,
                plan.1,
                snapshot.1,
                streamed.1
            );
            Ok(())
        })?;
    }
    Ok(())
}

/// A Postgres that stops answering behind a working bastion: the tunnel stage gives up within `connect_timeout`, SQLBuild's 30 seconds when unset, counted once the SSH session is open, and says so, rather than hanging.
#[test]
fn given_a_dead_postgres_behind_a_working_bastion_when_debugging_then_the_tunnel_stage_times_out_naming_it()
-> Result<(), String> {
    let test_cases = [
        TunnelStageTestCase {
            description: "an unset connect_timeout gives up after 30 seconds",
            connect_timeout: "",
            expected_text: "Postgres via the tunnel: no connection within 30 s (connect_timeout)",
            expected_seconds: (30, 60),
        },
        TunnelStageTestCase {
            description: "a connect_timeout the connection sets covers the Postgres connect too",
            connect_timeout: "connect_timeout = 3\n",
            expected_text: "Postgres via the tunnel: no connection within 3 s (connect_timeout)",
            expected_seconds: (3, 20),
        },
    ];
    run_async(|| async move {
        let bastion = start_bastion().await?;
        let plain = start_postgres().await?;
        behind_bastion(&bastion, plain.container.id(), HOSTS[1])?;
        plain
            .container
            .pause()
            .await
            .map_err(|error| error.to_string())?;
        for test_case in test_cases {
            let settings = format!(
                "{}{}",
                test_case.connect_timeout,
                ssh_settings(TUNNEL, &bastion, "")
            );
            let project =
                described_project(&tls_project((HOSTS[1], 5432, USER), &settings)).await?;
            let started = std::time::Instant::now();
            let (lines, _) =
                tokio::time::timeout(Duration::from_secs(120), debug_project(&project, true))
                    .await
                    .map_err(|_| format!("{}: debug hung", test_case.description))?;
            let seconds = started.elapsed().as_secs();
            let source = lines
                .iter()
                .find(|line| line.contains("source app  "))
                .cloned()
                .unwrap_or_default();
            assert!(
                source.starts_with(FAIL)
                    && source.contains(test_case.expected_text)
                    && (test_case.expected_seconds.0..=test_case.expected_seconds.1)
                        .contains(&seconds),
                "{}: {seconds} s: {lines:?}",
                test_case.description
            );
        }
        Ok(())
    })
}

/// A tunnel that drops in the middle of a read fails the table with an error naming the tunnel, not the database.
#[test]
fn given_a_load_through_a_bastion_when_the_tunnel_drops_then_the_table_fails_naming_it()
-> Result<(), String> {
    let test_cases = [TunnelDropTestCase {
        description: "the bastion stops while a 20-second read streams",
        drop_after: Duration::from_secs(6),
        expected_success: false,
        expected_text: "the SSH tunnel through ssh loader@127.0.0.1:SSH_PORT closed",
    }];
    for test_case in test_cases {
        run_async(|| async move {
            let bastion = start_bastion().await?;
            let plain = start_postgres().await?;
            behind_bastion(&bastion, plain.container.id(), HOSTS[1])?;
            connect(&plain)
                .await?
                .batch_execute(
                    "CREATE FUNCTION public.slowly(id int) RETURNS int VOLATILE LANGUAGE sql AS 'SELECT pg_sleep(0.01); SELECT id';
                     CREATE VIEW public.slow AS SELECT public.slowly(g) AS id FROM generate_series(1, 2000) AS g;
                     COMMENT ON VIEW public.slow IS 'Rows that take 20 seconds to read.';",
                )
                .await
                .map_err(|error| error.to_string())?;
            let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
            let config = folder.path().join("sqlload.toml");
            let text = tls_project((HOSTS[1], 5432, USER), &ssh_settings(TUNNEL, &bastion, ""))
                .replace(
                    ":memory:",
                    &folder.path().join("out.duckdb").display().to_string(),
                );
            std::fs::write(&config, text).map_err(|error| error.to_string())?;
            let load = spawn_sqlload(&config, &["load", "app"], "")?;
            tokio::time::sleep(test_case.drop_after).await;
            tokio::time::timeout(Duration::from_secs(120), bastion.container.stop())
                .await
                .map_err(|_| "stopping the bastion took longer than 120 s".to_owned())?
                .map_err(|error| error.to_string())?;
            let (succeeded, output) = stop_sqlload(load, "-0").await?;
            let expected = ssh_settings(test_case.expected_text, &bastion, "");
            assert!(
                succeeded == test_case.expected_success && output.contains(&expected),
                "{}: {output}",
                test_case.description
            );
            Ok(())
        })?;
    }
    Ok(())
}

/// A tunnel that drops under `load --follow` fails the stream with an error naming the tunnel, though replication reaches it through the relay, which sees only an end of stream.
#[test]
fn given_a_follow_through_a_bastion_when_the_tunnel_drops_then_it_fails_naming_it()
-> Result<(), String> {
    let test_cases = [TunnelDropTestCase {
        description: "the bastion stops while load --follow streams changes",
        drop_after: Duration::from_secs(1),
        expected_success: false,
        expected_text: "logical replication: the SSH tunnel through ssh loader@127.0.0.1:SSH_PORT closed",
    }];
    for test_case in test_cases {
        run_async(|| async move {
            let bastion = start_bastion().await?;
            let plain = start_postgres().await?;
            behind_bastion(&bastion, plain.container.id(), HOSTS[1])?;
            let client = connect(&plain).await?;
            client
                .batch_execute(SETUP)
                .await
                .map_err(|error| error.to_string())?;
            let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
            let config = folder.path().join("sqlload.toml");
            let text = cdc_project(plain.port, &folder.path().join("out.duckdb")).replacen(
                &format!("host = \"127.0.0.1\"\nport = {}", plain.port),
                &format!(
                    "host = \"{}\"\nport = 5432\n{}",
                    HOSTS[1],
                    ssh_settings(TUNNEL, &bastion, "")
                ),
                1,
            );
            std::fs::write(&config, text).map_err(|error| error.to_string())?;
            let load = spawn_sqlload(&config, &["load", "app", "--follow"], "")?;
            client
                .batch_execute(STREAMING)
                .await
                .map_err(|error| error.to_string())?;
            tokio::time::sleep(test_case.drop_after).await;
            tokio::time::timeout(Duration::from_secs(120), bastion.container.stop())
                .await
                .map_err(|_| "stopping the bastion took longer than 120 s".to_owned())?
                .map_err(|error| error.to_string())?;
            let (succeeded, output) = stop_sqlload(load, "-0").await?;
            let expected = ssh_settings(test_case.expected_text, &bastion, "");
            assert!(
                succeeded == test_case.expected_success && output.contains(&expected),
                "{}: {output}",
                test_case.description
            );
            Ok(())
        })?;
    }
    Ok(())
}
