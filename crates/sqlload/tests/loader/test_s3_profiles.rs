use sqlload::file_store::main::open_folder::open_folder;
use sqlload::file_store::main::write_file::write_file;
use sqlload::store_paths::models::Location;
use sqlload_testkit::seaweedfs::constants::{PROFILE_KEY, REGION};
use sqlload_testkit::seaweedfs::main::create_bucket::create_bucket;
use sqlload_testkit::seaweedfs::main::start_seaweedfs::start_seaweedfs;

use crate::helpers::{day_files, run_async, s3_credentials_file, seaweedfs_store};
use crate::test_types::S3ProfileTestCase;

#[test]
fn given_keys_only_in_an_aws_profile_when_loading_from_s3_then_the_connections_profile_supplies_them()
-> Result<(), String> {
    let test_cases = [
        S3ProfileTestCase {
            description: "debug names the file's profile the keys come from, never the keys",
            profile: "lake",
            command: "debug",
            variables: &[],
            expected_text: "credentials, profile lake",
            expected_ok: true,
        },
        S3ProfileTestCase {
            description: "a files source in S3 loads into DuckDB with the profile's keys",
            profile: "lake",
            command: "load",
            variables: &[],
            expected_text: "2 rows",
            expected_ok: true,
        },
        S3ProfileTestCase {
            description: "a session token left in the environment doesn't stop the file's keys working (the emulator ignores tokens; the unit tests check it is never sent)",
            profile: "lake",
            command: "load",
            variables: &[("AWS_SESSION_TOKEN", "STALE")],
            expected_text: "2 rows",
            expected_ok: true,
        },
        S3ProfileTestCase {
            description: "keys S3 refuses fail the load",
            profile: "stale",
            command: "load",
            variables: &[],
            expected_text: "SignatureDoesNotMatch",
            expected_ok: false,
        },
        S3ProfileTestCase {
            description: "a profile the file lacks fails debug, naming it",
            profile: "missing",
            command: "debug",
            variables: &[],
            expected_text: "fail  connection files  ",
            expected_ok: false,
        },
        S3ProfileTestCase {
            description: "and fails the load rather than trying other credentials",
            profile: "missing",
            command: "load",
            variables: &[],
            expected_text: "AWS profile missing has no keys, SSO, credential_process or role_arn in",
            expected_ok: false,
        },
        S3ProfileTestCase {
            description: "debug names the config file's credential_process profile",
            profile: "process",
            command: "debug",
            variables: &[],
            expected_text: "config, profile process",
            expected_ok: true,
        },
        S3ProfileTestCase {
            description: "a files source loads with keys from a credential_process profile in the config file",
            profile: "process",
            command: "load",
            variables: &[],
            expected_text: "2 rows",
            expected_ok: true,
        },
    ];
    run_async(|| async move {
        let server = start_seaweedfs().await?;
        create_bucket(&server, "example-bucket-test").await?;
        let directory = tempfile::tempdir().map_err(|error| error.to_string())?;
        let (store, _) = seaweedfs_store(&server.endpoint, directory.path());
        let prefix = format!("profiles-{}/", uuid::Uuid::new_v4());
        let source = open_folder(&Location {
            store,
            prefix: prefix.clone(),
        })
        .map_err(|error| error.to_string())?;
        for (key, body) in day_files("2026-11-01", (1, 0), None)? {
            write_file(&source, &key, body)
                .await
                .map_err(|error| error.to_string())?;
        }
        let credentials = directory.path().join("credentials");
        std::fs::write(&credentials, s3_credentials_file()).map_err(|error| error.to_string())?;
        let aws_config = directory.path().join("config");
        let (key_id, secret) = PROFILE_KEY;
        std::fs::write(
            &aws_config,
            format!(
                "[profile process]\ncredential_process = printf '{{\"Version\":1,\"AccessKeyId\":\"{key_id}\",\"SecretAccessKey\":\"{secret}\"}}'\n"
            ),
        )
        .map_err(|error| error.to_string())?;
        for test_case in test_cases {
            let index = uuid::Uuid::new_v4().simple();
            let config = directory.path().join(format!("{index}.toml"));
            let text = format!(
                "[connections.wh]\nkind = \"duckdb\"\ndatabase = \"{}\"\n\n[connections.files]\nkind = \"s3\"\nbucket = \"example-bucket-test\"\nregion = \"{REGION}\"\nendpoint = \"{}\"\nprofile = \"{}\"\n\n[targets.dev]\nconnection = \"wh\"\nloader_schema = \"raw\"\n\n[sources.orders]\nkind = \"files\"\ndescription = \"Test table.\"\nconnection = \"files\"\npath = \"{prefix}\"\npartition_columns = {{ day = \"date\" }}\nwrite_strategy = \"replace\"\n",
                directory.path().join(format!("{index}.duckdb")).display(),
                server.endpoint,
                test_case.profile
            );
            std::fs::write(&config, text).map_err(|error| error.to_string())?;
            let output = std::process::Command::new(env!("CARGO_BIN_EXE_sqlload"))
                .arg("--config")
                .arg(&config)
                .arg("--no-color")
                .arg(test_case.command)
                .env_remove("AWS_ACCESS_KEY_ID")
                .env_remove("AWS_SECRET_ACCESS_KEY")
                .env_remove("AWS_SESSION_TOKEN")
                .env_remove("AWS_PROFILE")
                .env("AWS_SHARED_CREDENTIALS_FILE", &credentials)
                .env("AWS_CONFIG_FILE", &aws_config)
                .env("AWS_EC2_METADATA_DISABLED", "true")
                .envs(test_case.variables.iter().copied())
                .output()
                .map_err(|error| error.to_string())?;
            let printed = format!(
                "{}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(
                printed.contains(test_case.expected_text)
                    && output.status.success() == test_case.expected_ok
                    && !printed.contains(PROFILE_KEY.0)
                    && !printed.contains(PROFILE_KEY.1),
                "{}: {printed}",
                test_case.description
            );
        }
        Ok(())
    })
}
