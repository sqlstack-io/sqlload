use crate::file_store::_helpers::aws_keys::key_source;
use crate::file_store::_helpers::aws_profile::{EARLY_REFRESH, SNAPSHOT_LIFETIME, profile_keys};
use crate::file_store::tests::test_types::ProfileKeysTestCase;

const PROCESS: &str = "#!/bin/sh\nn=$(cat \"$(dirname \"$0\")/calls\" 2>/dev/null || echo 0)\nn=$((n + 1))\necho $n > \"$(dirname \"$0\")/calls\"\nprintf '{\"Version\":1,\"AccessKeyId\":\"AKIAPROC%s\",\"SecretAccessKey\":\"process-secret\",\"SessionToken\":\"token\",\"Expiration\":\"%s\"}' $n \"$(date -u -d \"$1\" +%Y-%m-%dT%H:%M:%SZ)\"\n";

#[test]
fn given_a_profile_in_the_config_file_when_its_keys_are_fetched_then_they_come_as_the_aws_cli_resolves_them_and_again_as_they_expire()
-> Result<(), String> {
    let test_cases = [
        ProfileKeysTestCase {
            description: "credential_process keys, kept while they're good",
            profile: "lasting",
            expected_text: "AKIAPROC1 true",
            second_lifetime: EARLY_REFRESH,
            expected_refetch: false,
        },
        ProfileKeysTestCase {
            description: "credential_process keys that expire within minutes are fetched again",
            profile: "brief",
            expected_text: "AKIAPROC1 true",
            second_lifetime: EARLY_REFRESH,
            expected_refetch: true,
        },
        ProfileKeysTestCase {
            description: "keys lasting ten minutes serve S3 requests but are fetched again for a warehouse that keeps them for the load",
            profile: "tenminutes",
            expected_text: "AKIAPROC1 true",
            second_lifetime: SNAPSHOT_LIFETIME,
            expected_refetch: true,
        },
        ProfileKeysTestCase {
            description: "an assumed role over an SSO profile with no login names the command that signs in",
            profile: "admin",
            expected_text: "its SSO login is missing or has expired; run: aws sso login --profile dev",
            second_lifetime: EARLY_REFRESH,
            expected_refetch: false,
        },
        ProfileKeysTestCase {
            description: "an SSO profile of the older kind, with sso_start_url on it and no login, names the command too",
            profile: "ssoold",
            expected_text: "its SSO login is missing or has expired; run: aws sso login --profile ssoold",
            second_lifetime: EARLY_REFRESH,
            expected_refetch: false,
        },
        ProfileKeysTestCase {
            description: "a failing credential_process says which profile failed",
            profile: "broken",
            expected_text: "no AWS keys for profile broken in ",
            second_lifetime: EARLY_REFRESH,
            expected_refetch: false,
        },
    ];
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| error.to_string())?;
    for test_case in &test_cases {
        let directory = tempfile::tempdir().map_err(|error| error.to_string())?;
        let script = directory.path().join("process.sh");
        std::fs::write(&script, PROCESS).map_err(|error| error.to_string())?;
        let script = script.display();
        let config = format!(
            "[profile lasting]\ncredential_process = sh {script} '+2 hours'\n[profile brief]\ncredential_process = sh {script} '+2 minutes'\n[profile tenminutes]\ncredential_process = sh {script} '+10 minutes'\n[profile broken]\ncredential_process = /bin/false\n[profile dev]\nsso_session = corp\nsso_account_id = 123456789012\nsso_role_name = Reader\n[sso-session corp]\nsso_start_url = https://corp.awsapps.com/start\nsso_region = eu-north-1\n[profile ssoold]\nsso_start_url = https://old.awsapps.com/start\nsso_region = eu-north-1\nsso_account_id = 123456789012\nsso_role_name = Reader\n[profile admin]\nrole_arn = arn:aws:iam::123456789012:role/Admin\nsource_profile = dev\n"
        );
        let config_path = directory.path().join("config");
        std::fs::write(&config_path, config).map_err(|error| error.to_string())?;
        let config_path = config_path.display().to_string();
        let home = directory.path().display().to_string();
        let variables = [("AWS_CONFIG_FILE", &config_path), ("HOME", &home)];
        let variable = |name: &str| {
            variables
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| (*value).clone())
        };
        let source = key_source((Some(test_case.profile), None), &variable)?;
        let keys = profile_keys(&source, None).ok_or("a profile has keys to fetch")?;
        let answer = |found: Result<crate::stage_api::models::AwsCredentials, String>| {
            found
                .map(|keys| format!("{} {}", keys.key_id, keys.session_token.is_some()))
                .unwrap_or_else(|error| error)
        };
        let first = answer(runtime.block_on(keys.keys(EARLY_REFRESH)));
        let second = answer(runtime.block_on(keys.keys(test_case.second_lifetime)));
        assert_eq!(
            (
                first.contains(test_case.expected_text),
                first.contains("process-secret") || first.contains("token\""),
                second.starts_with("AKIAPROC2"),
            ),
            (true, false, test_case.expected_refetch),
            "{}: {first} / {second}",
            test_case.description
        );
    }
    Ok(())
}
