use crate::settings::constants::PARITY_CASES;
use crate::settings::models::{ClickHouseSettings, ParityCase};
use crate::settings::tests::helpers::crate_refusal;
use crate::settings::tests::test_types::ClickHouseUserTestCase;

#[test]
fn given_each_parity_case_when_the_shared_crate_reads_its_settings_then_it_refuses_exactly_as_the_table_says()
 {
    let test_cases: Vec<ParityCase> = PARITY_CASES.to_vec();
    for test_case in &test_cases {
        let refusal: Option<String> = crate_refusal(test_case.warehouse, test_case.settings);
        assert_eq!(
            refusal.is_some(),
            test_case.expected_refusal.is_some(),
            "{} {}: {refusal:?}",
            test_case.warehouse,
            test_case.description
        );
        assert!(
            refusal
                .unwrap_or_default()
                .contains(test_case.expected_refusal.unwrap_or_default()),
            "{} {}",
            test_case.warehouse,
            test_case.description
        );
    }
}

#[test]
fn given_a_clickhouse_connection_when_naming_its_user_then_username_overrides_user_and_default_is_last()
 {
    let test_cases = [
        ClickHouseUserTestCase {
            description: "neither",
            settings: "host = \"h\"",
            expected_user: "default",
        },
        ClickHouseUserTestCase {
            description: "user",
            settings: "user = \"u\"",
            expected_user: "u",
        },
        ClickHouseUserTestCase {
            description: "username",
            settings: "username = \"v\"",
            expected_user: "v",
        },
        ClickHouseUserTestCase {
            description: "both",
            settings: "user = \"u\"\nusername = \"v\"",
            expected_user: "v",
        },
    ];
    for test_case in &test_cases {
        let parsed: ClickHouseSettings =
            toml::from_str(test_case.settings).expect("the settings are valid TOML for ClickHouse");
        assert_eq!(
            parsed.user(),
            test_case.expected_user,
            "{}",
            test_case.description
        );
    }
}
