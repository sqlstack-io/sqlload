use crate::adapters::contract::models::TableName;
use crate::adapters::snowflake::main::stage::_forced_stage::forced_stage;
use crate::adapters::snowflake::models::ForcedStage;
use crate::adapters::snowflake::tests::test_types::ForcedStageTestCase;
use crate::project::models::LoadMethod;
use crate::stage_api::models::AwsCredentials;
use crate::store_paths::models::{Location, StoreKind};
use sqlload_auth::auth::models::Secret;

/// An S3 store in bucket `lake` with `region`, `endpoint` and the connection's own key `key_id`.
fn lake(region: Option<&str>, endpoint: Option<&str>, key_id: Option<&str>) -> StoreKind {
    StoreKind::S3 {
        bucket: "lake".to_owned(),
        region: region.map(str::to_owned),
        endpoint: endpoint.map(str::to_owned),
        profile: None,
        keys: key_id.map(|key_id| {
            Box::new(AwsCredentials {
                key_id: key_id.to_owned(),
                secret: Secret("s".to_owned()),
                session_token: None,
            })
        }),
    }
}

#[test]
fn given_an_external_stage_in_a_named_connections_bucket_when_choosing_the_route_then_the_stage_is_checked_written_and_cleaned_up_with_its_keys()
-> Result<(), String> {
    let method = |region: Option<&str>| LoadMethod::ExternalStage {
        url: "s3://lake/stage/".to_owned(),
        storage_integration: None,
        name: Some("D.RAW.LAKE".to_owned()),
        region: region.map(str::to_owned),
        endpoint: None,
        connection: Some("lake".to_owned()),
        keep_staged_files: false,
    };
    let connected = |store: StoreKind| Location {
        store,
        prefix: "stage/".to_owned(),
    };
    let test_cases = [
        ForcedStageTestCase {
            description: "no named connection: keys from the AWS chain, as before",
            method: method(None),
            connected: None,
            expected_store: lake(None, None, None),
        },
        ForcedStageTestCase {
            description: "the named connection's keys, region and endpoint",
            method: method(None),
            connected: Some(connected(lake(
                Some("eu-west-2"),
                Some("http://localhost:9000"),
                Some("AKIALAKE"),
            ))),
            expected_store: lake(
                Some("eu-west-2"),
                Some("http://localhost:9000"),
                Some("AKIALAKE"),
            ),
        },
        ForcedStageTestCase {
            description: "load_method's own endpoint wins over the connection's",
            method: LoadMethod::ExternalStage {
                url: "s3://lake/stage/".to_owned(),
                storage_integration: None,
                name: Some("D.RAW.LAKE".to_owned()),
                region: None,
                endpoint: Some("http://own:9000".to_owned()),
                connection: Some("lake".to_owned()),
                keep_staged_files: false,
            },
            connected: Some(connected(lake(
                None,
                Some("http://lake:9000"),
                Some("AKIALAKE"),
            ))),
            expected_store: lake(None, Some("http://own:9000"), Some("AKIALAKE")),
        },
        ForcedStageTestCase {
            description: "load_method's own region wins over the connection's",
            method: method(Some("us-east-1")),
            connected: Some(connected(lake(Some("eu-west-2"), None, Some("AKIALAKE")))),
            expected_store: lake(Some("us-east-1"), None, Some("AKIALAKE")),
        },
    ];
    let home = TableName {
        database: Some("D".to_owned()),
        schema: "RAW".to_owned(),
        table: String::new(),
    };
    for test_case in test_cases {
        let ForcedStage::External(stage) =
            forced_stage(&test_case.method, home.clone(), test_case.connected)?
        else {
            return Err(format!("{}: not an external stage", test_case.description));
        };
        assert_eq!(
            stage.location,
            connected(test_case.expected_store),
            "{}",
            test_case.description
        );
    }
    Ok(())
}
