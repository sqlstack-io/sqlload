use crate::adapters::snowflake::_helpers::stage::list_failure::list_failure;
use crate::adapters::snowflake::models::ExternalStage;
use crate::adapters::snowflake::tests::helpers::stage;
use crate::adapters::snowflake::tests::test_types::ListFailureTestCase;
use crate::file_store::errors::StoreError;

#[test]
fn given_an_external_stage_sqlload_cannot_list_when_checking_it_then_only_a_load_method_naming_no_connection_says_how_to_change_its_credentials()
 {
    let test_cases = [
        ListFailureTestCase {
            description: "load_method names no connection: this process's own credentials",
            connection_named: false,
            expected_message: "SQLLoad cannot list s3://lake/raw/: Generic S3 error: 403 Forbidden (SQLLoad listed it with this process's own AWS credentials; if they can't read this bucket, name the bucket's s3 connection in load_method's connection, or give this process AWS credentials that can)",
        },
        ListFailureTestCase {
            description: "load_method names a connection, even one with no keys or profile of its own",
            connection_named: true,
            expected_message: "SQLLoad cannot list s3://lake/raw/: Generic S3 error: 403 Forbidden",
        },
    ];
    for test_case in test_cases {
        let error = StoreError::Object {
            action: "cannot list",
            key: "s3://lake/raw/".to_owned(),
            source: object_store::Error::Generic {
                store: "S3",
                source: "403 Forbidden".into(),
            },
        };
        let external = ExternalStage {
            connection_named: test_case.connection_named,
            ..stage()
        };
        assert_eq!(
            list_failure(&external, &error),
            test_case.expected_message,
            "{}",
            test_case.description
        );
    }
}
