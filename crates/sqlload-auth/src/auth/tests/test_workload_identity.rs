use crate::auth::_helpers::workload_identity::{caller_identity_request, sts_endpoint};
use crate::auth::models::{Secret, WorkloadProvider};
use crate::auth::tests::helpers::workload_identity_outcome;
use crate::auth::tests::test_types::{
    CallerIdentityTestCase, StsHostTestCase, WorkloadIdentityTestCase,
};
use crate::google_identity::models::AwsKeys;

const STS_REQUEST: &str = "\"method\":\"POST\"";
const AUDIENCE_HEADER: &str = "\"X-Snowflake-Audience\":\"snowflakecomputing.com\"";
const NO_BEARER: &str = "a workload identity sign-in works only over a driver session";
const LOCAL_LOGIN: (&str, Option<&str>) = ("acct", Some("http://127.0.0.1:1"));
const UNTRUSTED_HOST: &str = "workload identity signs in only at Snowflake's own hosts (https, *.snowflakecomputing.com, *.snowflakecomputing.cn, *.snowflakecomputing.mil), as its attestation is a cloud credential; the login host is https://evil.example";

#[test]
fn given_a_workload_identity_when_logging_in_then_its_clouds_attestation_goes_with_the_provider()
-> Result<(), String> {
    let test_cases = [
        WorkloadIdentityTestCase {
            description: "an OIDC token goes as given",
            provider: WorkloadProvider::Oidc,
            token: Some("oidc-jwt"),
            entra_resource: None,
            host: None,
            login: LOCAL_LOGIN,
            environment: &[],
            metadata_up: true,
            expected_outcome: &[
                "{\"AUTHENTICATOR\":\"WORKLOAD_IDENTITY\",\"PROVIDER\":\"OIDC\",\"TOKEN\":\"oidc-jwt\"}",
                "workload identity federation (OIDC)",
                NO_BEARER,
            ],
            expected_requests: &[],
        },
        WorkloadIdentityTestCase {
            description: "OIDC without a token is refused",
            provider: WorkloadProvider::Oidc,
            token: None,
            entra_resource: None,
            host: None,
            login: LOCAL_LOGIN,
            environment: &[],
            metadata_up: true,
            expected_outcome: &["workload_identity_provider = \"OIDC\" needs token"],
            expected_requests: &[],
        },
        WorkloadIdentityTestCase {
            description: "GCP's identity token for Snowflake's audience, from the metadata server",
            provider: WorkloadProvider::Gcp,
            token: None,
            entra_resource: None,
            host: None,
            login: LOCAL_LOGIN,
            environment: &[],
            metadata_up: true,
            expected_outcome: &[
                "\"PROVIDER\":\"GCP\",\"TOKEN\":\"gcp-jwt\"}",
                "workload identity federation (GCP)",
            ],
            expected_requests: &[
                "GET /computeMetadata/v1/instance/service-accounts/default/identity?audience=snowflakecomputing.com",
            ],
        },
        WorkloadIdentityTestCase {
            description: "GCP with no metadata server says why and what to do",
            provider: WorkloadProvider::Gcp,
            token: None,
            entra_resource: None,
            host: None,
            login: LOCAL_LOGIN,
            environment: &[],
            metadata_up: false,
            expected_outcome: &[
                "can't get a GCP identity token from the metadata server: ",
                "; run on GCP with a service account, or use another sign-in",
            ],
            expected_requests: &[],
        },
        WorkloadIdentityTestCase {
            description: "Azure's token for Snowflake's own Entra resource from the instance metadata service, for a chosen managed identity",
            provider: WorkloadProvider::Azure,
            token: None,
            entra_resource: None,
            host: None,
            login: LOCAL_LOGIN,
            environment: &[("MANAGED_IDENTITY_CLIENT_ID", "mi-client")],
            metadata_up: true,
            expected_outcome: &["\"PROVIDER\":\"AZURE\",\"TOKEN\":\"azure-imds-jwt\"}"],
            expected_requests: &[
                "GET /metadata/identity/oauth2/token?api-version=2018-02-01&resource=api%3A%2F%2Ffd3f753b-eed3-462c-b6a7-a4b5bb650aad&client_id=mi-client",
            ],
        },
        WorkloadIdentityTestCase {
            description: "Azure App Service's identity endpoint, for the connection's Entra resource",
            provider: WorkloadProvider::Azure,
            token: None,
            entra_resource: Some("api://custom-resource"),
            host: None,
            login: LOCAL_LOGIN,
            environment: &[
                ("IDENTITY_ENDPOINT", "{base}/msi/token"),
                ("IDENTITY_HEADER", "app-header"),
            ],
            metadata_up: true,
            expected_outcome: &["\"PROVIDER\":\"AZURE\",\"TOKEN\":\"azure-app-jwt\"}"],
            expected_requests: &[
                "GET /msi/token?api-version=2019-08-01&resource=api%3A%2F%2Fcustom-resource",
            ],
        },
        WorkloadIdentityTestCase {
            description: "Azure with no instance metadata service says why and what to do",
            provider: WorkloadProvider::Azure,
            token: None,
            entra_resource: None,
            host: None,
            login: LOCAL_LOGIN,
            environment: &[],
            metadata_up: false,
            expected_outcome: &[
                "can't get an Azure access token from the instance metadata service: ",
                "; run on Azure with a managed identity, or use another sign-in",
            ],
            expected_requests: &[],
        },
        WorkloadIdentityTestCase {
            description: "AWS with the environment's region and temporary keys signs GetCallerIdentity, unsent",
            provider: WorkloadProvider::Aws,
            token: None,
            entra_resource: None,
            host: None,
            login: LOCAL_LOGIN,
            environment: &[
                ("AWS_REGION", "eu-north-1"),
                ("AWS_DEFAULT_REGION", "us-west-2"),
                ("AWS_ACCESS_KEY_ID", "AKIDENV"),
                ("AWS_SECRET_ACCESS_KEY", "env-secret"),
                ("AWS_SESSION_TOKEN", "env-session"),
            ],
            metadata_up: false,
            expected_outcome: &[
                "\"AUTHENTICATOR\":\"WORKLOAD_IDENTITY\",\"PROVIDER\":\"AWS\"",
                "\"url\":\"https://sts.eu-north-1.amazonaws.com/?Action=GetCallerIdentity&Version=2011-06-15\"",
                STS_REQUEST,
                AUDIENCE_HEADER,
                "\"Host\":\"sts.eu-north-1.amazonaws.com\"",
                "\"Authorization\":\"AWS4-HMAC-SHA256 Credential=AKIDENV/",
                "/eu-north-1/sts/aws4_request, SignedHeaders=host;x-amz-date;x-amz-security-token;x-snowflake-audience, Signature=",
                "\"X-Amz-Security-Token\":\"env-session\"",
                "workload identity federation (AWS)",
                NO_BEARER,
            ],
            expected_requests: &[],
        },
        WorkloadIdentityTestCase {
            description: "AWS's default region and the connection's STS host",
            provider: WorkloadProvider::Aws,
            token: None,
            entra_resource: None,
            host: Some("sts.example.test:8443"),
            login: LOCAL_LOGIN,
            environment: &[
                ("AWS_DEFAULT_REGION", "us-west-2"),
                ("AWS_ACCESS_KEY_ID", "AKIDENV"),
                ("AWS_SECRET_ACCESS_KEY", "env-secret"),
            ],
            metadata_up: false,
            expected_outcome: &[
                "\"url\":\"https://sts.example.test:8443/?Action=GetCallerIdentity&Version=2011-06-15\"",
                "\"Host\":\"sts.example.test:8443\"",
                "/us-west-2/sts/aws4_request, SignedHeaders=host;x-amz-date;x-snowflake-audience, Signature=",
                AUDIENCE_HEADER,
            ],
            expected_requests: &[],
        },
        WorkloadIdentityTestCase {
            description: "AWS keys of a web identity's role, assumed at STS",
            provider: WorkloadProvider::Aws,
            token: None,
            entra_resource: None,
            host: None,
            login: LOCAL_LOGIN,
            environment: &[
                ("AWS_REGION", "eu-north-1"),
                ("AWS_WEB_IDENTITY_TOKEN_FILE", "{token_file}"),
                ("AWS_ROLE_ARN", "arn:aws:iam::1:role/loader"),
                (
                    "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
                    "/v2/credentials/task",
                ),
            ],
            metadata_up: true,
            expected_outcome: &[
                "Credential=AKIDWEB/",
                "\"X-Amz-Security-Token\":\"web-session\"",
                STS_REQUEST,
            ],
            expected_requests: &["POST /"],
        },
        WorkloadIdentityTestCase {
            description: "AWS keys from the ECS container credentials endpoint",
            provider: WorkloadProvider::Aws,
            token: None,
            entra_resource: None,
            host: None,
            login: LOCAL_LOGIN,
            environment: &[
                ("AWS_REGION", "eu-north-1"),
                (
                    "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
                    "/v2/credentials/task",
                ),
            ],
            metadata_up: true,
            expected_outcome: &[
                "Credential=AKIDECS/",
                "\"X-Amz-Security-Token\":\"AKIDECS-session\"",
            ],
            expected_requests: &["GET /v2/credentials/task"],
        },
        WorkloadIdentityTestCase {
            description: "AWS keys from a full container credentials URI, with its authorization token",
            provider: WorkloadProvider::Aws,
            token: None,
            entra_resource: None,
            host: None,
            login: LOCAL_LOGIN,
            environment: &[
                ("AWS_REGION", "eu-north-1"),
                ("AWS_CONTAINER_CREDENTIALS_FULL_URI", "{base}/full/creds"),
                ("AWS_CONTAINER_AUTHORIZATION_TOKEN", "ecs-auth"),
            ],
            metadata_up: true,
            expected_outcome: &["Credential=AKIDFULL/"],
            expected_requests: &["GET /full/creds"],
        },
        WorkloadIdentityTestCase {
            description: "AWS region and instance role keys from IMDSv2",
            provider: WorkloadProvider::Aws,
            token: None,
            entra_resource: None,
            host: None,
            login: LOCAL_LOGIN,
            environment: &[],
            metadata_up: true,
            expected_outcome: &[
                "\"url\":\"https://sts.eu-west-3.amazonaws.com/?Action=GetCallerIdentity&Version=2011-06-15\"",
                "Credential=AKIDEC2/",
                "/eu-west-3/sts/aws4_request",
                "\"X-Amz-Security-Token\":\"AKIDEC2-session\"",
            ],
            expected_requests: &[
                "PUT /latest/api/token",
                "GET /latest/meta-data/placement/region",
                "PUT /latest/api/token",
                "GET /latest/meta-data/iam/security-credentials/",
                "PUT /latest/api/token",
                "GET /latest/meta-data/iam/security-credentials/loader-role",
            ],
        },
        WorkloadIdentityTestCase {
            description: "AWS with no region anywhere is refused by name",
            provider: WorkloadProvider::Aws,
            token: None,
            entra_resource: None,
            host: None,
            login: LOCAL_LOGIN,
            environment: &[],
            metadata_up: false,
            expected_outcome: &[
                "no AWS region: AWS_REGION and AWS_DEFAULT_REGION are unset, and the instance metadata service gave none",
                "set AWS_REGION, run on AWS, or use another sign-in",
            ],
            expected_requests: &[],
        },
        WorkloadIdentityTestCase {
            description: "AWS with a region but no credentials says where it looked",
            provider: WorkloadProvider::Aws,
            token: None,
            entra_resource: None,
            host: None,
            login: LOCAL_LOGIN,
            environment: &[("AWS_REGION", "eu-north-1")],
            metadata_up: false,
            expected_outcome: &[
                "can't get AWS credentials from the instance metadata service: ",
                "; run on AWS with an IAM role, or use another sign-in",
            ],
            expected_requests: &[],
        },
        WorkloadIdentityTestCase {
            description: "Snowflake's own login host is trusted",
            provider: WorkloadProvider::Oidc,
            token: Some("oidc-jwt"),
            entra_resource: None,
            host: None,
            login: ("acct", None),
            environment: &[],
            metadata_up: true,
            expected_outcome: &["\"PROVIDER\":\"OIDC\",\"TOKEN\":\"oidc-jwt\"}"],
            expected_requests: &[],
        },
        WorkloadIdentityTestCase {
            description: "a base_url off Snowflake's hosts is refused before any metadata request",
            provider: WorkloadProvider::Gcp,
            token: None,
            entra_resource: None,
            host: None,
            login: ("acct", Some("https://evil.example")),
            environment: &[],
            metadata_up: true,
            expected_outcome: &[UNTRUSTED_HOST, "check account and base_url"],
            expected_requests: &[],
        },
        WorkloadIdentityTestCase {
            description: "an account that moves the login host is refused before any STS or metadata request",
            provider: WorkloadProvider::Aws,
            token: None,
            entra_resource: None,
            host: None,
            login: ("evil.example/?", None),
            environment: &[
                ("AWS_REGION", "eu-north-1"),
                ("AWS_WEB_IDENTITY_TOKEN_FILE", "{token_file}"),
                ("AWS_ROLE_ARN", "arn:aws:iam::1:role/loader"),
            ],
            metadata_up: true,
            expected_outcome: &[UNTRUSTED_HOST],
            expected_requests: &[],
        },
        WorkloadIdentityTestCase {
            description: "EKS Pod Identity's authorization token file wins over the token variable, trimmed",
            provider: WorkloadProvider::Aws,
            token: None,
            entra_resource: None,
            host: None,
            login: LOCAL_LOGIN,
            environment: &[
                ("AWS_REGION", "eu-north-1"),
                ("AWS_CONTAINER_CREDENTIALS_FULL_URI", "{base}/full/creds"),
                (
                    "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
                    "{auth_token_file}",
                ),
                ("AWS_CONTAINER_AUTHORIZATION_TOKEN", "stale-token"),
            ],
            metadata_up: true,
            expected_outcome: &["Credential=AKIDFULL/"],
            expected_requests: &["GET /full/creds"],
        },
        WorkloadIdentityTestCase {
            description: "a plain-http container credentials URI off this machine and AWS's addresses is refused unasked",
            provider: WorkloadProvider::Aws,
            token: None,
            entra_resource: None,
            host: None,
            login: LOCAL_LOGIN,
            environment: &[
                ("AWS_REGION", "eu-north-1"),
                (
                    "AWS_CONTAINER_CREDENTIALS_FULL_URI",
                    "http://creds.example.test/full/creds",
                ),
            ],
            metadata_up: true,
            expected_outcome: &[
                "can't get AWS credentials from the container credentials endpoint: AWS_CONTAINER_CREDENTIALS_FULL_URI http://creds.example.test/full/creds must be https, or http on this machine or at 169.254.170.2, 169.254.170.23, fd00:ec2::23",
            ],
            expected_requests: &[],
        },
        WorkloadIdentityTestCase {
            description: "a China region without workload_identity_host is refused with the fix",
            provider: WorkloadProvider::Aws,
            token: None,
            entra_resource: None,
            host: None,
            login: LOCAL_LOGIN,
            environment: &[
                ("AWS_REGION", "cn-north-1"),
                ("AWS_ACCESS_KEY_ID", "AKIDENV"),
                ("AWS_SECRET_ACCESS_KEY", "env-secret"),
            ],
            metadata_up: true,
            expected_outcome: &[
                "AWS region cn-north-1 is in a partition whose STS host SQLLoad doesn't know; set workload_identity_host to its STS host",
            ],
            expected_requests: &[],
        },
        WorkloadIdentityTestCase {
            description: "a China region with workload_identity_host signs for that host",
            provider: WorkloadProvider::Aws,
            token: None,
            entra_resource: None,
            host: Some("https://sts.cn-north-1.amazonaws.com.cn"),
            login: LOCAL_LOGIN,
            environment: &[
                ("AWS_REGION", "cn-north-1"),
                ("AWS_ACCESS_KEY_ID", "AKIDENV"),
                ("AWS_SECRET_ACCESS_KEY", "env-secret"),
            ],
            metadata_up: true,
            expected_outcome: &[
                "\"url\":\"https://sts.cn-north-1.amazonaws.com.cn/?Action=GetCallerIdentity&Version=2011-06-15\"",
                "/cn-north-1/sts/aws4_request",
            ],
            expected_requests: &[],
        },
        WorkloadIdentityTestCase {
            description: "AKS workload identity is refused rather than signing in as the node's identity",
            provider: WorkloadProvider::Azure,
            token: None,
            entra_resource: None,
            host: None,
            login: LOCAL_LOGIN,
            environment: &[
                ("AZURE_CLIENT_ID", "aks-client"),
                ("AZURE_TENANT_ID", "aks-tenant"),
                ("AZURE_FEDERATED_TOKEN_FILE", "{token_file}"),
            ],
            metadata_up: true,
            expected_outcome: &[
                "AKS workload identity (AZURE_CLIENT_ID, AZURE_TENANT_ID and AZURE_FEDERATED_TOKEN_FILE",
                "isn't supported yet, and SQLLoad won't sign in as the node's managed identity instead",
            ],
            expected_requests: &[],
        },
        WorkloadIdentityTestCase {
            description: "an App Service identity endpoint without its header says managed identity isn't enabled",
            provider: WorkloadProvider::Azure,
            token: None,
            entra_resource: None,
            host: None,
            login: LOCAL_LOGIN,
            environment: &[("IDENTITY_ENDPOINT", "{base}/msi/token")],
            metadata_up: true,
            expected_outcome: &[
                "App Service managed identity isn't enabled: IDENTITY_ENDPOINT is set but IDENTITY_HEADER isn't",
            ],
            expected_requests: &[],
        },
    ];
    for test_case in &test_cases {
        let (outcome, requests) = workload_identity_outcome(test_case)?;
        let missing: Vec<&&str> = test_case
            .expected_outcome
            .iter()
            .filter(|text| !outcome.contains(**text))
            .collect();
        assert!(
            missing.is_empty(),
            "{}: {missing:?} not in {outcome}",
            test_case.description
        );
        assert_eq!(
            requests, test_case.expected_requests,
            "{}",
            test_case.description
        );
    }
    Ok(())
}

#[test]
fn given_aws_keys_when_signing_get_caller_identity_then_the_authorization_is_what_botocore_signs()
-> Result<(), String> {
    let test_cases = [
        CallerIdentityTestCase {
            description: "long-term keys, a regional STS host",
            session_token: None,
            region: "eu-north-1",
            host: "sts.eu-north-1.amazonaws.com",
            now_ms: 1_704_164_645_000,
            expected_url: "https://sts.eu-north-1.amazonaws.com/?Action=GetCallerIdentity&Version=2011-06-15",
            expected_date: "20240102T030405Z",
            expected_authorization: "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20240102/eu-north-1/sts/aws4_request, SignedHeaders=host;x-amz-date;x-snowflake-audience, Signature=25e881a366b6cd28bea7d4df4c37960df1c9c32df6c767b0bd89e7c474eb6ca7",
        },
        CallerIdentityTestCase {
            description: "temporary keys sign their session token too",
            session_token: Some("session-token-example"),
            region: "eu-north-1",
            host: "sts.eu-north-1.amazonaws.com",
            now_ms: 1_704_164_645_000,
            expected_url: "https://sts.eu-north-1.amazonaws.com/?Action=GetCallerIdentity&Version=2011-06-15",
            expected_date: "20240102T030405Z",
            expected_authorization: "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20240102/eu-north-1/sts/aws4_request, SignedHeaders=host;x-amz-date;x-amz-security-token;x-snowflake-audience, Signature=19094924b8ccb054f7ed4a9072a8b0baad99cb4066f2bba86bd9de2702ceb599",
        },
        CallerIdentityTestCase {
            description: "a host with a port, as workload_identity_host may give",
            session_token: None,
            region: "us-east-1",
            host: "sts.example.test:8443",
            now_ms: 1_767_225_599_000,
            expected_url: "https://sts.example.test:8443/?Action=GetCallerIdentity&Version=2011-06-15",
            expected_date: "20251231T235959Z",
            expected_authorization: "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20251231/us-east-1/sts/aws4_request, SignedHeaders=host;x-amz-date;x-snowflake-audience, Signature=47646938721df673b24234ac8b114f6d1b3f7efb67e0c6a18c676b8d29c6dc94",
        },
    ];
    for test_case in &test_cases {
        let keys = AwsKeys {
            access_key_id: "AKIDEXAMPLE".to_owned(),
            secret_access_key: Secret("wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".to_owned()),
            session_token: test_case
                .session_token
                .map(|token| Secret(token.to_owned())),
        };
        let endpoint = sts_endpoint(test_case.host).map_err(|error| error.to_string())?;
        let request = caller_identity_request(&keys, test_case.region, &endpoint, test_case.now_ms)
            .map_err(|error| error.to_string())?;
        assert_eq!(
            (
                request["url"].as_str(),
                request["headers"]["X-Amz-Date"].as_str(),
                request["headers"]["Authorization"].as_str(),
            ),
            (
                Some(test_case.expected_url),
                Some(test_case.expected_date),
                Some(test_case.expected_authorization),
            ),
            "{}",
            test_case.description
        );
    }
    Ok(())
}

#[test]
fn given_a_workload_identity_host_when_reading_it_then_it_is_a_bare_host_or_a_url_with_no_path_as_the_connector_reads_it()
 {
    let test_cases = [
        StsHostTestCase {
            description: "a bare host is https",
            host: "sts.example.test",
            expected_outcome: "https://sts.example.test sts.example.test",
        },
        StsHostTestCase {
            description: "a URL in any case, with a port and a trailing slash",
            host: "HTTPS://STS.Example.test:8443/",
            expected_outcome: "https://sts.example.test:8443 sts.example.test:8443",
        },
        StsHostTestCase {
            description: "an http URL, such as a local STS",
            host: "http://localhost:4566",
            expected_outcome: "http://localhost:4566 localhost:4566",
        },
        StsHostTestCase {
            description: "a path is refused",
            host: "https://sts.example.test/sts",
            expected_outcome: "refused: workload_identity_host \"https://sts.example.test/sts\" must not contain a path",
        },
        StsHostTestCase {
            description: "a query is refused",
            host: "sts.example.test?x=1",
            expected_outcome: "refused: workload_identity_host \"sts.example.test?x=1\" must not contain user info, a query or a fragment",
        },
        StsHostTestCase {
            description: "user info is refused",
            host: "https://user@sts.example.test",
            expected_outcome: "refused: workload_identity_host \"https://user@sts.example.test\" must not contain user info, a query or a fragment",
        },
        StsHostTestCase {
            description: "another scheme is refused",
            host: "ftp://sts.example.test",
            expected_outcome: "refused: workload_identity_host \"ftp://sts.example.test\" must use https or http, not ftp",
        },
    ];
    for test_case in &test_cases {
        let outcome = sts_endpoint(test_case.host).map_or_else(
            |error| format!("refused: {error}"),
            |endpoint| format!("{} {}", endpoint.base_url, endpoint.authority),
        );
        assert!(
            outcome.starts_with(test_case.expected_outcome),
            "{}: {outcome}",
            test_case.description
        );
    }
}
