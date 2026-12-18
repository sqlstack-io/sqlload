//! Workload identity federation: an attestation of who the workload is, from its cloud's metadata service or AWS credentials, or an OIDC token, as Snowflake's login request takes it.

use std::net::IpAddr;
use std::time::Duration;

use base64::Engine;
use hmac::{Hmac, Mac};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::auth::constants::{
    CONTAINER_CREDENTIALS_HOSTS, DEFAULT_ENTRA_RESOURCE, ECS_CREDENTIALS_URL, GCP_METADATA_URL,
    GET_CALLER_IDENTITY_QUERY, IMDS_SESSION_SECS, INSTANCE_METADATA_URL, LOCALHOST,
    METADATA_ERROR_CHARS, METADATA_TIMEOUT_SECS, OIDC_NEEDS_TOKEN, OTHER_PARTITION_REGION_PREFIXES,
    PLAIN_SCHEME, SECURE_SCHEME, SNOWFLAKE_AUDIENCE, SNOWFLAKE_HOST_SUFFIXES,
    WEB_IDENTITY_SESSION_NAME, WORKLOAD_IDENTITY,
};
use crate::auth::models::{
    Secret, StsEndpoint, WorkloadIdentity, WorkloadProvider, WorkloadSources,
};
use crate::google_identity::models::AwsKeys;
use crate::http::errors::ApiError;

/// The real metadata services and STS, and the process's environment.
pub(crate) fn cloud_sources() -> WorkloadSources {
    WorkloadSources {
        gcp_metadata_url: GCP_METADATA_URL.to_owned(),
        instance_metadata_url: INSTANCE_METADATA_URL.to_owned(),
        ecs_credentials_url: ECS_CREDENTIALS_URL.to_owned(),
        sts_url: None,
        environment: None,
    }
}

/// The login fields of a workload identity sign-in at `now_ms`: the provider and a fresh attestation.
pub(crate) async fn workload_fields(
    identity: &WorkloadIdentity,
    now_ms: i64,
) -> Result<Map<String, Value>, ApiError> {
    let token = match identity.provider {
        WorkloadProvider::Oidc => identity
            .token
            .as_ref()
            .map(|token| token.expose().to_owned())
            .ok_or_else(|| ApiError::Auth(OIDC_NEEDS_TOKEN.to_owned()))?,
        WorkloadProvider::Gcp => gcp_token(identity).await?,
        WorkloadProvider::Azure => azure_token(identity).await?,
        WorkloadProvider::Aws => aws_attestation(identity, now_ms).await?,
    };
    Ok(Map::from_iter([
        ("AUTHENTICATOR".to_owned(), json!(WORKLOAD_IDENTITY)),
        ("PROVIDER".to_owned(), json!(identity.provider.name())),
        ("TOKEN".to_owned(), json!(token)),
    ]))
}

/// The environment variable `name` where `sources` reads it, when set and not empty.
fn variable(sources: &WorkloadSources, name: &str) -> Option<String> {
    match &sources.environment {
        Some(environment) => environment.get(name).cloned(),
        None => match std::env::var(name) {
            Ok(value) => Some(value),
            Err(std::env::VarError::NotPresent | std::env::VarError::NotUnicode(_)) => None,
        },
    }
    .filter(|value| !value.is_empty())
}

/// The text `request` answers with, or why it failed.
async fn fetched(request: reqwest::RequestBuilder) -> Result<String, String> {
    let response = request
        .timeout(Duration::from_secs(METADATA_TIMEOUT_SECS))
        .send()
        .await
        .map_err(|error| error.to_string())?;
    let status = response.status();
    let text = response.text().await.map_err(|error| error.to_string())?;
    match status.is_success() {
        true => Ok(text),
        false => Err(format!("HTTP {}: {}", status.as_u16(), excerpt(&text))),
    }
}

/// A GCP identity token for Snowflake, from the metadata server's default service account.
async fn gcp_token(identity: &WorkloadIdentity) -> Result<String, ApiError> {
    let url = format!(
        "{}/computeMetadata/v1/instance/service-accounts/default/identity?audience={SNOWFLAKE_AUDIENCE}",
        identity.sources.gcp_metadata_url
    );
    let token = fetched(identity.http.get(url).header("Metadata-Flavor", "Google"))
        .await
        .map(|text| text.trim().to_owned())
        .and_then(|token| match token.is_empty() {
            true => Err("it sent no token".to_owned()),
            false => Ok(token),
        });
    token.map_err(|why| {
        ApiError::Auth(format!(
            "can't get a GCP identity token from the metadata server: {why}; run on GCP with a service account, or use another sign-in"
        ))
    })
}

/// An Azure access token for the Entra resource, from App Service's identity endpoint when the environment names one, else the instance metadata service.
async fn azure_token(identity: &WorkloadIdentity) -> Result<String, ApiError> {
    let sources = &identity.sources;
    let resource = encode(
        identity
            .entra_resource
            .as_deref()
            .unwrap_or(DEFAULT_ENTRA_RESOURCE),
    );
    let client_id = variable(sources, "MANAGED_IDENTITY_CLIENT_ID")
        .map(|id| format!("&client_id={}", encode(&id)))
        .unwrap_or_default();
    let aks = [
        "AZURE_CLIENT_ID",
        "AZURE_TENANT_ID",
        "AZURE_FEDERATED_TOKEN_FILE",
    ]
    .map(|name| variable(sources, name));
    if let [Some(_), Some(_), Some(file)] = &aks
        && std::path::Path::new(file).exists()
    {
        return Err(ApiError::Auth(format!(
            "AKS workload identity (AZURE_CLIENT_ID, AZURE_TENANT_ID and AZURE_FEDERATED_TOKEN_FILE {file}) isn't supported yet, and SQLLoad won't sign in as the node's managed identity instead; use another sign-in"
        )));
    }
    let app_service = (
        variable(sources, "IDENTITY_ENDPOINT"),
        variable(sources, "IDENTITY_HEADER"),
    );
    let (request, endpoint) = match app_service {
        (Some(_), None) => {
            return Err(ApiError::Auth(
                "App Service managed identity isn't enabled: IDENTITY_ENDPOINT is set but IDENTITY_HEADER isn't; turn on the app's managed identity, or use another sign-in".to_owned(),
            ));
        }
        (Some(endpoint), Some(header)) => (
            identity
                .http
                .get(format!(
                    "{endpoint}?api-version=2019-08-01&resource={resource}{client_id}"
                ))
                .header("X-IDENTITY-HEADER", header),
            "App Service's identity endpoint",
        ),
        (None, _) => (
            identity
                .http
                .get(format!(
                    "{}/metadata/identity/oauth2/token?api-version=2018-02-01&resource={resource}{client_id}",
                    sources.instance_metadata_url
                ))
                .header("Metadata", "true"),
            "the instance metadata service",
        ),
    };
    let token = fetched(request).await.and_then(|text| {
        let body: Value =
            serde_json::from_str(&text).map_err(|error| format!("{error}: {}", excerpt(&text)))?;
        body["access_token"]
            .as_str()
            .filter(|token| !token.is_empty())
            .map(str::to_owned)
            .ok_or_else(|| format!("it sent no access_token: {}", excerpt(&text)))
    });
    token.map_err(|why| {
        ApiError::Auth(format!(
            "can't get an Azure access token from {endpoint}: {why}; run on Azure with a managed identity, or use another sign-in"
        ))
    })
}

/// An AWS attestation: a `GetCallerIdentity` request signed with the workload's credentials, never sent, as base64 JSON.
async fn aws_attestation(identity: &WorkloadIdentity, now_ms: i64) -> Result<String, ApiError> {
    let region = aws_region(identity).await?;
    let endpoint = match &identity.sts {
        Some(endpoint) => endpoint.clone(),
        None => regional_sts(&region)?,
    };
    let keys = aws_keys(identity, &endpoint).await?;
    let request = caller_identity_request(&keys, &region, &endpoint, now_ms)?;
    Ok(base64::engine::general_purpose::STANDARD.encode(request.to_string()))
}

/// The workload's AWS region: `AWS_REGION`, else `AWS_DEFAULT_REGION`, else the instance metadata service's.
async fn aws_region(identity: &WorkloadIdentity) -> Result<String, ApiError> {
    let sources = &identity.sources;
    if let Some(region) =
        variable(sources, "AWS_REGION").or_else(|| variable(sources, "AWS_DEFAULT_REGION"))
    {
        return Ok(region);
    }
    imds_get(identity, "placement/region")
        .await
        .map(|region| region.trim().to_owned())
        .and_then(|region| match region.is_empty() {
            true => Err("it sent no region".to_owned()),
            false => Ok(region),
        })
        .map_err(|why| {
            ApiError::Auth(format!(
                "no AWS region: AWS_REGION and AWS_DEFAULT_REGION are unset, and the instance metadata service gave none ({why}); set AWS_REGION, run on AWS, or use another sign-in"
            ))
        })
}

/// The instance metadata `path` below `latest/meta-data/`, read in an IMDSv2 session.
async fn imds_get(identity: &WorkloadIdentity, path: &str) -> Result<String, String> {
    let base = &identity.sources.instance_metadata_url;
    let session = fetched(
        identity
            .http
            .put(format!("{base}/latest/api/token"))
            .header("X-aws-ec2-metadata-token-ttl-seconds", IMDS_SESSION_SECS),
    )
    .await
    .map_err(|why| format!("no IMDSv2 session: {why}"))?;
    fetched(
        identity
            .http
            .get(format!("{base}/latest/meta-data/{path}"))
            .header("X-aws-ec2-metadata-token", session.trim()),
    )
    .await
}

/// The workload's AWS credentials: the environment's keys, else a web identity's assumed role, else ECS container credentials, else the EC2 instance role's.
async fn aws_keys(
    identity: &WorkloadIdentity,
    endpoint: &StsEndpoint,
) -> Result<AwsKeys, ApiError> {
    let sources = &identity.sources;
    let environment_keys =
        variable(sources, "AWS_ACCESS_KEY_ID").zip(variable(sources, "AWS_SECRET_ACCESS_KEY"));
    if let Some((access_key_id, secret)) = environment_keys {
        return Ok(AwsKeys {
            access_key_id,
            secret_access_key: Secret(secret),
            session_token: variable(sources, "AWS_SESSION_TOKEN").map(Secret),
        });
    }
    let web_identity =
        variable(sources, "AWS_WEB_IDENTITY_TOKEN_FILE").zip(variable(sources, "AWS_ROLE_ARN"));
    let relative = variable(sources, "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI");
    let full = variable(sources, "AWS_CONTAINER_CREDENTIALS_FULL_URI");
    let (source, keys) = match (web_identity, relative, full) {
        (Some((file, role)), _, _) => (
            "a web identity",
            web_identity_keys(identity, endpoint, (&file, &role)).await,
        ),
        (None, Some(relative), _) => (
            "the ECS container credentials endpoint",
            container_keys(
                identity
                    .http
                    .get(format!("{}{relative}", sources.ecs_credentials_url)),
            )
            .await,
        ),
        (None, None, Some(full)) => (
            "the container credentials endpoint",
            full_uri_keys(identity, &full).await,
        ),
        (None, None, None) => (
            "the instance metadata service",
            instance_keys(identity).await,
        ),
    };
    keys.map_err(|why| {
        ApiError::Auth(format!(
            "can't get AWS credentials from {source}: {why}; run on AWS with an IAM role, or use another sign-in"
        ))
    })
}

/// The keys of the role `AWS_ROLE_ARN`, assumed at the attestation's STS endpoint with the web identity token in `file`.
async fn web_identity_keys(
    identity: &WorkloadIdentity,
    endpoint: &StsEndpoint,
    (file, role): (&str, &str),
) -> Result<AwsKeys, String> {
    let token = std::fs::read_to_string(file)
        .map_err(|error| format!("can't read AWS_WEB_IDENTITY_TOKEN_FILE {file}: {error}"))?;
    let session = variable(&identity.sources, "AWS_ROLE_SESSION_NAME")
        .unwrap_or_else(|| WEB_IDENTITY_SESSION_NAME.to_owned());
    let url = identity
        .sources
        .sts_url
        .clone()
        .unwrap_or_else(|| endpoint.base_url.clone());
    let form = [
        ("Action", "AssumeRoleWithWebIdentity"),
        ("Version", "2011-06-15"),
        ("RoleArn", role),
        ("RoleSessionName", session.as_str()),
        ("WebIdentityToken", token.trim()),
    ];
    let text = fetched(identity.http.post(format!("{url}/")).form(&form)).await?;
    let field = |name: &str| {
        text.split_once(&format!("<{name}>"))
            .and_then(|(_, rest)| rest.split_once(&format!("</{name}>")))
            .map(|(value, _)| value.trim().to_owned())
            .ok_or_else(|| format!("STS sent no {name}: {}", excerpt(&text)))
    };
    Ok(AwsKeys {
        access_key_id: field("AccessKeyId")?,
        secret_access_key: Secret(field("SecretAccessKey")?),
        session_token: Some(Secret(field("SessionToken")?)),
    })
}

/// The keys at `AWS_CONTAINER_CREDENTIALS_FULL_URI` `url`, which must be https or a plain-http address on this machine or ECS's or EKS Pod Identity's, asked for with the token in `AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE`, else `AWS_CONTAINER_AUTHORIZATION_TOKEN`.
async fn full_uri_keys(identity: &WorkloadIdentity, url: &str) -> Result<AwsKeys, String> {
    let parsed = reqwest::Url::parse(url).map_err(|error| {
        format!("AWS_CONTAINER_CREDENTIALS_FULL_URI {url:?} is not a URL: {error}")
    })?;
    let host = parsed
        .host_str()
        .unwrap_or_default()
        .trim_start_matches('[')
        .trim_end_matches(']');
    let allowed = parsed.scheme() == SECURE_SCHEME
        || (parsed.scheme() == PLAIN_SCHEME
            && (on_this_machine(host) || CONTAINER_CREDENTIALS_HOSTS.contains(&host)));
    if !allowed {
        return Err(format!(
            "AWS_CONTAINER_CREDENTIALS_FULL_URI {url} must be https, or http on this machine or at {}",
            CONTAINER_CREDENTIALS_HOSTS.join(", ")
        ));
    }
    let sources = &identity.sources;
    let token = match variable(sources, "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE") {
        Some(file) => Some(
            std::fs::read_to_string(&file)
                .map_err(|error| {
                    format!("can't read AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE {file}: {error}")
                })?
                .trim_end()
                .to_owned(),
        ),
        None => variable(sources, "AWS_CONTAINER_AUTHORIZATION_TOKEN"),
    };
    let mut request = identity.http.get(url);
    if let Some(token) = token {
        request = request.header("Authorization", token);
    }
    container_keys(request).await
}

/// The keys an ECS-style credentials endpoint answers `request` with.
async fn container_keys(request: reqwest::RequestBuilder) -> Result<AwsKeys, String> {
    json_keys(&fetched(request).await?)
}

/// The keys of the EC2 instance's role, from the instance metadata service.
async fn instance_keys(identity: &WorkloadIdentity) -> Result<AwsKeys, String> {
    let roles = imds_get(identity, "iam/security-credentials/").await?;
    let role = roles.lines().next().unwrap_or_default().trim().to_owned();
    if role.is_empty() {
        return Err("the instance has no IAM role".to_owned());
    }
    json_keys(&imds_get(identity, &format!("iam/security-credentials/{role}")).await?)
}

/// The keys in a credentials endpoint's JSON answer.
fn json_keys(text: &str) -> Result<AwsKeys, String> {
    let body: Value =
        serde_json::from_str(text).map_err(|error| format!("{error}: {}", excerpt(text)))?;
    let field = |name: &str| {
        body[name]
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| format!("it sent no {name}"))
    };
    Ok(AwsKeys {
        access_key_id: field("AccessKeyId")?,
        secret_access_key: Secret(field("SecretAccessKey")?),
        session_token: body["Token"].as_str().map(|token| Secret(token.to_owned())),
    })
}

/// The STS `GetCallerIdentity` POST to `endpoint`, with Snowflake's audience header, signed with `keys` for `region` at `now_ms` as SigV4 defines: its `url`, `method` and `headers`.
pub(crate) fn caller_identity_request(
    keys: &AwsKeys,
    region: &str,
    endpoint: &StsEndpoint,
    now_ms: i64,
) -> Result<Value, ApiError> {
    let authority = endpoint.authority.as_str();
    let time = chrono::DateTime::from_timestamp_millis(now_ms)
        .ok_or_else(|| ApiError::Protocol("the clock is out of range".to_owned()))?;
    let amz_date = time.format("%Y%m%dT%H%M%SZ").to_string();
    let date = time.format("%Y%m%d").to_string();
    let mut headers: Vec<(&str, String)> = vec![
        ("Host", authority.to_owned()),
        ("X-Amz-Date", amz_date.clone()),
        ("X-Snowflake-Audience", SNOWFLAKE_AUDIENCE.to_owned()),
    ];
    if let Some(session) = &keys.session_token {
        headers.push(("X-Amz-Security-Token", session.expose().to_owned()));
    }
    let mut canonical: Vec<(String, &str)> = headers
        .iter()
        .map(|(name, value)| (name.to_ascii_lowercase(), value.trim()))
        .collect();
    canonical.sort();
    let canonical_headers: String = canonical
        .iter()
        .map(|(name, value)| format!("{name}:{value}\n"))
        .collect();
    let signed_headers = canonical
        .iter()
        .map(|(name, _)| name.as_str())
        .collect::<Vec<_>>()
        .join(";");
    let canonical_request = format!(
        "POST\n/\n{GET_CALLER_IDENTITY_QUERY}\n{canonical_headers}\n{signed_headers}\n{}",
        hex::encode(Sha256::digest(b""))
    );
    let scope = format!("{date}/{region}/sts/aws4_request");
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        hex::encode(Sha256::digest(canonical_request.as_bytes()))
    );
    let mut key = format!("AWS4{}", keys.secret_access_key.expose()).into_bytes();
    for part in [date.as_str(), region, "sts", "aws4_request"] {
        key = hmac_sha256(&key, part.as_bytes());
    }
    let signature = hex::encode(hmac_sha256(&key, string_to_sign.as_bytes()));
    headers.push((
        "Authorization",
        format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
            keys.access_key_id
        ),
    ));
    let headers: Map<String, Value> = headers
        .into_iter()
        .map(|(name, value)| (name.to_owned(), json!(value)))
        .collect();
    Ok(json!({
        "url": format!("{}/?{GET_CALLER_IDENTITY_QUERY}", endpoint.base_url),
        "method": "POST",
        "headers": headers,
    }))
}

/// Refuse `account_url` unless the login there is Snowflake's own (https, on a host ending in one of `SNOWFLAKE_HOST_SUFFIXES`) or this machine's, as a workload identity attestation is a cloud credential anyone who receives it can sign in with.
pub(crate) fn checked_login_host(account_url: &str) -> Result<(), ApiError> {
    let login = format!("{account_url}/session/v1/login-request");
    let parsed = reqwest::Url::parse(&login).map_err(|error| {
        ApiError::Auth(format!(
            "workload identity can't sign in at {account_url:?}, which is not a web address: {error}"
        ))
    })?;
    let host = parsed
        .host_str()
        .unwrap_or_default()
        .trim_start_matches('[')
        .trim_end_matches(']')
        .trim_end_matches('.')
        .to_ascii_lowercase();
    let snowflake = parsed.scheme() == SECURE_SCHEME
        && SNOWFLAKE_HOST_SUFFIXES
            .iter()
            .any(|suffix| host.ends_with(suffix));
    let local = [SECURE_SCHEME, PLAIN_SCHEME].contains(&parsed.scheme()) && on_this_machine(&host);
    match snowflake || local {
        true => Ok(()),
        false => Err(ApiError::Auth(format!(
            "workload identity signs in only at Snowflake's own hosts (https, *{}), as its attestation is a cloud credential; the login host is {}://{host}; check account and base_url, or use another sign-in",
            SNOWFLAKE_HOST_SUFFIXES.join(", *"),
            parsed.scheme()
        ))),
    }
}

/// The STS endpoint `workload_identity_host` names, read as the Snowflake connector reads it: a bare host (https) or an http or https URL with no path, query, fragment or user info.
pub(crate) fn sts_endpoint(host: &str) -> Result<StsEndpoint, ApiError> {
    let host = host.trim();
    let url = match host.contains("://") {
        true => host.to_owned(),
        false => format!("{SECURE_SCHEME}://{host}"),
    };
    let refused = |why: String| ApiError::Auth(format!("workload_identity_host {host:?} {why}"));
    let parsed =
        reqwest::Url::parse(&url).map_err(|error| refused(format!("is not a host: {error}")))?;
    if ![SECURE_SCHEME, PLAIN_SCHEME].contains(&parsed.scheme()) {
        return Err(refused(format!(
            "must use https or http, not {}",
            parsed.scheme()
        )));
    }
    let name = parsed
        .host_str()
        .filter(|name| !name.is_empty())
        .ok_or_else(|| refused("names no host".to_owned()))?;
    if !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return Err(refused(
            "must not contain user info, a query or a fragment".to_owned(),
        ));
    }
    if !parsed.path().trim_end_matches('/').is_empty() {
        return Err(refused("must not contain a path".to_owned()));
    }
    let authority = match parsed.port() {
        Some(port) => format!("{name}:{port}"),
        None => name.to_owned(),
    };
    Ok(StsEndpoint {
        base_url: format!("{}://{authority}", parsed.scheme()),
        authority,
    })
}

/// The regional STS endpoint of `region`, refused in a partition whose STS host is not `sts.{region}.amazonaws.com`.
fn regional_sts(region: &str) -> Result<StsEndpoint, ApiError> {
    if OTHER_PARTITION_REGION_PREFIXES
        .iter()
        .any(|prefix| region.starts_with(prefix))
    {
        return Err(ApiError::Auth(format!(
            "AWS region {region} is in a partition whose STS host SQLLoad doesn't know; set workload_identity_host to its STS host"
        )));
    }
    let authority = format!("sts.{region}.amazonaws.com");
    Ok(StsEndpoint {
        base_url: format!("{SECURE_SCHEME}://{authority}"),
        authority,
    })
}

/// Whether `host` is this machine: a loopback address or `localhost`.
fn on_this_machine(host: &str) -> bool {
    match host.parse::<IpAddr>() {
        Ok(address) => address.is_loopback(),
        Err(_) => host.eq_ignore_ascii_case(LOCALHOST),
    }
}

/// The start of a service's answer, for an error.
fn excerpt(text: &str) -> String {
    text.chars().take(METADATA_ERROR_CHARS).collect()
}

/// `text` percent-encoded, every byte but the unreserved ones (RFC 3986), as a query value.
fn encode(text: &str) -> String {
    text.bytes()
        .map(|byte| match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (byte as char).to_string()
            }
            _ => format!("%{byte:02X}"),
        })
        .collect()
}

/// HMAC-SHA256 of `data` with `key`.
fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    match <Hmac<Sha256> as Mac>::new_from_slice(key) {
        Ok(mut mac) => {
            mac.update(data);
            mac.finalize().into_bytes().to_vec()
        }
        Err(_) => Vec::new(),
    }
}
