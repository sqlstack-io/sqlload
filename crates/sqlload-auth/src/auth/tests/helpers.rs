use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, Method, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, post};
use base64::Engine;
use jsonwebtoken::{Algorithm, DecodingKey, Validation};
use serde_json::json;

use crate::auth::_helpers::google_oauth::{cache_key, google_access_token};
use crate::auth::_helpers::jwt::{KeyPair, KeySource, read_key_pair, sign_jwt};
use crate::auth::_helpers::oauth::{challenge, fresh_access_token, now_secs};
use crate::auth::_helpers::sign_in::SignInIo;
use crate::auth::_helpers::token_cache::{read_entry, write_cached, write_entry};
use crate::auth::models::{
    AuthConfig, Authenticator, GoogleUser, OauthClient, OauthState, OauthTokens, Secret,
    SnowflakeConfig, WorkloadSources,
};
use crate::auth::tests::test_types::{
    ClientCredentialsTestCase, FakeClientCredentials, FakeGoogle, FakeOauth, KeyPairTestCase,
    KeySourcesTestCase, LifecycleOutcome, TokenLifecycleTestCase, UserTokenOutcome,
    UserTokenTestCase, WorkloadIdentityTestCase,
};
use crate::http::main::http_client::build_http_client;
use crate::http::models::ConnectionCounter;

type Shared = Arc<Mutex<FakeOauth>>;

/// The scope the Google tests ask for.
const GOOGLE_TEST_SCOPE: &str = "https://www.googleapis.com/auth/spreadsheets.readonly";

pub(crate) fn block_on<T>(
    body: impl std::future::Future<Output = Result<T, String>>,
) -> Result<T, String> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| error.to_string())?
        .block_on(body)
}

/// A client of the fake at `base` signing in `loader` as role `loader`, caching in `file`.
pub(crate) fn test_client(base: &str, file: &Path, user: &str) -> Result<OauthClient, String> {
    Ok(OauthClient {
        account_url: base.to_owned(),
        client_id: "LOCAL_APPLICATION".to_owned(),
        client_secret: None,
        redirect_uri: None,
        user: user.to_owned(),
        role: Some("loader".to_owned()),
        cache_file: file.to_owned(),
        http: build_http_client(&ConnectionCounter::default())
            .map_err(|error| error.to_string())?,
        signed_in_as: Default::default(),
    })
}

/// Tokens whose access token is due for renewal `left` seconds after `now`; a refresh token named `expired-…` expired a second before `now`.
pub(crate) fn tokens(now: u64, access: &str, left: i64, refresh: Option<&str>) -> OauthTokens {
    OauthTokens {
        access_token: Secret(access.to_owned()),
        renew_after: now.saturating_add_signed(left),
        refresh_token: refresh.map(|token| Secret(token.to_owned())),
        refresh_expires_at: refresh
            .filter(|token| token.starts_with("expired-"))
            .map(|_| now - 1),
    }
}

/// Ask for a token as `test_case` sets things up, against a fresh fake and cache.
pub(crate) async fn lifecycle(
    test_case: &TokenLifecycleTestCase,
) -> Result<LifecycleOutcome, String> {
    let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
    let fake: Shared = Arc::new(Mutex::new(FakeOauth {
        revoked: test_case
            .revoked
            .iter()
            .map(|token| (*token).to_owned())
            .collect(),
        username: test_case.username.to_owned(),
        refusal: test_case.refusal.map(str::to_owned),
        ..FakeOauth::default()
    }));
    let base = start_fake_oauth(fake.clone()).await?;
    let client = test_client(&base, &folder.path().join("tokens.json"), test_case.user)?;
    *client
        .signed_in_as
        .lock()
        .map_err(|error| error.to_string())? = test_case.signed_in_before.map(str::to_owned);
    let now = now_secs();
    test_case
        .cached
        .map(|(access, left, refresh)| write_cached(&client, &tokens(now, access, left, refresh)))
        .transpose()?;
    let io = fake_io(test_case.terminal, test_case.browser, fake.clone())?;
    let state = tokio::sync::Mutex::new(OauthState {
        tokens: test_case
            .held
            .map(|(access, left, refresh)| tokens(now, access, left, refresh)),
        failure: None,
    });
    let outcome = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        fresh_access_token(&client, &state, &io),
    )
    .await
    .map_err(|_| "no token within 5 s, under the listener's read limit".to_owned())?
    .unwrap_or_else(|error| error.to_string());
    let grants = fake
        .lock()
        .map(|fake| fake.grants.clone())
        .map_err(|error| error.to_string())?;
    let cached_refresh = read_entry(
        &client.cache_file,
        &crate::auth::_helpers::token_cache::cache_key(&client),
    )
    .and_then(|cached| cached.refresh_token)
    .map(|token| token.expose().to_owned());
    let repeated = fresh_access_token(&client, &state, &io)
        .await
        .unwrap_or_else(|error| error.to_string());
    let requests = fake
        .lock()
        .map(|fake| fake.grants.len())
        .map_err(|error| error.to_string())?;
    Ok(LifecycleOutcome {
        outcome,
        grants,
        cached_refresh,
        repeated: (repeated, requests),
    })
}

/// A terminal that is there or not; a browser that, after opening a connection that sends nothing and two forged redirects as another local process could send (another sign-in's state, and an error with no state), follows the sign-in to its redirect; or none, in which case the read line is the address the fake would redirect to, after the person opened the sign-in elsewhere.
fn fake_io(terminal: bool, browser: bool, fake: Shared) -> Result<SignInIo, String> {
    let http =
        build_http_client(&ConnectionCounter::default()).map_err(|error| error.to_string())?;
    let seen = Arc::new(Mutex::new(String::new()));
    let (opened, pasted) = (seen.clone(), seen);
    let io = SignInIo {
        terminal: Box::new(move || terminal),
        open_browser: Box::new(move |url| {
            opened
                .lock()
                .into_iter()
                .for_each(|mut last| url.clone_into(&mut last));
            let (http, url) = (http.clone(), url.to_owned());
            let _following = browser.then(|| {
                tokio::spawn(async move {
                    let query = query_pairs(url.split_once('?').map_or("", |(_, query)| query));
                    let redirect = query.get("redirect_uri").cloned().unwrap_or_default();
                    let port = reqwest::Url::parse(&redirect)
                        .map(|redirect| redirect.port().unwrap_or(80))
                        .unwrap_or_default();
                    let _idle = tokio::net::TcpStream::connect(("127.0.0.1", port)).await;
                    let _forged = http
                        .get(format!("{redirect}?code=evil&state=other"))
                        .send()
                        .await;
                    let _unstated = http
                        .get(format!("{redirect}?error=access_denied"))
                        .send()
                        .await;
                    http.get(url).send().await
                })
            });
            browser
        }),
        read_line: Box::new(move || {
            let url = pasted.lock().map(|url| url.clone()).unwrap_or_default();
            let query = query_pairs(url.split_once('?').map_or("", |(_, query)| query));
            let redirect = query.get("redirect_uri").cloned().unwrap_or_default();
            let state = query.get("state").cloned().unwrap_or_default();
            let challenge = query.get("code_challenge").cloned().unwrap_or_default();
            fake.lock()
                .into_iter()
                .for_each(|mut fake| fake.challenge.clone_from(&challenge));
            Ok(format!("{redirect}?code=fake-code&state={state}\n"))
        }),
    };
    Ok(io)
}

/// Serve the fake's authorization and token endpoints on a free local port.
async fn start_fake_oauth(state: Shared) -> Result<String, String> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|error| error.to_string())?;
    let address = listener.local_addr().map_err(|error| error.to_string())?;
    let router = Router::new()
        .route("/oauth/authorize", get(authorize))
        .route("/oauth/token-request", post(token_request))
        .with_state(state);
    tokio::spawn(async move { axum::serve(listener, router).await });
    Ok(format!("http://{address}"))
}

/// Record the PKCE challenge and redirect back with a code, or with the refusal.
async fn authorize(State(state): State<Shared>, uri: Uri) -> Response {
    let query = query_pairs(uri.query().unwrap_or_default());
    let Ok(mut fake) = state.lock() else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    fake.challenge = query.get("code_challenge").cloned().unwrap_or_default();
    let redirect = query.get("redirect_uri").cloned().unwrap_or_default();
    let returned = query.get("state").cloned().unwrap_or_default();
    let answer = fake.refusal.as_ref().map_or_else(
        || format!("code=fake-code&state={returned}"),
        |error| format!("error={error}&error_description=refused&state={returned}"),
    );
    (
        StatusCode::FOUND,
        [(header::LOCATION, format!("{redirect}?{answer}"))],
    )
        .into_response()
}

/// Exchange the fake code with the verifier of the last challenge, or a refresh token that is not revoked, for new tokens; a refresh token starting `fixed-` is not rotated, so the answer carries none.
async fn token_request(State(state): State<Shared>, body: String) -> Response {
    let form = query_pairs(&body);
    let Ok(mut fake) = state.lock() else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let grant = form.get("grant_type").cloned().unwrap_or_default();
    fake.grants.push(grant.clone());
    let refused = form
        .get("refresh_token")
        .is_some_and(|token| fake.revoked.contains(token))
        || form.get("code").is_some_and(|code| {
            let verified = form
                .get("code_verifier")
                .is_some_and(|verifier| challenge(verifier) == fake.challenge);
            code != "fake-code" || !verified
        });
    let rotates = !form
        .get("refresh_token")
        .is_some_and(|token| token.starts_with("fixed-"));
    fake.issued += u32::from(!refused);
    let issued = fake.issued;
    let username = fake.username.clone();
    (!refused)
        .then(|| {
            serde_json::json!({
                "access_token": format!("access-{issued}"),
                "expires_in": 600,
                "refresh_token": rotates.then(|| format!("refresh-{issued}")),
                "token_type": "Bearer",
                "username": username,
            })
        })
        .map_or_else(
            || {
                let body = r#"{"error":"invalid_grant","message":"refused"}"#;
                (StatusCode::BAD_REQUEST, body.to_owned()).into_response()
            },
            |body| (StatusCode::OK, body.to_string()).into_response(),
        )
}

/// The pairs of a URL-encoded query or form.
fn query_pairs(text: &str) -> BTreeMap<String, String> {
    reqwest::Url::parse(&format!("http://fake/?{text}"))
        .map(|url| url.query_pairs().into_owned().collect())
        .unwrap_or_default()
}

type SharedGoogle = Arc<Mutex<FakeGoogle>>;

/// Ask for an access token as `test_case` sets things up, against a fresh fake Google and cache, then ask again.
pub(crate) async fn user_token_outcome(
    test_case: &UserTokenTestCase,
) -> Result<UserTokenOutcome, String> {
    let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
    let fake: SharedGoogle = Arc::new(Mutex::new(FakeGoogle {
        revoked: test_case
            .revoked
            .iter()
            .map(|token| (*token).to_owned())
            .collect(),
        ..FakeGoogle::default()
    }));
    let base = start_fake_google(fake.clone()).await?;
    let user = GoogleUser {
        client_id: "client.apps.googleusercontent.com".to_owned(),
        client_secret: Secret(test_case.client_secret.to_owned()),
        refresh_token: test_case.configured.map(|token| Secret(token.to_owned())),
        scope: GOOGLE_TEST_SCOPE.to_owned(),
        connection: "sheets".to_owned(),
        authorize_url: format!("{base}/auth"),
        token_url: format!("{base}/token"),
        cache_file: folder.path().join("google-tokens.json"),
    };
    let now = now_secs();
    test_case
        .cached
        .map(|(access, left, refresh)| {
            let tokens = OauthTokens {
                access_token: Secret(access.to_owned()),
                renew_after: now.saturating_add_signed(left),
                refresh_token: Some(Secret(refresh.to_owned())),
                refresh_expires_at: None,
            };
            write_entry(&user.cache_file, &cache_key(&user), &tokens)
        })
        .transpose()?;
    let refused: Option<Secret> = test_case.refused.map(|token| Secret(token.to_owned()));
    let held: tokio::sync::Mutex<Option<(Secret, i64)>> =
        tokio::sync::Mutex::new(refused.clone().map(|token| (token, i64::MAX)));
    let http =
        build_http_client(&ConnectionCounter::default()).map_err(|error| error.to_string())?;
    let io = fake_browser(test_case.terminal, http.clone());
    let first = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        google_access_token(&http, &user, &held, (refused.as_ref(), &io)),
    )
    .await
    .map_err(|_| "no token within 5 s".to_owned())?;
    let retryable = first
        .as_ref()
        .err()
        .is_some_and(|error| error.is_retryable());
    let outcome = first.map_or_else(|error| error.to_string(), |token| token.expose().to_owned());
    let grants = fake
        .lock()
        .map(|fake| fake.grants.clone())
        .map_err(|error| error.to_string())?;
    let cached_refresh = read_entry(&user.cache_file, &cache_key(&user))
        .and_then(|cached| cached.refresh_token)
        .map(|token| token.expose().to_owned());
    let repeated = google_access_token(&http, &user, &held, (None, &io))
        .await
        .map_or_else(|error| error.to_string(), |token| token.expose().to_owned());
    let requests = fake
        .lock()
        .map(|fake| fake.grants.len())
        .map_err(|error| error.to_string())?;
    Ok(UserTokenOutcome {
        outcome,
        retryable,
        grants,
        cached_refresh,
        repeated: (repeated, requests),
    })
}

/// A terminal that is there or not, with a browser that follows the consent page to its redirect; nothing is ever pasted.
fn fake_browser(terminal: bool, http: reqwest::Client) -> SignInIo {
    SignInIo {
        terminal: Box::new(move || terminal),
        open_browser: Box::new(move |url| {
            let (http, url) = (http.clone(), url.to_owned());
            tokio::spawn(async move { http.get(url).send().await });
            true
        }),
        read_line: Box::new(|| Err(std::io::Error::other("nothing is pasted"))),
    }
}

/// Serve the fake's consent page and token endpoint on a free local port.
async fn start_fake_google(state: SharedGoogle) -> Result<String, String> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|error| error.to_string())?;
    let address = listener.local_addr().map_err(|error| error.to_string())?;
    let router = Router::new()
        .route("/auth", get(google_consent))
        .route("/token", post(google_token))
        .with_state(state);
    tokio::spawn(async move { axum::serve(listener, router).await });
    Ok(format!("http://{address}"))
}

/// Record the PKCE challenge and redirect back with a code, when the consent asks for offline read-only access to spreadsheets with the consent screen shown; else with an error.
async fn google_consent(State(state): State<SharedGoogle>, uri: Uri) -> Response {
    let query = query_pairs(uri.query().unwrap_or_default());
    let Ok(mut fake) = state.lock() else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let field = |name: &str| query.get(name).cloned().unwrap_or_default();
    fake.challenge = field("code_challenge");
    let asked = field("scope") == GOOGLE_TEST_SCOPE
        && field("access_type") == "offline"
        && field("prompt") == "consent select_account"
        && field("code_challenge_method") == "S256";
    let answer = ["error=invalid_request", "code=fake-code"][usize::from(asked)];
    let location = format!(
        "{}?{answer}&state={}",
        field("redirect_uri"),
        field("state")
    );
    (StatusCode::FOUND, [(header::LOCATION, location)]).into_response()
}

/// Answer a token request as Google does: `invalid_client` for a wrong secret, 503 for the refresh token `unavailable`, `invalid_grant` for a revoked refresh token or a code whose verifier does not match, else an access token (and a refresh token for a code).
async fn google_token(State(state): State<SharedGoogle>, body: String) -> Response {
    let form = query_pairs(&body);
    let Ok(mut fake) = state.lock() else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let field = |name: &str| form.get(name).cloned().unwrap_or_default();
    fake.grants.push(field("grant_type"));
    fake.issued += 1;
    let issued = fake.issued;
    let refresh = field("refresh_token");
    let exchanged = form.contains_key("code");
    let verified =
        field("code") == "fake-code" && challenge(&field("code_verifier")) == fake.challenge;
    let answers: [(bool, StatusCode, String); 5] = [
        (
            field("client_secret") != "secret",
            StatusCode::UNAUTHORIZED,
            json!({"error": "invalid_client", "error_description": "The OAuth client was not found."}).to_string(),
        ),
        (
            refresh == "unavailable",
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"error": "backend_error", "error_description": "try later"}).to_string(),
        ),
        (
            refresh == "broken",
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("<html>{}</html>", "x".repeat(400)),
        ),
        (
            fake.revoked.contains(&refresh) || (exchanged && !verified),
            StatusCode::BAD_REQUEST,
            json!({"error": "invalid_grant", "error_description": "Token has been expired or revoked."}).to_string(),
        ),
        (
            true,
            StatusCode::OK,
            json!({"access_token": format!("access-{issued}"), "expires_in": 3599, "token_type": "Bearer", "scope": GOOGLE_TEST_SCOPE, "refresh_token": exchanged.then(|| format!("refresh-{issued}"))}).to_string(),
        ),
    ];
    answers
        .into_iter()
        .find(|(applies, _, _)| *applies)
        .map_or_else(
            || StatusCode::INTERNAL_SERVER_ERROR.into_response(),
            |(_, status, body)| (status, body).into_response(),
        )
}

type SharedClientCredentials = Arc<Mutex<FakeClientCredentials>>;

/// Serve a client-credentials token endpoint on every path of a free local port: it takes client `client` with secret `secret` in Basic auth and issues `cc-1`, `cc-2`, …
pub(crate) async fn start_fake_client_credentials(
    state: SharedClientCredentials,
) -> Result<String, String> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|error| error.to_string())?;
    let address = listener.local_addr().map_err(|error| error.to_string())?;
    let router = Router::new()
        .fallback(post(client_credentials_token))
        .with_state(state);
    tokio::spawn(async move { axum::serve(listener, router).await });
    Ok(format!("http://{address}"))
}

async fn client_credentials_token(
    State(state): State<SharedClientCredentials>,
    uri: Uri,
    headers: axum::http::HeaderMap,
    body: String,
) -> Response {
    let authorization = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_owned();
    let Ok(mut fake) = state.lock() else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    fake.requests
        .push((uri.path().to_owned(), authorization.clone(), body));
    let expected = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode("client:secret")
    );
    let token = format!("cc-{}", fake.requests.len());
    (authorization == expected)
        .then(|| json!({"access_token": token, "token_type": "Bearer", "expires_in": fake.expires_in}))
        .map_or_else(
            || {
                (
                    StatusCode::UNAUTHORIZED,
                    json!({"error": "invalid_client", "error_description": "bad secret"}).to_string(),
                )
                    .into_response()
            },
            |body| body.to_string().into_response(),
        )
}

/// A Snowflake connection to the fake at `base` signing in with `auth`, in role `role`.
pub(crate) fn snowflake_config(
    base: &str,
    auth: AuthConfig,
    role: Option<&str>,
) -> SnowflakeConfig {
    SnowflakeConfig {
        account: "acct".to_owned(),
        user: "loader".to_owned(),
        auth,
        role: role.map(str::to_owned),
        warehouse: None,
        database: "RAW".to_owned(),
        schema: "PUBLIC".to_owned(),
        base_url: Some(base.to_owned()),
        session: Default::default(),
    }
}

/// The bearer tokens two requests for one get with `test_case`'s client credentials from a fresh fake, each as `token type`, or `error: ...` for the first refused, joined with `, `; and the path and form of each request the fake saw.
pub(crate) fn client_credentials_outcome(
    test_case: &ClientCredentialsTestCase,
) -> Result<(String, Vec<(String, String)>), String> {
    let fake = Arc::new(Mutex::new(FakeClientCredentials {
        expires_in: test_case.expires_in,
        ..FakeClientCredentials::default()
    }));
    let tokens = block_on(async {
        let base = start_fake_client_credentials(fake.clone()).await?;
        let auth = AuthConfig::OauthClientCredentials {
            client_id: "client".to_owned(),
            client_secret: Secret(test_case.client_secret.to_owned()),
            token_request_url: test_case.token_path.map(|path| format!("{base}{path}")),
            scope: test_case.scope.map(str::to_owned),
        };
        let authenticator =
            Authenticator::from_config(&snowflake_config(&base, auth, test_case.role))
                .map_err(|error| error.to_string())?;
        let mut tokens = Vec::new();
        for _ in 0..2 {
            let Ok(bearer) = authenticator.bearer().await.map_err(|error| {
                tokens.push(format!("error: {error}"));
            }) else {
                break;
            };
            tokens.push(format!("{} {}", bearer.token, bearer.token_type));
        }
        Ok(tokens.join(", "))
    })?;
    let seen = fake
        .lock()
        .map_err(|error| error.to_string())?
        .requests
        .iter()
        .map(|(path, _, form)| (path.clone(), form.clone()))
        .collect();
    Ok((tokens, seen))
}

/// The bearer token an authenticator for `token` gives, as `token type`, its login fields, and how it describes itself, joined with ` / `.
pub(crate) fn oauth_token_outcome(token: &str) -> Result<String, String> {
    let auth = AuthConfig::Oauth {
        token: Secret(token.to_owned()),
    };
    let authenticator =
        Authenticator::from_config(&snowflake_config("http://127.0.0.1:1", auth, None))
            .map_err(|error| error.to_string())?;
    block_on(async {
        let bearer = authenticator
            .bearer()
            .await
            .map_err(|error| error.to_string())?;
        let login = authenticator
            .login_fields()
            .await
            .map_err(|error| error.to_string())?;
        Ok(format!(
            "{} {} / {} / {}",
            bearer.token,
            bearer.token_type,
            serde_json::Value::Object(login),
            authenticator.describe()
        ))
    })
}

/// The fixture file `name`'s path.
pub(crate) fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("src/auth/tests/fixtures")
        .join(name)
}

/// The fixture file `name`'s text.
pub(crate) fn fixture_text(name: &str) -> String {
    std::fs::read_to_string(fixture(name)).unwrap_or_else(|error| format!("{name}: {error}"))
}

/// Whether `test_case`'s key loads as the fixture key pair and signs a JWT the fixture public key verifies, or why it does not load.
pub(crate) fn key_pair_outcome(test_case: &KeyPairTestCase) -> String {
    let path = test_case.file.map(fixture);
    let text = test_case.inline.map(fixture_text);
    let source = path
        .as_deref()
        .map(KeySource::File)
        .or(text.as_deref().map(KeySource::Inline));
    source.map_or_else(
        || "no key".to_owned(),
        |source| {
            read_key_pair(&source, test_case.passphrase)
                .map_or_else(|error| error, |key| fixture_signature(&key))
        },
    )
}

/// Whether `key` is the fixture key pair and signs a JWT its public key verifies.
fn fixture_signature(key: &KeyPair) -> String {
    let public = DecodingKey::from_rsa_pem(fixture_text("public.pem").as_bytes());
    let mut validation = Validation::new(Algorithm::RS256);
    validation.validate_exp = false;
    validation.required_spec_claims.clear();
    let verifies = sign_jwt(key, "ACCT.LOADER", 1_700_000_000, 60)
        .ok()
        .zip(public.ok())
        .is_some_and(|(jwt, public)| {
            jsonwebtoken::decode::<serde_json::Value>(&jwt, &public, &validation).is_ok()
        });
    let same = key.fingerprint == fixture_text("fingerprint.txt").trim();
    format!("fingerprint matches: {same}, JWT verifies: {verifies}")
}

/// Why building a key-pair authenticator from `test_case`'s key sources fails, or `built`.
pub(crate) fn key_sources_outcome(test_case: &KeySourcesTestCase) -> String {
    let auth = AuthConfig::KeyPair {
        private_key_file: test_case.file.map(fixture),
        private_key: test_case.inline.map(|name| Secret(fixture_text(name))),
        passphrase: None,
    };
    Authenticator::from_config(&snowflake_config("http://127.0.0.1:1", auth, None))
        .map_or_else(|error| error.to_string(), |_| "built".to_owned())
}

type SharedRequests = Arc<Mutex<Vec<String>>>;

/// Where a test's metadata services are when none answers: nothing listens on port 1.
const NO_METADATA: &str = "http://127.0.0.1:1";

/// The login fields of a workload identity sign-in as `test_case` sets it up against a fresh fake, an AWS attestation decoded, with how it describes itself and why it has no bearer, joined with ` / `, or the error; and each request the fake saw.
pub(crate) fn workload_identity_outcome(
    test_case: &WorkloadIdentityTestCase,
) -> Result<(String, Vec<String>), String> {
    let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
    let token_file = folder.path().join("web-identity-token");
    std::fs::write(&token_file, "web-identity-jwt\n").map_err(|error| error.to_string())?;
    let auth_token_file = folder.path().join("container-authorization-token");
    std::fs::write(&auth_token_file, "ecs-auth \r\n").map_err(|error| error.to_string())?;
    let requests: SharedRequests = Arc::default();
    let outcome = block_on(async {
        let live = start_fake_metadata(requests.clone()).await?;
        let base = Some(live)
            .filter(|_| test_case.metadata_up)
            .unwrap_or_else(|| NO_METADATA.to_owned());
        let environment = test_case
            .environment
            .iter()
            .map(|(name, value)| {
                (
                    (*name).to_owned(),
                    value
                        .replace("{base}", &base)
                        .replace("{token_file}", &token_file.display().to_string())
                        .replace("{auth_token_file}", &auth_token_file.display().to_string()),
                )
            })
            .collect();
        let sources = WorkloadSources {
            gcp_metadata_url: base.clone(),
            instance_metadata_url: base.clone(),
            ecs_credentials_url: base.clone(),
            sts_url: Some(base.clone()),
            environment: Some(environment),
        };
        let auth = AuthConfig::WorkloadIdentity {
            provider: test_case.provider,
            token: test_case.token.map(|token| Secret(token.to_owned())),
            entra_resource: test_case.entra_resource.map(str::to_owned),
            host: test_case.host.map(str::to_owned),
        };
        let (account, base_url) = test_case.login;
        let config = SnowflakeConfig {
            account: account.to_owned(),
            base_url: base_url.map(str::to_owned),
            ..snowflake_config(NO_METADATA, auth, None)
        };
        let authenticator = Authenticator::from_config(&config)
            .map_err(|error| error.to_string())?
            .with_workload_sources(sources);
        let mut fields = authenticator
            .login_fields()
            .await
            .map_err(|error| error.to_string())?;
        let attestation = fields
            .get("TOKEN")
            .and_then(serde_json::Value::as_str)
            .and_then(|token| base64::engine::general_purpose::STANDARD.decode(token).ok())
            .and_then(|json| serde_json::from_slice::<serde_json::Value>(&json).ok());
        attestation.into_iter().for_each(|request| {
            fields.insert("TOKEN".to_owned(), request);
        });
        let bearer = authenticator
            .bearer()
            .await
            .map(|bearer| bearer.token)
            .unwrap_or_else(|error| error.to_string());
        Ok(format!(
            "{} / {} / {bearer}",
            serde_json::Value::Object(fields),
            authenticator.describe()
        ))
    })
    .unwrap_or_else(|error| error);
    let seen = requests.lock().map_err(|error| error.to_string())?.clone();
    Ok((outcome, seen))
}

/// Serve fakes of GCP's metadata server, Azure's instance metadata service and App Service identity endpoint, AWS's IMDSv2, ECS container credentials and STS on a free local port, recording each request.
async fn start_fake_metadata(state: SharedRequests) -> Result<String, String> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|error| error.to_string())?;
    let address = listener.local_addr().map_err(|error| error.to_string())?;
    let router = Router::new()
        .fallback(any(metadata_answer))
        .with_state(state);
    tokio::spawn(async move { axum::serve(listener, router).await });
    Ok(format!("http://{address}"))
}

/// Answer one request to the fake metadata services as the real ones do when the headers they need are there, else 404.
async fn metadata_answer(
    State(state): State<SharedRequests>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: String,
) -> Response {
    state
        .lock()
        .into_iter()
        .for_each(|mut seen| seen.push(format!("{method} {uri}")));
    let header = |name: &str| {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_owned()
    };
    let keys = |id: &str| {
        json!({"AccessKeyId": id, "SecretAccessKey": "secret", "Token": format!("{id}-session")})
            .to_string()
    };
    let (get, put, post) = (
        method == Method::GET,
        method == Method::PUT,
        method == Method::POST,
    );
    let imds = get && header("X-aws-ec2-metadata-token") == "imds-session";
    let path = uri.path();
    let answers: [(bool, String); 10] = [
        (
            get && path == "/computeMetadata/v1/instance/service-accounts/default/identity"
                && header("Metadata-Flavor") == "Google",
            "gcp-jwt\n".to_owned(),
        ),
        (
            get && path == "/metadata/identity/oauth2/token" && header("Metadata") == "true",
            json!({"access_token": "azure-imds-jwt"}).to_string(),
        ),
        (
            get && path == "/msi/token" && header("X-IDENTITY-HEADER") == "app-header",
            json!({"access_token": "azure-app-jwt"}).to_string(),
        ),
        (
            put && path == "/latest/api/token"
                && header("X-aws-ec2-metadata-token-ttl-seconds") == "300",
            "imds-session".to_owned(),
        ),
        (
            imds && path == "/latest/meta-data/placement/region",
            "eu-west-3".to_owned(),
        ),
        (
            imds && path == "/latest/meta-data/iam/security-credentials/",
            "loader-role\n".to_owned(),
        ),
        (
            imds && path == "/latest/meta-data/iam/security-credentials/loader-role",
            keys("AKIDEC2"),
        ),
        (get && path == "/v2/credentials/task", keys("AKIDECS")),
        (
            get && path == "/full/creds" && header("Authorization") == "ecs-auth",
            keys("AKIDFULL"),
        ),
        (
            post && path == "/"
                && body.contains("Action=AssumeRoleWithWebIdentity")
                && body.contains("WebIdentityToken=web-identity-jwt"),
            "<AssumeRoleWithWebIdentityResponse><AssumeRoleWithWebIdentityResult><Credentials><AccessKeyId>AKIDWEB</AccessKeyId><SecretAccessKey>web-secret</SecretAccessKey><SessionToken>web-session</SessionToken></Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>".to_owned(),
        ),
    ];
    answers
        .into_iter()
        .find(|(applies, _)| *applies)
        .map_or_else(
            || (StatusCode::NOT_FOUND, "no such metadata").into_response(),
            |(_, body)| body.into_response(),
        )
}
