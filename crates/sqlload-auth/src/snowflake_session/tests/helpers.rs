use std::io::{Read, Write};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, Method, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use serde_json::{Value, json};

use crate::auth::_helpers::sign_in::SignInIo;
use crate::auth::_helpers::token_cache::{read_entry, write_entry};
use crate::auth::models::{AuthConfig, Authenticator, OauthTokens, Secret, SnowflakeConfig};
use crate::http::main::http_client::build_http_client;
use crate::http::models::ConnectionCounter;
use crate::snowflake_session::models::DriverSession;
use crate::snowflake_session::tests::test_types::{
    FakeLogin, PasswordLoginTestCase, RenewalFake, SessionRenewalTestCase, SsoFake,
    SsoLoginTestCase,
};

type SharedLogin = Arc<Mutex<FakeLogin>>;
type SharedRenewal = Arc<Mutex<RenewalFake>>;

pub(crate) fn block_on<T>(body: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
        .block_on(body)
}

/// A Snowflake connection for `user`, to the fake at `base` when given, signing in with `auth`.
pub(crate) fn password_config(
    user: &str,
    base: Option<String>,
    auth: AuthConfig,
) -> SnowflakeConfig {
    SnowflakeConfig {
        account: "acct".to_owned(),
        user: user.to_owned(),
        auth,
        role: None,
        warehouse: None,
        database: "RAW".to_owned(),
        schema: "PUBLIC".to_owned(),
        base_url: base,
        session: Default::default(),
    }
}

fn field(data: &Value, name: &str) -> String {
    data[name].as_str().unwrap_or("-").to_owned()
}

/// A login's answer, as Snowflake's login endpoint gives it: password `pw`, Duo passcode `123456`, MFA token `mfa-1`.
async fn login(State(state): State<SharedLogin>, body: String) -> String {
    let body: Value = serde_json::from_str(&body).unwrap_or_default();
    let data = &body["data"];
    let in_flight = field(&body, "inFlightCtx");
    let asked = data["SESSION_PARAMETERS"]["CLIENT_REQUEST_MFA_TOKEN"] == json!(true);
    let Ok(mut fake) = state.lock() else {
        return String::new();
    };
    let mfa_asked = asked || (in_flight != "-" && fake.mfa_asked_in_flight);
    fake.logins.push(format!(
        "{} {} {} {} {in_flight} {}",
        field(data, "PASSWORD"),
        field(data, "EXT_AUTHN_DUO_METHOD"),
        field(data, "PASSCODE"),
        field(data, "TOKEN"),
        asked,
    ));
    let method = field(data, "EXT_AUTHN_DUO_METHOD");
    let tokens = |fake: &mut FakeLogin| {
        fake.sessions += 1;
        json!({"success": true, "data": {
            "token": format!("session-{}", fake.sessions),
            "masterToken": "master",
            "validityInSeconds": 3600,
            "mfaToken": mfa_asked.then_some("mfa-1"),
        }})
    };
    let answer = match (in_flight.as_str(), field(data, "PASSWORD").as_str()) {
        ("ctx-push", _) if method == "push" => {
            json!({"success": true, "data": {"nextAction": "EXT_AUTHN_SUCCESS", "inFlightCtx": "ctx-done"}})
        }
        ("ctx-done", _) => tokens(&mut fake),
        (_, "change") => json!({"success": true, "data": {"nextAction": "PWD_CHANGE"}}),
        (_, "pw") if !fake.mfa_required => tokens(&mut fake),
        (_, "pw") if method == "passcode" && field(data, "PASSCODE") == "123456" => {
            tokens(&mut fake)
        }
        (_, "pw123456") if method == "passcode" && field(data, "PASSCODE") == "-" => {
            tokens(&mut fake)
        }
        (_, "pw") if field(data, "TOKEN") == "mfa-1" => tokens(&mut fake),
        (_, "pw") if method == "-" => {
            fake.mfa_asked_in_flight = asked;
            json!({"success": true, "data": {"nextAction": "EXT_AUTHN_DUO_ALL", "inFlightCtx": "ctx-push"}})
        }
        _ => {
            json!({"success": false, "code": "390100", "message": "Incorrect username or password was specified."})
        }
    };
    answer.to_string()
}

/// A statement's answer: it runs only in a session the fake opened.
async fn query(headers: HeaderMap) -> String {
    let authorization = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    let signed_in = authorization.starts_with("Snowflake Token=\"session-");
    json!({"success": signed_in, "code": if signed_in { "" } else { "390101" }, "data": {"rowset": [["1"]]}})
        .to_string()
}

/// The last of `test_case`'s runs' outcome (`ok`, or its error), each login request the fake saw, and what the MFA token cache holds afterwards.
pub(crate) fn password_login_outcome(
    test_case: &PasswordLoginTestCase,
) -> (String, Vec<String>, String) {
    let folder = tempfile::tempdir().expect("temporary folder");
    let file = folder.path().join("tokens.json");
    let fake: SharedLogin = Arc::new(Mutex::new(FakeLogin {
        mfa_required: test_case.mfa_required,
        ..FakeLogin::default()
    }));
    let (outcome, key) = block_on(async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("port");
        let base = format!("http://{}", listener.local_addr().expect("address"));
        let router = Router::new()
            .route("/session/v1/login-request", post(login))
            .route("/queries/v1/query-request", post(query))
            .with_state(fake.clone());
        tokio::spawn(async move { axum::serve(listener, router).await });
        let key = format!("{base} LOADER MFA");
        test_case.cached_mfa_token.into_iter().for_each(|token| {
            let cached = OauthTokens {
                access_token: Secret(token.to_owned()),
                renew_after: u64::MAX,
                refresh_token: None,
                refresh_expires_at: None,
            };
            write_entry(&file, &key, &cached).expect("cache");
        });
        let auth = AuthConfig::Password {
            password: Secret(test_case.password.to_owned()),
            passcode: test_case.passcode.map(|code| Secret(code.to_owned())),
            passcode_in_password: test_case.passcode_in_password,
            cache_mfa_token: test_case.cache_mfa_token,
        };
        let config = password_config("loader", Some(base), auth);
        let mut outcome = "ok".to_owned();
        for _ in 0..test_case.runs {
            let auth = Authenticator::from_config(&config)
                .expect("authenticator")
                .with_token_cache_file(file.clone());
            let http = build_http_client(&ConnectionCounter::default()).expect("client");
            let session = DriverSession::new(http, Arc::new(auth), &config);
            outcome = session
                .run("SELECT 1")
                .await
                .map_or_else(|error| error.to_string(), |()| "ok".to_owned());
        }
        (outcome, key)
    });
    let logins = fake.lock().expect("fake").logins.clone();
    let cache = read_entry(&file, &key).map_or_else(
        || "nothing cached".to_owned(),
        |cached| {
            format!(
                "token {:?} renewal due: {}",
                cached.access_token.expose(),
                cached.renew_after == 0
            )
        },
    );
    (outcome, logins, cache)
}

/// Why a password sign-in with `password` has no bearer token, and whether its debug output shows the password.
pub(crate) fn password_bearer_outcome(password: &str) -> (String, bool) {
    let auth = AuthConfig::Password {
        password: Secret(password.to_owned()),
        passcode: None,
        passcode_in_password: false,
        cache_mfa_token: false,
    };
    let auth =
        Authenticator::from_config(&password_config("loader", None, auth)).expect("authenticator");
    let refusal = block_on(auth.bearer())
        .map_or_else(|error| error.to_string(), |_| "a bearer token".to_owned());
    (refusal, format!("{auth:?}").contains(password))
}

/// Sessions last one second; a query of `SLOW` runs until polled, `SHORT` reports more rows than it sends, and `COPY` (DML) reports the rows it unloaded.
async fn renewal_fake(
    State(state): State<SharedRenewal>,
    uri: Uri,
    headers: HeaderMap,
    body: String,
) -> String {
    let body: Value = serde_json::from_str(&body).unwrap_or_default();
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .trim_start_matches("Snowflake Token=\"")
        .trim_end_matches('"')
        .to_owned();
    let Ok(mut fake) = state.lock() else {
        return String::new();
    };
    fake.requests.push(format!("{} {token}", uri.path()));
    let answer = match uri.path() {
        "/session/v1/login-request" => {
            fake.sessions += 1;
            json!({"success": true, "data": {"token": format!("session-{}", fake.sessions), "masterToken": "master", "validityInSeconds": 1}})
        }
        "/session/token-request" if token == "master" => {
            fake.sessions += 1;
            json!({"success": true, "data": {"sessionToken": format!("session-{}", fake.sessions), "validityInSecondsST": 1}})
        }
        "/queries/v1/query-request" if body["sqlText"] == "SLOW" => {
            fake.expire_poll = true;
            json!({"success": true, "code": "333334", "data": {"getResultUrl": "/queries/q/result"}})
        }
        "/queries/v1/query-request" if body["sqlText"] == "COPY" => {
            json!({"success": true, "data": {"total": 5, "statementTypeId": 12544, "rowset": [["5"]]}})
        }
        "/queries/v1/query-request" if body["sqlText"] == "SHORT" => {
            json!({"success": true, "data": {"total": 3, "rowset": [["1"]]}})
        }
        "/queries/v1/query-request" => {
            json!({"success": true, "data": {"total": 1, "rowset": [["1"]]}})
        }
        "/queries/q/result" if fake.expire_poll => {
            fake.expire_poll = false;
            json!({"success": false, "code": "390112", "message": "Your session has expired."})
        }
        "/queries/q/result" => json!({"success": true, "data": {"total": 1, "rowset": [["1"]]}}),
        _ => json!({"success": false, "code": "390101", "message": "no"}),
    };
    answer.to_string()
}

/// What each of `test_case`'s steps gave in one password session, joined with `, `, and each request the fake saw.
pub(crate) fn session_renewal_outcome(test_case: &SessionRenewalTestCase) -> (String, Vec<String>) {
    let fake: SharedRenewal = Arc::default();
    let outcome = block_on(async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("port");
        let base = format!("http://{}", listener.local_addr().expect("address"));
        let router = Router::new()
            .fallback(renewal_fake)
            .with_state(fake.clone());
        tokio::spawn(async move { axum::serve(listener, router).await });
        let auth = AuthConfig::Password {
            password: Secret("pw".to_owned()),
            passcode: None,
            passcode_in_password: false,
            cache_mfa_token: false,
        };
        let config = password_config("reader", Some(base), auth);
        let http = build_http_client(&ConnectionCounter::default()).expect("client");
        let auth = Arc::new(Authenticator::from_config(&config).expect("authenticator"));
        let session = DriverSession::new(http, auth, &config);
        let mut outcomes = Vec::new();
        for (statement, wait_millis) in test_case.steps {
            tokio::time::sleep(Duration::from_millis(*wait_millis)).await;
            let rows = match session.query(statement).await {
                Ok(data) => session.result_rows(&data).await,
                Err(error) => Err(error),
            };
            outcomes.push(rows.map_or_else(
                |error| format!("{statement}: {error}"),
                |rows| format!("{statement}: {} rows", rows.len()),
            ));
        }
        outcomes.join(", ")
    });
    let requests = fake.lock().expect("fake").requests.clone();
    (outcome, requests)
}

type SharedSso = Arc<Mutex<SsoFake>>;

/// Snowflake and its Okta: the browser's SAML token is `saml-1` with proof key `proof-1`, a login that asks to cache gets ID token `id-1`, and Okta takes user `loader` with password `pw`.
async fn sso_fake(
    State(state): State<SharedSso>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: String,
) -> Response {
    let request: Value = serde_json::from_str(&body).unwrap_or_default();
    let data = &request["data"];
    let field = |name: &str| data[name].as_str().unwrap_or("-").to_owned();
    let host = headers
        .get("host")
        .and_then(|host| host.to_str().ok())
        .unwrap_or_default()
        .to_owned();
    let port = host.rsplit(':').next().unwrap_or_default().to_owned();
    let Ok(mut fake) = state.lock() else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let authenticator = match field("AUTHENTICATOR") {
        okta if okta.starts_with("http") => "okta".to_owned(),
        other => other,
    };
    let saml = data["RAW_SAML_RESPONSE"]
        .as_str()
        .is_some_and(|html| html.contains("SAMLResponse"));
    fake.requests.push(match uri.path() {
        "/session/authenticator-request" => format!("authenticator-request {authenticator}"),
        "/session/v1/login-request" => format!(
            "login {} {} {} {}",
            field("AUTHENTICATOR"),
            field("TOKEN"),
            field("PROOF_KEY"),
            if saml { "saml" } else { "-" }
        ),
        path => format!("{method} {path}"),
    });
    let caches = data["SESSION_PARAMETERS"]["CLIENT_STORE_TEMPORARY_CREDENTIAL"] == json!(true);
    let answer = match uri.path() {
        "/session/authenticator-request" if authenticator == "EXTERNALBROWSER" => json!({
            "success": true,
            "data": {
                "ssoUrl": match fake.bad_sso_url {
                    true => "file:///etc/passwd".to_owned(),
                    false => format!("http://127.0.0.1:{}/?token=saml-1", field("BROWSER_MODE_REDIRECT_PORT")),
                },
                "proofKey": "proof-1",
            },
        }),
        "/session/authenticator-request" => {
            let token_host = match fake.foreign_okta {
                true => format!("localhost:{port}"),
                false => host.clone(),
            };
            json!({"success": true, "data": {
                "tokenUrl": format!("http://{token_host}/okta/token"),
                "ssoUrl": format!("http://{host}/okta/sso"),
            }})
        }
        "/okta/token" if request == json!({"username": "loader", "password": "pw"}) => {
            json!({"sessionToken": "ott-1"})
        }
        "/okta/token" => return StatusCode::UNAUTHORIZED.into_response(),
        "/okta/sso"
            if uri
                .query()
                .is_some_and(|query| query.contains("onetimetoken=ott-1")) =>
        {
            let post_back = match fake.foreign_post_back {
                true => "https://elsewhere.example.com/fed/login".to_owned(),
                false => format!("http://{host}/fed/login"),
            };
            let escaped = post_back.replace(':', "&#x3a;").replace('/', "&#x2f;");
            return format!(
                "<html><body><form method=\"post\" action=\"{escaped}\"><input name=\"SAMLResponse\" value=\"s\"/></form></body></html>"
            )
            .into_response();
        }
        "/session/v1/login-request" => {
            let signed_in = match (field("AUTHENTICATOR").as_str(), field("TOKEN").as_str()) {
                ("EXTERNALBROWSER", "saml-1") => field("PROOF_KEY") == "proof-1",
                ("ID_TOKEN", token) => token == "id-1",
                _ => saml,
            };
            match signed_in {
                true if fake.refuses_role => {
                    json!({"success": false, "code": "390189", "message": "Role is not granted."})
                }
                true => json!({"success": true, "data": {
                    "token": "session", "masterToken": "master", "validityInSeconds": 3600,
                    "idToken": caches.then_some("id-1"),
                }}),
                false if field("AUTHENTICATOR") == "ID_TOKEN" => {
                    json!({"success": false, "code": "390195", "message": "The provided ID Token is invalid."})
                }
                false => {
                    json!({"success": false, "code": "390100", "message": "Incorrect sign-in."})
                }
            }
        }
        "/queries/v1/query-request" => json!({"success": true, "data": {}}),
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    answer.to_string().into_response()
}

/// A browser that follows the address it is given to the sign-in listener, or none; when `declines_from` names the account's site, its page posts the token there with the person declining to keep the ID token.
fn sso_sign_in_io(terminal: bool, opens_browser: bool, declines_from: Option<String>) -> SignInIo {
    SignInIo {
        terminal: Box::new(move || terminal),
        open_browser: Box::new(move |url: &str| {
            let Ok(url) = reqwest::Url::parse(url) else {
                return false;
            };
            if opens_browser {
                let declines_from = declines_from.clone();
                std::thread::spawn(move || {
                    let address = (
                        url.host_str().unwrap_or_default().to_owned(),
                        url.port().unwrap_or(80),
                    );
                    if let Ok(mut stream) = std::net::TcpStream::connect(address) {
                        let _ = match &declines_from {
                            Some(origin) => {
                                let body = r#"{"token":"saml-1","consent":false}"#;
                                write!(
                                    stream,
                                    "POST / HTTP/1.1\r\nHost: localhost\r\nOrigin: {origin}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                                    body.len()
                                )
                            }
                            None => write!(
                                stream,
                                "GET /?{} HTTP/1.1\r\nHost: localhost\r\n\r\n",
                                url.query().unwrap_or_default()
                            ),
                        };
                        let _ = stream.read_to_string(&mut String::new());
                    }
                });
            }
            opens_browser
        }),
        read_line: Box::new(|| Ok("http://localhost:9/?token=saml-1\n".to_owned())),
    }
}

/// Runs `test_case`'s single sign-on against the fake: the last run's error, the requests the fake saw, and the ID token cached afterwards.
pub(crate) fn sso_login_outcome(
    test_case: &SsoLoginTestCase,
) -> (Option<String>, Vec<String>, Option<String>) {
    let folder = tempfile::tempdir().expect("temporary folder");
    let file = folder.path().join("tokens.json");
    let fake_state: SharedSso = Arc::new(Mutex::new(SsoFake {
        foreign_okta: test_case.foreign_okta,
        foreign_post_back: test_case.foreign_post_back,
        refuses_role: test_case.refuses_role,
        bad_sso_url: test_case.bad_sso_url,
        ..SsoFake::default()
    }));
    let (outcome, cache_key) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
        .block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("port");
            let base = format!("http://{}", listener.local_addr().expect("address"));
            let router = Router::new()
                .fallback(sso_fake)
                .with_state(fake_state.clone());
            tokio::spawn(async move { axum::serve(listener, router).await });
            if let Some(token) = test_case.cached_id_token {
                let cached = OauthTokens {
                    access_token: Secret(token.to_owned()),
                    renew_after: u64::MAX,
                    refresh_token: None,
                    refresh_expires_at: None,
                };
                write_entry(&file, &format!("{base} LOADER ID_TOKEN"), &cached).expect("cache");
            }
            let cache_key = format!("{base} LOADER ID_TOKEN");
            let declines_from = test_case.declines_cache.then(|| base.clone());
            let auth = match test_case.okta_password {
                Some(password) => AuthConfig::Okta {
                    url: base.clone(),
                    password: Secret(password.to_owned()),
                },
                None => AuthConfig::ExternalBrowser {
                    cache_id_token: test_case.cache_id_token,
                },
            };
            let config = SnowflakeConfig {
                account: "acct".to_owned(),
                user: "loader".to_owned(),
                auth,
                role: None,
                warehouse: None,
                database: "RAW".to_owned(),
                schema: "PUBLIC".to_owned(),
                base_url: Some(base.clone()),
                session: Default::default(),
            };
            let mut outcome = Ok(());
            for _ in 0..test_case.runs {
                let auth = Authenticator::from_config(&config)
                    .expect("authenticator")
                    .with_token_cache_file(file.clone())
                    .with_sign_in_io(sso_sign_in_io(
                        test_case.terminal,
                        test_case.opens_browser,
                        declines_from.clone(),
                    ));
                let http = build_http_client(&ConnectionCounter::default()).expect("client");
                let session = DriverSession::new(http, Arc::new(auth), &config);
                outcome = session
                    .run("SELECT 1")
                    .await
                    .map_err(|error| error.to_string());
            }
            (outcome, cache_key)
        });
    let requests = fake_state.lock().expect("fake").requests.clone();
    let cached = read_entry(&file, &cache_key)
        .filter(|cached| cached.renew_after > 0)
        .map(|cached| cached.access_token.expose().to_owned());
    (outcome.err(), requests, cached)
}
