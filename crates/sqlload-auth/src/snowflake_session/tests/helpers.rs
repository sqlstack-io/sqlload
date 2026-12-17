use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, Uri, header};
use axum::routing::post;
use serde_json::{Value, json};

use crate::auth::_helpers::token_cache::{read_entry, write_entry};
use crate::auth::models::{AuthConfig, Authenticator, OauthTokens, Secret, SnowflakeConfig};
use crate::http::main::http_client::build_http_client;
use crate::http::models::ConnectionCounter;
use crate::snowflake_session::models::DriverSession;
use crate::snowflake_session::tests::test_types::{
    FakeLogin, PasswordLoginTestCase, RenewalFake, SessionRenewalTestCase,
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
                .with_mfa_cache_file(file.clone());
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
