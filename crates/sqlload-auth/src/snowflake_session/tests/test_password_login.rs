use std::sync::{Arc, Mutex};

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, header};
use axum::routing::post;
use serde_json::{Value, json};

use crate::auth::models::{AuthConfig, Authenticator, Secret, SnowflakeConfig};
use crate::http::main::http_client::build_http_client;
use crate::http::models::ConnectionCounter;
use crate::snowflake_session::models::DriverSession;
use crate::snowflake_session::tests::test_types::PasswordLoginTestCase;

/// The fake account: whether it needs MFA, and a summary of each login request it saw.
#[derive(Default)]
struct FakeLogin {
    mfa_required: bool,
    logins: Vec<String>,
    sessions: usize,
    /// Whether the login a push is pending for asked for an MFA token: Snowflake keeps it with the in-flight context.
    mfa_asked_in_flight: bool,
}

type Shared = Arc<Mutex<FakeLogin>>;

fn field(data: &Value, name: &str) -> String {
    data[name].as_str().unwrap_or("-").to_owned()
}

/// A login's answer, as Snowflake's login endpoint gives it: password `pw`, Duo passcode `123456`, MFA token `mfa-1`.
async fn login(State(state): State<Shared>, body: String) -> String {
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

fn block_on<T>(body: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
        .block_on(body)
}

#[test]
fn given_a_password_sign_in_when_a_session_logs_in_then_it_answers_duo_mfa_as_the_snowflake_connector_does()
 {
    let test_cases = [
        PasswordLoginTestCase {
            description: "a password alone, on an account without MFA",
            password: "pw",
            passcode: None,
            passcode_in_password: false,
            cache_mfa_token: false,
            mfa_required: false,
            runs: 1,
            expected_error: None,
            expected_logins: &["pw - - - - false"],
        },
        PasswordLoginTestCase {
            description: "a Duo passcode sent with the password",
            password: "pw",
            passcode: Some("123456"),
            passcode_in_password: false,
            cache_mfa_token: false,
            mfa_required: true,
            runs: 1,
            expected_error: None,
            expected_logins: &["pw passcode 123456 - - false"],
        },
        PasswordLoginTestCase {
            description: "a passcode at the end of the password",
            password: "pw123456",
            passcode: None,
            passcode_in_password: true,
            cache_mfa_token: false,
            mfa_required: true,
            runs: 1,
            expected_error: None,
            expected_logins: &["pw123456 passcode - - - false"],
        },
        PasswordLoginTestCase {
            description: "no passcode waits for the push, then logs in with the approval alone",
            password: "pw",
            passcode: None,
            passcode_in_password: false,
            cache_mfa_token: false,
            mfa_required: true,
            runs: 1,
            expected_error: None,
            expected_logins: &[
                "pw - - - - false",
                "pw push - - ctx-push false",
                "- - - - ctx-done false",
            ],
        },
        PasswordLoginTestCase {
            description: "a cached MFA token spares the second run the push",
            password: "pw",
            passcode: None,
            passcode_in_password: false,
            cache_mfa_token: true,
            mfa_required: true,
            runs: 2,
            expected_error: None,
            expected_logins: &[
                "pw - - - - true",
                "pw push - - ctx-push true",
                "- - - - ctx-done false",
                "pw - - mfa-1 - true",
            ],
        },
        PasswordLoginTestCase {
            description: "a wrong password is refused with Snowflake's reason",
            password: "wrong",
            passcode: None,
            passcode_in_password: false,
            cache_mfa_token: false,
            mfa_required: false,
            runs: 1,
            expected_error: Some("login failed: \"390100\" Incorrect username or password"),
            expected_logins: &["wrong - - - - false"],
        },
        PasswordLoginTestCase {
            description: "a password that must change first is refused, naming the user",
            password: "change",
            passcode: None,
            passcode_in_password: false,
            cache_mfa_token: false,
            mfa_required: false,
            runs: 1,
            expected_error: Some("Snowflake wants a new password for user loader"),
            expected_logins: &["change - - - - false"],
        },
    ];
    for test_case in test_cases {
        let folder = tempfile::tempdir().expect("temporary folder");
        let fake: Shared = Arc::new(Mutex::new(FakeLogin {
            mfa_required: test_case.mfa_required,
            ..FakeLogin::default()
        }));
        let outcome = block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("port");
            let base = format!("http://{}", listener.local_addr().expect("address"));
            let router = Router::new()
                .route("/session/v1/login-request", post(login))
                .route("/queries/v1/query-request", post(query))
                .with_state(fake.clone());
            tokio::spawn(async move { axum::serve(listener, router).await });
            let config = SnowflakeConfig {
                account: "acct".to_owned(),
                user: "loader".to_owned(),
                auth: AuthConfig::Password {
                    password: Secret(test_case.password.to_owned()),
                    passcode: test_case.passcode.map(|code| Secret(code.to_owned())),
                    passcode_in_password: test_case.passcode_in_password,
                    cache_mfa_token: test_case.cache_mfa_token,
                },
                role: None,
                warehouse: None,
                database: "RAW".to_owned(),
                schema: "PUBLIC".to_owned(),
                base_url: Some(base),
            };
            let mut outcome = Ok(());
            for _ in 0..test_case.runs {
                let auth = Authenticator::from_config(&config)
                    .expect("authenticator")
                    .with_token_cache_file(folder.path().join("tokens.json"));
                let http = build_http_client(&ConnectionCounter::default()).expect("client");
                let session = DriverSession::new(http, Arc::new(auth), &config);
                outcome = session
                    .run("SELECT 1")
                    .await
                    .map_err(|error| error.to_string());
            }
            outcome
        });
        match (outcome, test_case.expected_error) {
            (Ok(()), None) => {}
            (Err(error), Some(expected)) => {
                assert!(
                    error.contains(expected),
                    "{}: {error}",
                    test_case.description
                );
            }
            (found, _) => panic!("{}: {found:?}", test_case.description),
        }
        let logins = fake.lock().expect("fake").logins.clone();
        assert_eq!(
            logins, test_case.expected_logins,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_password_sign_in_when_a_rest_api_asks_for_a_bearer_token_then_it_is_refused_by_name() {
    let config = SnowflakeConfig {
        account: "acct".to_owned(),
        user: "loader".to_owned(),
        auth: AuthConfig::Password {
            password: Secret("pw".to_owned()),
            passcode: None,
            passcode_in_password: false,
            cache_mfa_token: false,
        },
        role: None,
        warehouse: None,
        database: "RAW".to_owned(),
        schema: "PUBLIC".to_owned(),
        base_url: None,
    };
    let auth = Authenticator::from_config(&config).expect("authenticator");
    let error = block_on(auth.bearer()).err().map(|error| error.to_string());
    assert!(
        error
            .as_deref()
            .is_some_and(|error| error.contains("works only over a driver session")),
        "{error:?}"
    );
    assert!(
        !format!("{auth:?}").contains("pw\""),
        "the password stays out of debug output"
    );
}

#[test]
fn given_a_cached_mfa_token_when_a_login_fails_then_the_token_is_forgotten() {
    let folder = tempfile::tempdir().expect("temporary folder");
    let file = folder.path().join("tokens.json");
    let fake: Shared = Arc::default();
    let cached = block_on(async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("port");
        let base = format!("http://{}", listener.local_addr().expect("address"));
        let router = Router::new()
            .route("/session/v1/login-request", post(login))
            .with_state(fake.clone());
        tokio::spawn(async move { axum::serve(listener, router).await });
        let key = format!("{base} LOADER MFA");
        let stale = crate::auth::models::OauthTokens {
            access_token: Secret("mfa-stale".to_owned()),
            renew_after: u64::MAX,
            refresh_token: None,
            refresh_expires_at: None,
        };
        crate::auth::_helpers::token_cache::write_entry(&file, &key, &stale).expect("cache");
        let config = SnowflakeConfig {
            account: "acct".to_owned(),
            user: "loader".to_owned(),
            auth: AuthConfig::Password {
                password: Secret("wrong".to_owned()),
                passcode: None,
                passcode_in_password: false,
                cache_mfa_token: true,
            },
            role: None,
            warehouse: None,
            database: "RAW".to_owned(),
            schema: "PUBLIC".to_owned(),
            base_url: Some(base),
        };
        let auth = Authenticator::from_config(&config)
            .expect("authenticator")
            .with_token_cache_file(file.clone());
        let http = build_http_client(&ConnectionCounter::default()).expect("client");
        let session = DriverSession::new(http, Arc::new(auth), &config);
        assert!(
            session.run("SELECT 1").await.is_err(),
            "the wrong password fails"
        );
        crate::auth::_helpers::token_cache::read_entry(&file, &key)
    });
    let logins = fake.lock().expect("fake").logins.clone();
    assert_eq!(
        logins,
        ["wrong - - mfa-stale - true"],
        "the cached token was sent"
    );
    assert_eq!(
        cached.map(|tokens| tokens.renew_after),
        Some(0),
        "and is forgotten"
    );
}
