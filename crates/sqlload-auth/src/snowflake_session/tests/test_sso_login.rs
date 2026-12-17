use std::io::{Read, Write};
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use serde_json::{Value, json};

use crate::auth::_helpers::sign_in::SignInIo;
use crate::auth::_helpers::sso::sso_answer;
use crate::auth::_helpers::token_cache::{read_entry, write_entry};
use crate::auth::models::{AuthConfig, Authenticator, OauthTokens, Secret, SnowflakeConfig};
use crate::http::main::http_client::build_http_client;
use crate::http::models::ConnectionCounter;
use crate::snowflake_session::models::DriverSession;
use crate::snowflake_session::tests::test_types::{SsoAnswerTestCase, SsoLoginTestCase};

/// The fake: what it saw, and which Okta answers point elsewhere.
#[derive(Default)]
struct Fake {
    requests: Vec<String>,
    foreign_okta: bool,
    foreign_post_back: bool,
    refuses_role: bool,
    bad_sso_url: bool,
}

type Shared = Arc<Mutex<Fake>>;

/// Snowflake and its Okta: the browser's SAML token is `saml-1` with proof key `proof-1`, a login that asks to cache gets ID token `id-1`, and Okta takes user `loader` with password `pw`.
async fn fake(
    State(state): State<Shared>,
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
fn sign_in_io(terminal: bool, opens_browser: bool, declines_from: Option<String>) -> SignInIo {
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

#[test]
fn given_single_sign_on_when_a_session_logs_in_then_it_signs_in_as_the_snowflake_connector_does() {
    let browser = |description| SsoLoginTestCase {
        description,
        okta_password: None,
        cache_id_token: true,
        cached_id_token: None,
        terminal: true,
        opens_browser: true,
        foreign_okta: false,
        foreign_post_back: false,
        declines_cache: false,
        refuses_role: false,
        bad_sso_url: false,
        runs: 1,
        expected_error: None,
        expected_requests: &[],
        expected_cached: Some("id-1"),
    };
    let okta = |description| SsoLoginTestCase {
        okta_password: Some("pw"),
        cache_id_token: false,
        expected_cached: None,
        ..browser(description)
    };
    let fresh_browser: &[&str] = &[
        "authenticator-request EXTERNALBROWSER",
        "login EXTERNALBROWSER saml-1 proof-1 -",
        "POST /queries/v1/query-request",
    ];
    let test_cases = [
        SsoLoginTestCase {
            runs: 2,
            expected_requests: &[
                "authenticator-request EXTERNALBROWSER",
                "login EXTERNALBROWSER saml-1 proof-1 -",
                "POST /queries/v1/query-request",
                "login ID_TOKEN id-1 - -",
                "POST /queries/v1/query-request",
            ],
            ..browser("the browser once, then the cached ID token")
        },
        SsoLoginTestCase {
            cached_id_token: Some("id-stale"),
            expected_requests: &[
                "login ID_TOKEN id-stale - -",
                "authenticator-request EXTERNALBROWSER",
                "login EXTERNALBROWSER saml-1 proof-1 -",
                "POST /queries/v1/query-request",
            ],
            ..browser("a refused ID token is forgotten and the browser asked instead")
        },
        SsoLoginTestCase {
            cache_id_token: false,
            runs: 2,
            expected_requests: &[
                "authenticator-request EXTERNALBROWSER",
                "login EXTERNALBROWSER saml-1 proof-1 -",
                "POST /queries/v1/query-request",
                "authenticator-request EXTERNALBROWSER",
                "login EXTERNALBROWSER saml-1 proof-1 -",
                "POST /queries/v1/query-request",
            ],
            expected_cached: None,
            ..browser("without the cache every run uses the browser")
        },
        SsoLoginTestCase {
            declines_cache: true,
            runs: 2,
            expected_requests: &[
                "authenticator-request EXTERNALBROWSER",
                "login EXTERNALBROWSER saml-1 proof-1 -",
                "POST /queries/v1/query-request",
                "authenticator-request EXTERNALBROWSER",
                "login EXTERNALBROWSER saml-1 proof-1 -",
                "POST /queries/v1/query-request",
            ],
            expected_cached: None,
            ..browser("declining in the browser to keep the ID token caches nothing")
        },
        SsoLoginTestCase {
            cached_id_token: Some("id-1"),
            refuses_role: true,
            expected_error: Some("login failed: \"390189\""),
            expected_requests: &["login ID_TOKEN id-1 - -"],
            ..browser("a login refused for another reason keeps the good ID token")
        },
        SsoLoginTestCase {
            bad_sso_url: true,
            expected_error: Some("which is not a web address"),
            expected_requests: &["authenticator-request EXTERNALBROWSER"],
            expected_cached: None,
            ..browser("a sign-in address that isn't a web address is never opened")
        },
        SsoLoginTestCase {
            opens_browser: false,
            expected_requests: fresh_browser,
            ..browser("no browser: the person pastes the address it ended on")
        },
        SsoLoginTestCase {
            terminal: false,
            expected_error: Some("signing in in the browser needs a terminal"),
            expected_cached: None,
            ..browser("no terminal and nothing cached fails before asking Snowflake")
        },
        SsoLoginTestCase {
            expected_requests: &[
                "authenticator-request okta",
                "POST /okta/token",
                "GET /okta/sso",
                "login - - - saml",
                "POST /queries/v1/query-request",
            ],
            ..okta("Okta's SAML response for the password")
        },
        SsoLoginTestCase {
            okta_password: Some("wrong"),
            expected_error: Some("refused user loader's password"),
            expected_requests: &["authenticator-request okta", "POST /okta/token"],
            ..okta("a wrong Okta password")
        },
        SsoLoginTestCase {
            foreign_okta: true,
            expected_error: Some("which are not on the authenticator"),
            expected_requests: &["authenticator-request okta"],
            ..okta("the password never goes to a host other than the authenticator's")
        },
        SsoLoginTestCase {
            foreign_post_back: true,
            expected_error: Some("not this Snowflake account"),
            expected_requests: &[
                "authenticator-request okta",
                "POST /okta/token",
                "GET /okta/sso",
            ],
            ..okta("a SAML response addressed to another site is refused")
        },
    ];
    for test_case in test_cases {
        let folder = tempfile::tempdir().expect("temporary folder");
        let file = folder.path().join("tokens.json");
        let fake_state: Shared = Arc::new(Mutex::new(Fake {
            foreign_okta: test_case.foreign_okta,
            foreign_post_back: test_case.foreign_post_back,
            refuses_role: test_case.refuses_role,
            bad_sso_url: test_case.bad_sso_url,
            ..Fake::default()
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
                let router = Router::new().fallback(fake).with_state(fake_state.clone());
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
                };
                let mut outcome = Ok(());
                for _ in 0..test_case.runs {
                    let auth = Authenticator::from_config(&config)
                        .expect("authenticator")
                        .with_token_cache_file(file.clone())
                        .with_sign_in_io(sign_in_io(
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
        let requests = fake_state.lock().expect("fake").requests.clone();
        assert_eq!(
            requests, test_case.expected_requests,
            "{}",
            test_case.description
        );
        let cached = read_entry(&file, &cache_key)
            .filter(|cached| cached.renew_after > 0)
            .map(|cached| cached.access_token.expose().to_owned());
        assert_eq!(
            cached.as_deref(),
            test_case.expected_cached,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_request_to_the_sign_in_listener_when_answering_then_only_the_accounts_token_is_taken() {
    const ACCOUNT: &str = "https://acct.snowflakecomputing.com";
    let test_cases = [
        SsoAnswerTestCase {
            description: "the browser's redirect, which has no origin",
            request: "GET /?token=t1 HTTP/1.1\r\nHost: localhost\r\n\r\n",
            expected_token: Some(("t1", true)),
            expected_status: "HTTP/1.1 200",
            expected_text: "Signed in to Snowflake",
        },
        SsoAnswerTestCase {
            description: "a page on another site can't hand over a token",
            request: "GET /?token=t1 HTTP/1.1\r\nOrigin: https://elsewhere.example.com\r\n\r\n",
            expected_token: None,
            expected_status: "HTTP/1.1 400",
            expected_text: "",
        },
        SsoAnswerTestCase {
            description: "the account's preflight before it posts the token",
            request: "OPTIONS / HTTP/1.1\r\nOrigin: https://acct.snowflakecomputing.com\r\nAccess-Control-Request-Method: POST\r\nAccess-Control-Request-Headers: content-type\r\n\r\n",
            expected_token: None,
            expected_status: "HTTP/1.1 200",
            expected_text: "Access-Control-Allow-Origin: https://acct.snowflakecomputing.com",
        },
        SsoAnswerTestCase {
            description: "the account's page posting the token",
            request: "POST / HTTP/1.1\r\nOrigin: https://acct.snowflakecomputing.com\r\nContent-Type: application/json\r\nContent-Length: 30\r\n\r\n{\"token\":\"t2\",\"consent\":true}",
            expected_token: Some(("t2", true)),
            expected_status: "HTTP/1.1 200",
            expected_text: "{\"consent\":true}",
        },
        SsoAnswerTestCase {
            description: "the account's page posting the token with the person declining to keep it",
            request: "POST / HTTP/1.1\r\nOrigin: https://acct.snowflakecomputing.com\r\nContent-Type: application/json\r\nContent-Length: 31\r\n\r\n{\"token\":\"t3\",\"consent\":false}",
            expected_token: Some(("t3", false)),
            expected_status: "HTTP/1.1 200",
            expected_text: "{\"consent\":false}",
        },
        SsoAnswerTestCase {
            description: "another site posting a token",
            request: "POST / HTTP/1.1\r\nOrigin: https://elsewhere.example.com\r\n\r\n{\"token\":\"t2\"}",
            expected_token: None,
            expected_status: "HTTP/1.1 400",
            expected_text: "",
        },
        SsoAnswerTestCase {
            description: "a request with no token, such as the favicon",
            request: "GET /favicon.ico HTTP/1.1\r\n\r\n",
            expected_token: None,
            expected_status: "HTTP/1.1 400",
            expected_text: "",
        },
    ];
    for test_case in test_cases {
        let (response, token) = sso_answer(test_case.request, ACCOUNT);
        assert_eq!(
            token
                .as_ref()
                .map(|(token, consent)| (token.as_str(), *consent)),
            test_case.expected_token,
            "{}",
            test_case.description
        );
        assert!(
            response.starts_with(test_case.expected_status)
                && response.contains(test_case.expected_text),
            "{}: {response}",
            test_case.description
        );
    }
}
