//! Snowflake single sign-on over the driver login, as the Snowflake connector runs it: SAML in the browser (`externalbrowser`), or a password sent to the Okta the account trusts (native Okta).

use std::sync::atomic::Ordering;
use std::time::Duration;

use serde_json::{Map, Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

use crate::auth::_helpers::oauth::now_secs;
use crate::auth::_helpers::token_cache::read_entry;
use crate::auth::constants::{
    BROWSER_CHECK_MILLIS, CONTENT_LENGTH_HEADER, EXTERNAL_BROWSER, HTML_REFERENCE_MAX_CHARS,
    ID_TOKEN, LOOPBACK_HOST, NOT_THIS_SIGN_IN_PAGE, OKTA_RELAY_STATE, OPAQUE_ORIGIN, ORIGIN_HEADER,
    PROVIDER_PLACEHOLDER, REDIRECT_READ_TIMEOUT_SECS, REDIRECT_REQUEST_LIMIT, SIGN_IN_TIMEOUT_SECS,
    SIGNED_IN_PAGE, SNOWFLAKE_PROVIDER, TOKEN_PARAMETER, TOKEN_URL_BASE,
};
use crate::auth::main::say::say;
use crate::auth::models::{Secret, SsoKind, SsoLogin};
use crate::http::errors::ApiError;

/// The sign-in fields of a driver login for `login`, after `base` (the login's other fields): a cached ID token while one is fresh, else a new browser sign-in's token and proof key, or Okta's SAML response.
pub(crate) async fn sso_fields(
    login: &SsoLogin,
    base: &Map<String, Value>,
) -> Result<Map<String, Value>, ApiError> {
    let field = |name: &str, value: Value| (name.to_owned(), value);
    match &login.kind {
        SsoKind::Okta { url, password } => Ok(Map::from_iter([field(
            "RAW_SAML_RESPONSE",
            json!(okta_saml(login, url, password, base).await?),
        )])),
        SsoKind::Browser => {
            login.cache_declined.store(false, Ordering::Relaxed);
            let mut fields = Map::new();
            if let Some((file, key)) = &login.id_token_cache {
                fields.extend([field(
                    "SESSION_PARAMETERS",
                    json!({ "CLIENT_STORE_TEMPORARY_CREDENTIAL": true }),
                )]);
                if let Some(cached) =
                    read_entry(file, key).filter(|cached| cached.renew_after > now_secs())
                {
                    fields.extend([
                        field("AUTHENTICATOR", json!(ID_TOKEN)),
                        field("TOKEN", json!(cached.access_token.expose())),
                    ]);
                    return Ok(fields);
                }
            }
            let (token, proof_key, consent) = browser_token(login, base).await?;
            login.cache_declined.store(!consent, Ordering::Relaxed);
            fields.extend([
                field("AUTHENTICATOR", json!(EXTERNAL_BROWSER)),
                field("TOKEN", json!(token)),
                field("PROOF_KEY", json!(proof_key)),
            ]);
            Ok(fields)
        }
    }
}

/// Have the person sign in in the browser at the address Snowflake names for a loopback port, and return the SAML token the browser hands back there (or that the person pastes), Snowflake's proof key, and whether the person agreed in the browser to keep the ID token.
async fn browser_token(
    login: &SsoLogin,
    base: &Map<String, Value>,
) -> Result<(String, String, bool), ApiError> {
    if !(login.io.terminal)() {
        return Err(ApiError::Auth(format!(
            "no usable Snowflake single sign-on is cached for {}, and signing in in the browser needs a terminal; sign in once from a terminal, or sign in with a key pair or a programmatic access token for unattended runs",
            login.user
        )));
    }
    let listener = TcpListener::bind((LOOPBACK_HOST, 0))
        .await
        .map_err(|error| {
            ApiError::Auth(format!(
                "cannot listen on {LOOPBACK_HOST} for the sign-in: {error}"
            ))
        })?;
    let port = listener
        .local_addr()
        .map_err(|error| ApiError::Auth(error.to_string()))?
        .port();
    let mut data = base.clone();
    data.insert("AUTHENTICATOR".to_owned(), json!(EXTERNAL_BROWSER));
    data.insert(
        "BROWSER_MODE_REDIRECT_PORT".to_owned(),
        json!(port.to_string()),
    );
    let answer = authenticator_request(login, data).await?;
    let sso_url = answer["ssoUrl"].as_str().unwrap_or_default().to_owned();
    let proof_key = answer["proofKey"].as_str().unwrap_or_default().to_owned();
    if !browser_address(&sso_url) {
        return Err(ApiError::Auth(format!(
            "Snowflake named {sso_url:?} to sign in at, which is not a web address; SQLLoad opens only http and https addresses"
        )));
    }
    say(&format!(
        "Sign in to Snowflake as {} in your browser:\n  {sso_url}",
        login.user
    ));
    let (token, consent) = match (login.io.open_browser)(&sso_url) {
        true => {
            say("Waiting for the browser to finish signing in...");
            tokio::time::timeout(
                Duration::from_secs(SIGN_IN_TIMEOUT_SECS),
                receive_token(&listener, &login.account_url),
            )
            .await
            .map_err(|_| {
                ApiError::Auth(format!(
                    "the browser sign-in did not finish within {SIGN_IN_TIMEOUT_SECS} seconds"
                ))
            })??
        }
        false => {
            drop(listener);
            say(
                "Open that address in a browser and sign in. The browser then fails to load a page on localhost; paste that page's whole address here:",
            );
            let pasted = (login.io.read_line)().map_err(|error| {
                ApiError::Auth(format!("cannot read the pasted address: {error}"))
            })?;
            let token = url_token(&pasted).ok_or_else(|| {
                ApiError::Auth("the pasted address carries no sign-in token".to_owned())
            })?;
            (token, true)
        }
    };
    say(&format!("Signed in to Snowflake as {}.", login.user));
    Ok((token, proof_key, consent))
}

/// Whether `address` is an http or https address with a host and no spaces or control characters, as the connector checks before opening it.
fn browser_address(address: &str) -> bool {
    !address.chars().any(|character| character <= ' ')
        && reqwest::Url::parse(address)
            .is_ok_and(|url| matches!(url.scheme(), "http" | "https") && url.host_str().is_some())
}

/// Native Okta: the SAML response Okta gives for the user's password, which goes only to the Okta at `url`, and only for a response addressed to this Snowflake account.
async fn okta_saml(
    login: &SsoLogin,
    url: &str,
    password: &Secret,
    base: &Map<String, Value>,
) -> Result<String, ApiError> {
    let mut data = base.clone();
    data.insert("AUTHENTICATOR".to_owned(), json!(url));
    let answer = authenticator_request(login, data).await?;
    let token_url = answer["tokenUrl"].as_str().unwrap_or_default();
    let sso_url = answer["ssoUrl"].as_str().unwrap_or_default();
    if !same_origin(url, token_url) || !same_origin(url, sso_url) {
        return Err(ApiError::Auth(format!(
            "Snowflake named Okta addresses {token_url} and {sso_url}, which are not on the authenticator {url}; SQLLoad sends the password only to the authenticator's own host"
        )));
    }
    let response = login
        .http
        .post(token_url)
        .header("Accept", "application/json")
        .json(&json!({ "username": login.user, "password": password.expose() }))
        .send()
        .await?;
    if matches!(response.status().as_u16(), 401 | 403) {
        return Err(ApiError::Auth(format!(
            "Okta at {url} refused user {}'s password",
            login.user
        )));
    }
    let body: Value = response.error_for_status()?.json().await?;
    let one_time = body["sessionToken"]
        .as_str()
        .or(body["cookieToken"].as_str())
        .ok_or_else(|| {
            ApiError::Auth(format!(
                "Okta at {url} signed user {} in but sent no session token",
                login.user
            ))
        })?;
    let html = login
        .http
        .get(sso_url)
        .query(&[("RelayState", OKTA_RELAY_STATE), ("onetimetoken", one_time)])
        .header("Accept", "*/*")
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?;
    let post_back = form_action(&html).unwrap_or_default();
    if !same_origin(&post_back, &login.account_url) {
        return Err(ApiError::Auth(format!(
            "the SAML response Okta returned is for {post_back:?}, not this Snowflake account {}",
            login.account_url
        )));
    }
    Ok(html)
}

/// Snowflake's answer to starting single sign-on with `data`: where to sign in.
async fn authenticator_request(
    login: &SsoLogin,
    data: Map<String, Value>,
) -> Result<Value, ApiError> {
    let mut response: Value = login
        .http
        .post(format!(
            "{}/session/authenticator-request",
            login.account_url
        ))
        .query(&[("request_id", uuid::Uuid::new_v4().to_string())])
        .header("Accept", "application/json")
        .json(&json!({ "data": data }))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    if !response["success"].as_bool().unwrap_or(false) {
        return Err(ApiError::Auth(format!(
            "Snowflake refused to start single sign-on for {}: {} {}",
            login.user,
            response["code"],
            response["message"].as_str().unwrap_or_default()
        )));
    }
    Ok(response["data"].take())
}

/// The first token a request to `listener` carries for the account at `account_url`, and whether the person agreed to keep the ID token. Each connection is read on its own task with a time limit; one with no token, or from another site, gets a 400.
async fn receive_token(
    listener: &TcpListener,
    account_url: &str,
) -> Result<(String, bool), ApiError> {
    let (found, mut received) = mpsc::channel::<(String, bool)>(1);
    loop {
        tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => {
                    tokio::spawn(answer(stream, account_url.to_owned(), found.clone()));
                }
                Err(error) => {
                    tracing::debug!(%error, "a connection to the sign-in listener failed");
                    tokio::time::sleep(Duration::from_millis(BROWSER_CHECK_MILLIS)).await;
                }
            },
            Some(token) = received.recv() => return Ok(token),
        }
    }
}

async fn answer(mut stream: TcpStream, account_url: String, found: mpsc::Sender<(String, bool)>) {
    let read = tokio::time::timeout(
        Duration::from_secs(REDIRECT_READ_TIMEOUT_SECS),
        read_request(&mut stream),
    )
    .await;
    let Ok(Ok(request)) = read else {
        return;
    };
    let (response, token) = sso_answer(&request, &account_url);
    let _ = stream.write_all(response.as_bytes()).await;
    let _ = stream.shutdown().await;
    if let Some(token) = token {
        let _ = found.send(token).await;
    }
}

/// One HTTP request on `stream`: its head and as much body as `Content-Length` names, up to `REDIRECT_REQUEST_LIMIT` bytes.
async fn read_request(stream: &mut TcpStream) -> std::io::Result<String> {
    let mut request: Vec<u8> = Vec::new();
    let mut buffer = [0_u8; 2048];
    while request.len() < REDIRECT_REQUEST_LIMIT {
        if let Some(end) = request.windows(4).position(|window| window == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&request[..end]);
            let length = match head
                .lines()
                .find_map(|line| header_value(line, CONTENT_LENGTH_HEADER))
            {
                Some(value) => value.parse::<usize>().map_err(|error| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("Content-Length {value:?}: {error}"),
                    )
                })?,
                None => 0,
            };
            if request.len() >= end + 4 + length {
                break;
            }
        }
        let read = stream.read(&mut buffer).await?;
        if read == 0 {
            break;
        }
        request.extend_from_slice(&buffer[..read]);
    }
    Ok(String::from_utf8_lossy(&request).into_owned())
}

/// The value of the header `name` in a request's `head`, after its request line.
fn request_header<'a>(head: &'a str, name: &str) -> Option<&'a str> {
    head.lines()
        .skip(1)
        .find_map(|line| header_value(line, name))
}

/// The trimmed value of the header `line` when its name is `name`, compared without case.
fn header_value<'a>(line: &'a str, name: &str) -> Option<&'a str> {
    let (found, value) = line.split_once(':')?;
    found
        .trim()
        .eq_ignore_ascii_case(name)
        .then(|| value.trim())
}

/// The response to one request to the sign-in listener, and the token it carries with whether the person agreed to keep the ID token, as the connector answers: a `GET` with `?token=` from no site or the account's, a CORS preflight from the account's site, or a `POST` of the token, and the person's `consent`, from it.
pub(crate) fn sso_answer(request: &str, account_url: &str) -> (String, Option<(String, bool)>) {
    let (head, body) = request.split_once("\r\n\r\n").unwrap_or((request, ""));
    let mut first = head.lines().next().unwrap_or_default().split_whitespace();
    let method = first.next().unwrap_or_default().to_ascii_uppercase();
    let target = first.next().unwrap_or_default();
    let origin = request_header(head, ORIGIN_HEADER).map(str::to_owned);
    let from_account = origin
        .as_deref()
        .is_some_and(|origin| same_origin(origin, account_url));
    let page = |page: &str| page.replace(PROVIDER_PLACEHOLDER, SNOWFLAKE_PROVIDER);
    let ignored = (
        respond(
            "400 Bad Request",
            &[],
            "text/html; charset=utf-8",
            &page(NOT_THIS_SIGN_IN_PAGE),
        ),
        None,
    );
    let cors = |origin: &str| {
        vec![
            format!("Access-Control-Allow-Origin: {origin}"),
            "Vary: Accept-Encoding, Origin".to_owned(),
        ]
    };
    match method.as_str() {
        "OPTIONS"
            if from_account
                && request_header(head, "access-control-request-method")
                    .is_some_and(|method| method.eq_ignore_ascii_case("POST"))
                && request_header(head, "access-control-request-headers").is_none_or(
                    |headers| {
                        headers.split(',').all(|name| {
                            name.trim().is_empty()
                                || name.trim().eq_ignore_ascii_case("content-type")
                        })
                    },
                ) =>
        {
            let mut headers = cors(origin.as_deref().unwrap_or_default());
            headers.extend([
                "Access-Control-Allow-Methods: POST".to_owned(),
                "Access-Control-Allow-Headers: Content-Type".to_owned(),
                "Access-Control-Max-Age: 86400".to_owned(),
            ]);
            (respond("200 OK", &headers, "text/plain", ""), None)
        }
        "GET"
            if origin
                .as_deref()
                .is_none_or(|origin| origin == OPAQUE_ORIGIN)
                || from_account =>
        {
            match url_token(target) {
                Some(token) => (
                    respond(
                        "200 OK",
                        &[],
                        "text/html; charset=utf-8",
                        &page(SIGNED_IN_PAGE),
                    ),
                    Some((token, true)),
                ),
                None => ignored,
            }
        }
        "POST" if from_account => {
            let (consent, token) = posted_token(body);
            match token {
                Some(token) => (
                    respond(
                        "200 OK",
                        &cors(origin.as_deref().unwrap_or_default()),
                        "application/json",
                        &json!({ "consent": consent }).to_string(),
                    ),
                    Some((token, consent)),
                ),
                None => ignored,
            }
        }
        _ => ignored,
    }
}

/// Whether the person agreed to keep the ID token, and the token, from a `POST` body: JSON with `consent` and `token`, else a form with `token`.
fn posted_token(body: &str) -> (bool, Option<String>) {
    let (consent, token) = match serde_json::from_str::<Value>(body) {
        Ok(json) => (
            json["consent"].as_bool().unwrap_or(true),
            json[TOKEN_PARAMETER].as_str().map(str::to_owned),
        ),
        Err(_) => (true, None),
    };
    let token = token
        .or_else(|| url_token(&format!("/?{body}")))
        .filter(|token| !token.is_empty());
    (consent, token)
}

fn respond(status: &str, headers: &[String], content_type: &str, body: &str) -> String {
    let mut response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    for header in headers {
        response.push_str(header);
        response.push_str("\r\n");
    }
    response.push_str("\r\n");
    response.push_str(body);
    response
}

/// The `token` query parameter of `address`, a request target or a whole address.
pub(crate) fn url_token(address: &str) -> Option<String> {
    let url = match reqwest::Url::parse(TOKEN_URL_BASE).and_then(|base| base.join(address.trim())) {
        Ok(url) => url,
        Err(error) => {
            tracing::debug!(%error, "{address:?} is not an address to read a sign-in token from");
            return None;
        }
    };
    url.query_pairs()
        .find(|(name, _)| name == TOKEN_PARAMETER)
        .map(|(_, value)| value.into_owned())
        .filter(|token| !token.is_empty())
}

/// Whether `left` and `right` are on the same scheme, host and port, as the connector compares an identity provider's addresses.
fn same_origin(left: &str, right: &str) -> bool {
    match (reqwest::Url::parse(left), reqwest::Url::parse(right)) {
        (Ok(left), Ok(right)) => {
            left.scheme() == right.scheme()
                && left.host_str().map(str::to_ascii_lowercase)
                    == right.host_str().map(str::to_ascii_lowercase)
                && left.port_or_known_default() == right.port_or_known_default()
        }
        _ => false,
    }
}

/// The `action` of the first form in `html`, where a SAML response is posted back.
fn form_action(html: &str) -> Option<String> {
    let form = html.find("<form")?;
    let marker = "action=\"";
    let start = form + html[form..].find(marker)? + marker.len();
    let end = start + html[start..].find('"')?;
    Some(unescape_html(&html[start..end]))
}

/// `text` with HTML's named and numeric character references decoded.
fn unescape_html(text: &str) -> String {
    let mut decoded = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find('&') {
        decoded.push_str(&rest[..start]);
        rest = &rest[start..];
        let character = rest
            .find(';')
            .filter(|end| *end <= HTML_REFERENCE_MAX_CHARS)
            .and_then(|end| {
                let entity = &rest[1..end];
                let character = match entity {
                    "amp" => Some('&'),
                    "lt" => Some('<'),
                    "gt" => Some('>'),
                    "quot" => Some('"'),
                    "apos" => Some('\''),
                    _ => entity
                        .strip_prefix("#x")
                        .or_else(|| entity.strip_prefix("#X"))
                        .map(|hex| u32::from_str_radix(hex, 16))
                        .or_else(|| entity.strip_prefix('#').map(str::parse::<u32>))
                        .and_then(Result::ok)
                        .and_then(char::from_u32),
                };
                character.map(|character| (character, end))
            });
        match character {
            Some((character, end)) => {
                decoded.push(character);
                rest = &rest[end + 1..];
            }
            None => {
                decoded.push('&');
                rest = &rest[1..];
            }
        }
    }
    decoded.push_str(rest);
    decoded
}
