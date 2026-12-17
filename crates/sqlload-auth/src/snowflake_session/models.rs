use crate::auth::_helpers::sign_in::say;
use crate::auth::main::account_url::account_url;
use crate::auth::models::{Authenticator, SnowflakeConfig};
use crate::clock::main::now_ms::now_ms;
use crate::http::errors::ApiError;
use crate::snowflake_session::constants::{
    MFA_APPROVED, MFA_PUSH_ACTIONS, PASSWORD_CHANGE, QUERY_IN_PROGRESS, SESSION_EXPIRED,
};
use serde_json::{Value, json};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

#[derive(Debug)]
struct Tokens {
    session: String,
    master: String,
    validity: Duration,
    issued: Instant,
}

/// A logged-in driver session, renewed with its master token and re-logged-in when that expires.
#[derive(Debug)]
pub struct DriverSession {
    http: reqwest::Client,
    base_url: String,
    auth: Arc<Authenticator>,
    destination: SnowflakeConfig,
    tokens: Mutex<Option<Tokens>>,
    /// Numbers the session's requests: Snowflake expects each to have its own.
    sequence: SequenceIds,
}

/// Request numbers unique within a session, from 1, however many tasks share it.
#[derive(Debug, Default)]
pub struct SequenceIds(AtomicU64);

impl SequenceIds {
    pub fn next(&self) -> u64 {
        self.0.fetch_add(1, Ordering::Relaxed) + 1
    }
}

impl DriverSession {
    pub fn new(
        http: reqwest::Client,
        auth: Arc<Authenticator>,
        destination: &SnowflakeConfig,
    ) -> Self {
        Self {
            http,
            base_url: account_url(destination),
            auth,
            destination: destination.clone(),
            tokens: Mutex::new(None),
            sequence: SequenceIds::default(),
        }
    }

    /// Run `statement` in this session, whose temporary tables later statements see.
    pub async fn run(&self, statement: &str) -> Result<(), ApiError> {
        self.query(statement).await.map(|_| ())
    }

    /// Run `statement` in this session over the driver's query-request endpoint, renewing the session once if it has expired: the response's `data`.
    pub async fn query(&self, statement: &str) -> Result<Value, ApiError> {
        let mut renewed = false;
        loop {
            let token = self.session_token().await?;
            let body = json!({
                "sqlText": statement,
                "asyncExec": false,
                "sequenceId": self.sequence.next(),
                "querySubmissionTime": now_ms(),
            });
            let mut response = self
                .post_json("/queries/v1/query-request", &token, &body)
                .await?;
            if response["code"].as_str() == Some(SESSION_EXPIRED) && !renewed {
                renewed = true;
                self.renew(&token).await?;
                continue;
            }
            while QUERY_IN_PROGRESS.contains(&response["code"].as_str().unwrap_or_default()) {
                let url = response["data"]["getResultUrl"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned();
                tokio::time::sleep(Duration::from_millis(250)).await;
                response = self.result_json(&url, &token).await?;
            }
            if !response["success"].as_bool().unwrap_or(false) {
                return Err(ApiError::Status {
                    status: 200,
                    code: response["code"].as_str().unwrap_or_default().to_owned(),
                    message: response["message"].as_str().unwrap_or_default().to_owned(),
                });
            }
            return Ok(response["data"].take());
        }
    }

    async fn session_token(&self) -> Result<String, ApiError> {
        let mut guard = self.tokens.lock().await;
        let usable = guard.as_ref().is_some_and(|tokens| {
            tokens.validity.is_zero() || tokens.issued.elapsed() < tokens.validity.mul_f64(0.9)
        });
        if !usable {
            *guard = Some(self.login().await?);
        }
        Ok(guard
            .as_ref()
            .map(|tokens| tokens.session.clone())
            .unwrap_or_default())
    }

    async fn login(&self) -> Result<Tokens, ApiError> {
        let base = json!({
            "CLIENT_APP_ID": "sqlload",
            "CLIENT_APP_VERSION": env!("CARGO_PKG_VERSION"),
            "ACCOUNT_NAME": self.destination.account,
            "LOGIN_NAME": self.destination.user,
            "CLIENT_ENVIRONMENT": { "APPLICATION": "sqlload", "OS": std::env::consts::OS },
        });
        let mut data = base.clone();
        if let Some(fields) = data.as_object_mut() {
            fields.extend(self.auth.login_fields().await?);
        }
        let mut body = json!({ "data": data });
        let mut response = self.login_request(&body).await?;
        let next = response["data"]["nextAction"].as_str().unwrap_or_default();
        if MFA_PUSH_ACTIONS.contains(&next) {
            say(&format!(
                "Approve the Duo push Snowflake sent for user {}.",
                self.destination.user
            ));
            body["inFlightCtx"] = response["data"]["inFlightCtx"].take();
            body["data"]["EXT_AUTHN_DUO_METHOD"] = json!("push");
            response = self.login_request(&body).await?;
            if response["data"]["nextAction"].as_str() == Some(MFA_APPROVED) {
                let in_flight = response["data"]["inFlightCtx"].take();
                response = self
                    .login_request(&json!({ "data": base, "inFlightCtx": in_flight }))
                    .await?;
            }
        } else if next == PASSWORD_CHANGE {
            return Err(ApiError::Auth(format!(
                "Snowflake wants a new password for user {} before it signs in; change it in Snowsight, then run again",
                self.destination.user
            )));
        }
        if !response["success"].as_bool().unwrap_or(false) {
            return Err(ApiError::Auth(format!(
                "login failed: {} {}",
                response["code"],
                response["message"].as_str().unwrap_or_default()
            )));
        }
        let data = &response["data"];
        self.auth.remember_login(data);
        Ok(Tokens {
            session: data["token"].as_str().unwrap_or_default().to_owned(),
            master: data["masterToken"].as_str().unwrap_or_default().to_owned(),
            validity: Duration::from_secs(data["validityInSeconds"].as_u64().unwrap_or_default()),
            issued: Instant::now(),
        })
    }

    /// Send `body` to the login endpoint, in this session's database, schema, warehouse and role.
    async fn login_request(&self, body: &Value) -> Result<Value, ApiError> {
        let mut query = vec![
            ("request_id", uuid::Uuid::new_v4().to_string()),
            ("databaseName", self.destination.database.clone()),
            ("schemaName", self.destination.schema.clone()),
        ];
        query.extend(
            self.destination
                .warehouse
                .clone()
                .map(|warehouse| ("warehouse", warehouse)),
        );
        query.extend(self.destination.role.clone().map(|role| ("roleName", role)));
        Ok(self
            .http
            .post(format!("{}/session/v1/login-request", self.base_url))
            .query(&query)
            .header("Accept", "application/json")
            .json(body)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    }

    async fn renew(&self, rejected: &str) -> Result<(), ApiError> {
        let mut guard = self.tokens.lock().await;
        let Some(tokens) = guard.as_mut().filter(|tokens| tokens.session == rejected) else {
            return Ok(());
        };
        let body = json!({ "oldSessionToken": tokens.session, "requestType": "RENEW" });
        let response = self
            .post_json("/session/token-request", &tokens.master, &body)
            .await?;
        if !response["success"].as_bool().unwrap_or(false) {
            *guard = Some(self.login().await?);
            return Ok(());
        }
        let data = &response["data"];
        tokens.session = data["sessionToken"].as_str().unwrap_or_default().to_owned();
        if let Some(master) = data["masterToken"].as_str() {
            tokens.master = master.to_owned();
        }
        if let Some(seconds) = data["validityInSecondsST"].as_u64() {
            tokens.validity = Duration::from_secs(seconds);
        }
        tokens.issued = Instant::now();
        Ok(())
    }

    async fn post_json(&self, path: &str, token: &str, body: &Value) -> Result<Value, ApiError> {
        Ok(self
            .http
            .post(format!("{}{path}", self.base_url))
            .query(&[("requestId", uuid::Uuid::new_v4().to_string())])
            .header("Accept", "application/json")
            .header("Authorization", format!("Snowflake Token=\"{token}\""))
            .json(body)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    }

    async fn result_json(&self, path: &str, token: &str) -> Result<Value, ApiError> {
        Ok(self
            .http
            .get(format!("{}{path}", self.base_url))
            .header("Accept", "application/json")
            .header("Authorization", format!("Snowflake Token=\"{token}\""))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    }
}
