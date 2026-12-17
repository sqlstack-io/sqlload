use crate::auth::main::account_url::account_url;
use crate::auth::main::say::say;
use crate::auth::models::{Authenticator, SnowflakeConfig};
use crate::clock::main::now_ms::now_ms;
use crate::http::errors::ApiError;
use crate::snowflake_session::constants::{
    DML_STATEMENT_TYPES, ID_TOKEN_INVALID, LOGIN_TIMEOUT, MFA_APPROVED, MFA_PUSH_ACTIONS,
    PASSWORD_CHANGE, QUERY_IN_PROGRESS, REQUEST_TIMEOUT, SESSION_EXPIRED, SSE_C_AES,
    SSE_C_ALGORITHM, SSE_C_KEY,
};
use crate::snowflake_session::main::session_parameters::session_parameters;
use serde_json::{Value, json};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, RwLock};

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
    /// Held shared by each statement and exclusively by a script, so a script's statements run with nothing else between them (`LAST_QUERY_ID()` sees its own).
    scripts: RwLock<()>,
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
    pub(crate) fn new(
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
            scripts: RwLock::new(()),
        }
    }

    /// The authenticator this session logs in with.
    pub fn auth(&self) -> Arc<Authenticator> {
        self.auth.clone()
    }

    /// Run `statement` in this session, whose temporary tables later statements see.
    pub async fn run(&self, statement: &str) -> Result<(), ApiError> {
        self.query(statement).await.map(|_| ())
    }

    /// Run `statement` in this session over the driver's query-request endpoint, renewing the session once if it has expired: the response's `data`.
    pub async fn query(&self, statement: &str) -> Result<Value, ApiError> {
        self.query_with(statement, Value::Null).await
    }

    /// Run `statement` as `query` does, with statement `parameters` (an object, or null for none).
    pub async fn query_with(&self, statement: &str, parameters: Value) -> Result<Value, ApiError> {
        let _shared = self.scripts.read().await;
        self.run_statement(statement, &parameters).await
    }

    /// Run `statements` in order, one request each, with no other statement of this session between them: each one's `data`. Stops at the first failure.
    pub async fn query_script(
        &self,
        statements: &[String],
        parameters: Value,
    ) -> Result<Vec<Value>, ApiError> {
        let _exclusive = self.scripts.write().await;
        let mut results = Vec::with_capacity(statements.len());
        for statement in statements {
            results.push(self.run_statement(statement, &parameters).await?);
        }
        Ok(results)
    }

    async fn run_statement(&self, statement: &str, parameters: &Value) -> Result<Value, ApiError> {
        let mut renewed = false;
        loop {
            let mut token = self.session_token().await?;
            let mut body = json!({
                "sqlText": statement,
                "asyncExec": false,
                "sequenceId": self.sequence.next(),
                "querySubmissionTime": now_ms(),
            });
            if parameters.is_object() {
                body["parameters"] = parameters.clone();
            }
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
                if response["code"].as_str() == Some(SESSION_EXPIRED) {
                    self.renew(&token).await?;
                    token = self.session_token().await?;
                    response = self.result_json(&url, &token).await?;
                }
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

    /// Every row of a JSON result's `data`: the rows sent inline, then each remote chunk's, fetched with the headers the result names (`chunkHeaders`, else its `qrmk` as the chunks' encryption key).
    pub async fn result_rows(&self, data: &Value) -> Result<Vec<Value>, ApiError> {
        if let Some(format) = data["queryResultFormat"]
            .as_str()
            .filter(|format| !format.eq_ignore_ascii_case("json"))
        {
            return Err(ApiError::Protocol(format!(
                "the result came back as {format}, not the JSON asked for"
            )));
        }
        let mut rows = data["rowset"].as_array().cloned().unwrap_or_default();
        let chunks = data["chunks"].as_array().cloned().unwrap_or_default();
        let mut headers: Vec<(String, String)> =
            match (data["chunkHeaders"].as_object(), data["qrmk"].as_str()) {
                (Some(named), _) => named
                    .iter()
                    .map(|(name, value)| {
                        (name.clone(), value.as_str().unwrap_or_default().to_owned())
                    })
                    .collect(),
                (None, Some(key)) => vec![
                    (SSE_C_ALGORITHM.to_owned(), SSE_C_AES.to_owned()),
                    (SSE_C_KEY.to_owned(), key.to_owned()),
                ],
                (None, None) => Vec::new(),
            };
        headers.retain(|(name, _)| !name.is_empty());
        for chunk in chunks {
            let url = chunk["url"].as_str().unwrap_or_default();
            let mut request = self.http.get(url).timeout(
                self.destination
                    .session
                    .network_timeout
                    .unwrap_or(REQUEST_TIMEOUT),
            );
            for (name, value) in &headers {
                request = request.header(name, value);
            }
            let text = request.send().await?.error_for_status()?.text().await?;
            let chunk_rows: Vec<Value> =
                serde_json::from_str(&format!("[{text}]")).map_err(|error| {
                    ApiError::Protocol(format!("a result chunk is not JSON rows: {error}"))
                })?;
            rows.extend(chunk_rows);
        }
        let dml = data["statementTypeId"]
            .as_u64()
            .is_some_and(|kind| DML_STATEMENT_TYPES.contains(&kind));
        if let Some(total) = data["total"]
            .as_u64()
            .filter(|total| !dml && *total != rows.len() as u64)
        {
            return Err(ApiError::Protocol(format!(
                "the result has {} rows of the {total} Snowflake reported",
                rows.len()
            )));
        }
        Ok(rows)
    }

    /// The session token: logged in the first time, and renewed with the master token once it is nearly due, logging in again only when that fails (which asks a password sign-in's MFA again).
    async fn session_token(&self) -> Result<String, ApiError> {
        let mut guard = self.tokens.lock().await;
        let due = |tokens: &Tokens| {
            !tokens.validity.is_zero() && tokens.issued.elapsed() >= tokens.validity.mul_f64(0.9)
        };
        if guard.as_ref().is_none_or(due) {
            let renewed = match guard.as_ref() {
                Some(tokens) => self.renewed_tokens(tokens).await?,
                None => None,
            };
            *guard = Some(match renewed {
                Some(tokens) => tokens,
                None => self.login().await?,
            });
        }
        Ok(guard
            .as_ref()
            .map(|tokens| tokens.session.clone())
            .unwrap_or_default())
    }

    /// Log in; once more when Snowflake refused a cached ID token, which the failed attempt forgot, so the second signs in in the browser.
    async fn login(&self) -> Result<Tokens, ApiError> {
        let mut retried = false;
        loop {
            let refused = match self.login_attempt().await? {
                Ok(tokens) => return Ok(tokens),
                Err(refused) => refused,
            };
            let code = match &refused["code"] {
                Value::String(code) => code.clone(),
                code => code.to_string(),
            };
            self.auth.forget_login(&code);
            if code == ID_TOKEN_INVALID && !retried {
                retried = true;
                continue;
            }
            return Err(ApiError::Auth(format!(
                "login failed: {} {}",
                refused["code"],
                refused["message"].as_str().unwrap_or_default()
            )));
        }
    }

    /// One login: its tokens, or the response in which Snowflake refused it.
    async fn login_attempt(&self) -> Result<Result<Tokens, Value>, ApiError> {
        let base = json!({
            "CLIENT_APP_ID": "sqlload",
            "CLIENT_APP_VERSION": env!("CARGO_PKG_VERSION"),
            "ACCOUNT_NAME": self.destination.account,
            "LOGIN_NAME": self.destination.user,
            "CLIENT_ENVIRONMENT": { "APPLICATION": "sqlload", "OS": std::env::consts::OS },
        });
        let base_fields = base.as_object().cloned().unwrap_or_default();
        let mut data = base.clone();
        if let Some(fields) = data.as_object_mut() {
            fields.extend(self.auth.login_fields(&base_fields).await?);
        }
        let own = data["SESSION_PARAMETERS"].take();
        data["SESSION_PARAMETERS"] = session_parameters(&self.destination.session, own);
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
                let mut approved = base;
                approved["SESSION_PARAMETERS"] = body["data"]["SESSION_PARAMETERS"].take();
                response = self
                    .login_request(&json!({ "data": approved, "inFlightCtx": in_flight }))
                    .await?;
            }
        } else if next == PASSWORD_CHANGE {
            return Err(ApiError::Auth(format!(
                "Snowflake wants a new password for user {} before it signs in; change it in Snowsight, then run again",
                self.destination.user
            )));
        }
        if !response["success"].as_bool().unwrap_or(false) {
            return Ok(Err(response));
        }
        let data = &response["data"];
        self.auth.remember_login(data);
        Ok(Ok(Tokens {
            session: data["token"].as_str().unwrap_or_default().to_owned(),
            master: data["masterToken"].as_str().unwrap_or_default().to_owned(),
            validity: Duration::from_secs(data["validityInSeconds"].as_u64().unwrap_or_default()),
            issued: Instant::now(),
        }))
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
            .timeout(
                self.destination
                    .session
                    .login_timeout
                    .unwrap_or(LOGIN_TIMEOUT),
            )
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
        let Some(tokens) = guard.as_ref().filter(|tokens| tokens.session == rejected) else {
            return Ok(());
        };
        let renewed = self.renewed_tokens(tokens).await?;
        *guard = Some(match renewed {
            Some(tokens) => tokens,
            None => self.login().await?,
        });
        Ok(())
    }

    /// `tokens` renewed with their master token, or `None` when Snowflake refuses.
    async fn renewed_tokens(&self, tokens: &Tokens) -> Result<Option<Tokens>, ApiError> {
        let body = json!({ "oldSessionToken": tokens.session, "requestType": "RENEW" });
        let response = self
            .post_json("/session/token-request", &tokens.master, &body)
            .await?;
        if !response["success"].as_bool().unwrap_or(false) {
            return Ok(None);
        }
        let data = &response["data"];
        Ok(Some(Tokens {
            session: data["sessionToken"].as_str().unwrap_or_default().to_owned(),
            master: data["masterToken"]
                .as_str()
                .map_or_else(|| tokens.master.clone(), str::to_owned),
            validity: data["validityInSecondsST"]
                .as_u64()
                .map_or(tokens.validity, Duration::from_secs),
            issued: Instant::now(),
        }))
    }

    async fn post_json(&self, path: &str, token: &str, body: &Value) -> Result<Value, ApiError> {
        Ok(self
            .http
            .post(format!("{}{path}", self.base_url))
            .timeout(
                self.destination
                    .session
                    .network_timeout
                    .unwrap_or(REQUEST_TIMEOUT),
            )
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
            .timeout(
                self.destination
                    .session
                    .network_timeout
                    .unwrap_or(REQUEST_TIMEOUT),
            )
            .header("Accept", "application/json")
            .header("Authorization", format!("Snowflake Token=\"{token}\""))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    }
}
