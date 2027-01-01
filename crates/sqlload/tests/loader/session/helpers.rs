use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::RecordBatch;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use sqlload::adapters::contract::models::TableName;
use sqlload::adapters::session::errors::SessionError;
use sqlload::adapters::session::models::{Primitive, SessionConnection};
use sqlload::adapters::session::types::{CallerConnection, CallerSession};
use sqlload::bigquery_api::main::catalog::table_metadata::table_metadata;
use sqlload::bigquery_api::main::catalog::table_path::table_path;
use sqlload::bigquery_api::main::jobs::load_job::load_job;
use sqlload::bigquery_api::main::jobs::run_query::run_query;
use sqlload::bigquery_api::main::write_streams::append_rows::append_rows;
use sqlload::bigquery_api::main::write_streams::arrow_request::arrow_request;
use sqlload::bigquery_api::main::write_streams::batch_commit_write_streams::batch_commit_write_streams;
use sqlload::bigquery_api::main::write_streams::create_write_stream::create_write_stream;
use sqlload::bigquery_api::main::write_streams::finalize_write_stream::finalize_write_stream;
use sqlload::bigquery_api::models::{AppendStream, BigQueryClient};
use sqlload::column_types::models::Warehouse;
use sqlload::file_store::main::open_folder::open_folder;
use sqlload::file_store::main::write_file::write_file;
use sqlload::loader::main::apply_project::apply_project;
use sqlload::loader::main::connect_targets::connect_targets;
use sqlload::loader::main::load_tables::load_tables;
use sqlload::loader::main::plan_project::plan_project;
use sqlload::loader::models::{LoadRun, PlanOptions};
use sqlload::project::main::parse_python_project::parse_python_project;
use sqlload::project::models::ProjectConfig;
use sqlload::sql_api::models::SqlRows;
use sqlload::store_paths::models::{Location, StoreKind};
use sqlload_auth::auth::models::Secret;
use sqlload_auth::google_identity::main::google_credentials::google_credentials;
use sqlload_auth::http::errors::ApiError;
use sqlload_auth::http::main::install_tls_provider::install_tls_provider;
use sqlload_testkit::clickhouse::constants::{
    PASSWORD as CLICKHOUSE_PASSWORD, USER as CLICKHOUSE_USER,
};
use sqlload_testkit::fake_bigquery::models::FakeBigQuery;
use sqlload_testkit::fake_snowflake::models::FakeSnowflake;
use sqlload_testkit::postgres::constants::{DATABASE, PASSWORD, USER};

use crate::clickhouse_helpers::clickhouse_files_project;
use crate::helpers::{described, two_days};
use crate::test_types::{
    BigQueryCaller, BigQueryCallerSession, ClickHouseCaller, ClickHouseCallerSession,
    PostgresCaller, PostgresCallerSession, SnowflakeCaller, SnowflakeCallerSession,
};

impl CallerConnection for PostgresCaller {
    fn open(&self) -> Result<Arc<dyn CallerSession>, SessionError> {
        let port = self.port;
        on_own_thread(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|error| SessionError::new(error.to_string()))?;
            let address = format!(
                "host=127.0.0.1 port={port} user={USER} password={PASSWORD} dbname={DATABASE}"
            );
            let (client, connection) = runtime
                .block_on(tokio_postgres::connect(&address, tokio_postgres::NoTls))
                .map_err(|error| SessionError::new(message(&error)))?;
            runtime.spawn(connection);
            Ok(Arc::new(PostgresCallerSession {
                runtime: Some(runtime),
                client,
            }) as Arc<dyn CallerSession>)
        })
    }

    fn describe(&self) -> String {
        format!("{USER} on a test server")
    }

    fn supports(&self, primitive: Primitive) -> bool {
        primitive == Primitive::CopyIn
    }
}

impl Drop for PostgresCallerSession {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

impl PostgresCallerSession {
    /// `work` run to its end on the session's runtime.
    fn block_on<T>(&self, work: impl std::future::Future<Output = T>) -> Result<T, SessionError> {
        self.runtime
            .as_ref()
            .map(|runtime| runtime.block_on(work))
            .ok_or_else(|| SessionError::new("the session is closed"))
    }
}

impl CallerSession for PostgresCallerSession {
    fn execute(&self, statement: &str) -> Result<(), SessionError> {
        on_own_thread(|| {
            self.block_on(self.client.batch_execute(statement))?
                .map_err(|error| SessionError::new(message(&error)))
        })
    }

    fn query_text(&self, query: &str) -> Result<Vec<Vec<Option<String>>>, SessionError> {
        on_own_thread(|| {
            let messages = self
                .block_on(self.client.simple_query(query))?
                .map_err(|error| SessionError::new(message(&error)))?;
            Ok(messages
                .iter()
                .filter_map(|message| match message {
                    tokio_postgres::SimpleQueryMessage::Row(row) => Some(
                        (0..row.len())
                            .map(|index| row.get(index).map(str::to_owned))
                            .collect(),
                    ),
                    _ => None,
                })
                .collect())
        })
    }

    fn copy_in(&self, statement: &str, data: &[u8]) -> Result<(), SessionError> {
        use futures_util::SinkExt;
        on_own_thread(|| {
            self.block_on(async {
                let failed = |error: tokio_postgres::Error| SessionError::new(message(&error));
                let sink = self.client.copy_in(statement).await.map_err(failed)?;
                futures_util::pin_mut!(sink);
                sink.send(bytes::Bytes::copy_from_slice(data))
                    .await
                    .map_err(failed)?;
                sink.as_mut().finish().await.map(|_| ()).map_err(failed)
            })?
        })
    }

    fn load_parquet(
        &self,
        _table: &TableName,
        _file: &std::path::Path,
    ) -> Result<(), SessionError> {
        Err(SessionError::new("Postgres copies rows in"))
    }
}

/// What the server said, where it said anything: `tokio_postgres` shows only "db error".
pub(crate) fn message(error: &tokio_postgres::Error) -> String {
    error
        .as_db_error()
        .map_or_else(|| error.to_string(), |db| db.message().to_owned())
}

/// `body` run on a thread of its own, outside any async runtime, as a caller's blocking driver runs.
fn on_own_thread<T: Send>(
    body: impl FnOnce() -> Result<T, SessionError> + Send,
) -> Result<T, SessionError> {
    std::thread::scope(|scope| {
        scope
            .spawn(body)
            .join()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
    })
}

/// The project loading `public.accounts` from the server on `port` into its schema `raw` through a caller's session, with `settings`.
pub(crate) fn session_project(port: u16, settings: &str) -> Result<ProjectConfig, String> {
    let text = format!(
        r#"default_target = "raw"

[connections.app_pg]
kind = "postgres"
host = "127.0.0.1"
port = {port}
user = "{USER}"
password = "{PASSWORD}"
dbname = "{DATABASE}"

[targets.raw]
connection = "caller"
loader_schema = "raw"

[sources.app]
kind = "postgres"
connection = "app_pg"
include = ["public.accounts"]
table_name = "{{table}}"

[sources.app.tables."public.accounts"]
description = "Test accounts."
{settings}
"#
    );
    let sessions = BTreeMap::from([(
        "caller".to_owned(),
        SessionConnection {
            options: serde_json::Map::new(),
            warehouse: Warehouse::Postgres,
            motherduck: false,
            database: None,
            caller: Arc::new(PostgresCaller { port }),
        },
    )]);
    parse_python_project(&text, &|_| None, (&[], sessions)).map_err(|error| error.to_string())
}

/// Plan, apply and load `project`: `ok` or the table's error, or what blocks the plan as the error.
pub(crate) async fn load(project: &ProjectConfig) -> Result<String, String> {
    let destinations = connect_targets(project)
        .await
        .map_err(|error| error.to_string())?;
    let options = PlanOptions::default();
    let plan = plan_project(project, &destinations, &options)
        .await
        .map_err(|error| error.to_string())?;
    let blocked: Vec<String> = plan
        .tables
        .iter()
        .filter_map(|table| {
            table
                .schema
                .blocked
                .as_ref()
                .map(|blocked| blocked.reasons.join("; "))
        })
        .chain(plan.problems.iter().cloned())
        .collect();
    blocked
        .is_empty()
        .then_some(())
        .ok_or_else(|| blocked.join("\n"))?;
    apply_project(&plan, &destinations)
        .await
        .map_err(|error| error.to_string())?;
    let run = LoadRun {
        project,
        destinations: &destinations,
        host: None,
        options: &options,
    };
    let outcomes = load_tables(&run, &plan, None, (None, None)).await;
    Ok(outcomes
        .into_iter()
        .map(|outcome| {
            outcome
                .loaded
                .map(|_| "ok".to_owned())
                .unwrap_or_else(|error| error)
        })
        .collect::<Vec<String>>()
        .join("\n"))
}

impl CallerConnection for ClickHouseCaller {
    fn open(&self) -> Result<Arc<dyn CallerSession>, SessionError> {
        install_tls_provider();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| SessionError::new(error.to_string()))?;
        Ok(Arc::new(ClickHouseCallerSession {
            runtime: Some(runtime),
            http: reqwest::Client::new(),
            port: self.port,
        }))
    }

    fn describe(&self) -> String {
        format!("{CLICKHOUSE_USER} on a test server")
    }

    fn supports(&self, primitive: Primitive) -> bool {
        matches!(primitive, Primitive::CopyIn | Primitive::WriteRows)
    }
}

impl Drop for ClickHouseCallerSession {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

impl ClickHouseCallerSession {
    /// Run `statement` with its query `parameters` as URL parameters, and the rows it wrote, from the summary header ClickHouse sends once the query has finished.
    fn written(
        &self,
        statement: &str,
        parameters: &[(String, String)],
    ) -> Result<u64, SessionError> {
        on_own_thread(|| {
            let runtime = self
                .runtime
                .as_ref()
                .ok_or_else(|| SessionError::new("the session is closed"))?;
            runtime.block_on(async {
                let failed = |error: reqwest::Error| SessionError::transient(error.to_string());
                let response = self
                    .http
                    .post(format!("http://127.0.0.1:{}/", self.port))
                    .query(&[("wait_end_of_query", "1")])
                    .query(parameters)
                    .header("X-ClickHouse-User", CLICKHOUSE_USER)
                    .header("X-ClickHouse-Key", CLICKHOUSE_PASSWORD)
                    .body(statement.to_owned())
                    .send()
                    .await
                    .map_err(failed)?;
                let status = response.status();
                let summary = response
                    .headers()
                    .get("X-ClickHouse-Summary")
                    .map(|value| String::from_utf8_lossy(value.as_bytes()).into_owned());
                let text = response.text().await.map_err(failed)?;
                (status.is_success())
                    .then_some(())
                    .ok_or_else(|| SessionError::new(text.trim().to_owned()))?;
                let summary: serde_json::Value = serde_json::from_str(&summary.unwrap_or_default())
                    .map_err(|error| SessionError::new(format!("no summary: {error}")))?;
                summary["written_rows"]
                    .as_str()
                    .and_then(|rows| rows.parse().ok())
                    .ok_or_else(|| SessionError::new("the summary has no written_rows"))
            })
        })
    }

    /// Send `body` to the server, a statement, or the data of `query`: its answer, or its exception's text (`Code: N. DB::Exception: ...`) as the error, as a ClickHouse client reports it.
    fn send(&self, query: Option<&str>, body: Vec<u8>) -> Result<String, SessionError> {
        on_own_thread(|| {
            let runtime = self
                .runtime
                .as_ref()
                .ok_or_else(|| SessionError::new("the session is closed"))?;
            runtime.block_on(async {
                let failed = |error: reqwest::Error| SessionError::transient(error.to_string());
                let response = self
                    .http
                    .post(format!("http://127.0.0.1:{}/", self.port))
                    .query(&query.map(|query| [("query", query)]).unwrap_or_default())
                    .header("X-ClickHouse-User", CLICKHOUSE_USER)
                    .header("X-ClickHouse-Key", CLICKHOUSE_PASSWORD)
                    .body(body)
                    .send()
                    .await
                    .map_err(failed)?;
                let status = response.status();
                let text = response.text().await.map_err(failed)?;
                match status.is_success() {
                    true => Ok(text),
                    false => Err(SessionError::new(text.trim().to_owned())),
                }
            })
        })
    }
}

impl CallerSession for ClickHouseCallerSession {
    fn execute(&self, statement: &str) -> Result<(), SessionError> {
        self.send(None, statement.as_bytes().to_vec()).map(|_| ())
    }

    fn query_text(&self, query: &str) -> Result<Vec<Vec<Option<String>>>, SessionError> {
        let answer = self.send(None, format!("{query} FORMAT JSONCompact").into_bytes())?;
        let answer: serde_json::Value = serde_json::from_str(&answer)
            .map_err(|error| SessionError::new(format!("not JSON: {error}")))?;
        let text = |value: &serde_json::Value| match value {
            serde_json::Value::Null => None,
            serde_json::Value::String(text) => Some(text.clone()),
            other => Some(other.to_string()),
        };
        Ok(answer["data"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|row| row.as_array().into_iter().flatten().map(text).collect())
            .collect())
    }

    fn copy_in(&self, statement: &str, data: &[u8]) -> Result<(), SessionError> {
        self.send(Some(statement), data.to_vec()).map(|_| ())
    }

    fn write_rows(
        &self,
        statement: &str,
        parameters: &[(String, String)],
    ) -> Result<u64, SessionError> {
        self.written(statement, parameters)
    }
}

/// The project loading `public.accounts` from the Postgres on `postgres_port` into the database `raw` of the ClickHouse on `clickhouse_port`, through a caller's session on it, with `settings`.
pub(crate) fn clickhouse_session_project(
    postgres_port: u16,
    clickhouse_port: u16,
    settings: &str,
) -> Result<ProjectConfig, String> {
    let text = format!(
        r#"default_target = "raw"

[connections.app_pg]
kind = "postgres"
host = "127.0.0.1"
port = {postgres_port}
user = "{USER}"
password = "{PASSWORD}"
dbname = "{DATABASE}"

[targets.raw]
connection = "caller"
loader_schema = "raw"

[sources.app]
kind = "postgres"
connection = "app_pg"
include = ["public.accounts"]
table_name = "{{table}}"

[sources.app.tables."public.accounts"]
description = "Test accounts."
{settings}
"#
    );
    let sessions = BTreeMap::from([(
        "caller".to_owned(),
        SessionConnection {
            options: serde_json::Map::new(),
            warehouse: Warehouse::ClickHouse,
            motherduck: false,
            database: None,
            caller: Arc::new(ClickHouseCaller {
                port: clickhouse_port,
            }),
        },
    )]);
    parse_python_project(&text, &|_| None, (&[], sessions)).map_err(|error| error.to_string())
}

impl CallerConnection for SnowflakeCaller {
    fn open(&self) -> Result<Arc<dyn CallerSession>, SessionError> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| SessionError::new(error.to_string()))?;
        Ok(Arc::new(SnowflakeCallerSession {
            runtime: Some(runtime),
            http: reqwest::Client::new(),
            base_url: self.base_url.clone(),
        }) as Arc<dyn CallerSession>)
    }

    fn describe(&self) -> String {
        "LOADER on a fake Snowflake".to_owned()
    }

    fn supports(&self, primitive: Primitive) -> bool {
        primitive == Primitive::NamedRows
    }
}

impl CallerSession for SnowflakeCallerSession {
    fn execute(&self, statement: &str) -> Result<(), SessionError> {
        self.query_text(statement).map(|_| ())
    }

    fn query_text(&self, query: &str) -> Result<Vec<Vec<Option<String>>>, SessionError> {
        self.query_named(query).map(|rows| rows.rows)
    }

    fn query_named(&self, query: &str) -> Result<SqlRows, SessionError> {
        let runtime = self
            .runtime
            .as_ref()
            .ok_or_else(|| SessionError::new("the session is closed"))?;
        let url = format!("{}/api/v2/statements", self.base_url);
        let body = serde_json::json!({ "statement": query });
        let (ok, reply) = runtime.block_on(async {
            let response = self
                .http
                .post(url)
                .json(&body)
                .send()
                .await
                .map_err(|error| SessionError::new(error.to_string()))?;
            let ok = response.status().is_success();
            let reply: serde_json::Value = response
                .json()
                .await
                .map_err(|error| SessionError::new(error.to_string()))?;
            Ok::<_, SessionError>((ok, reply))
        })?;
        ok.then_some(())
            .ok_or_else(|| SessionError::new(reply["message"].to_string()))?;
        let columns = reply["resultSetMetaData"]["rowType"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|column| column["name"].as_str().unwrap_or_default().to_owned())
            .collect();
        let rows = reply["data"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|row| {
                row.as_array()
                    .into_iter()
                    .flatten()
                    .map(|value| value.as_str().map(str::to_owned))
                    .collect()
            })
            .collect();
        Ok(SqlRows { columns, rows })
    }
}

impl Drop for SnowflakeCallerSession {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

/// A files project loading `src/` of the fake's bucket into `DB.RAW` through a caller's Snowflake session on `fake`, its connection's `load_method` and `file_stage` set to those tables' keys (none when empty).
pub(crate) async fn snowflake_session_project(
    fake: &FakeSnowflake,
    (load_method, file_stage): (&str, &str),
) -> Result<ProjectConfig, String> {
    let base = fake.base_url.clone();
    let source = open_folder(&Location {
        store: StoreKind::S3 {
            bucket: "fake-bucket".to_owned(),
            region: Some("us-east-1".to_owned()),
            endpoint: Some(base.clone()),
            profile: None,
            keys: None,
        },
        prefix: "src/".to_owned(),
    })
    .map_err(|error| error.to_string())?;
    for (key, body) in two_days()? {
        write_file(&source, &key, body)
            .await
            .map_err(|error| error.to_string())?;
    }
    let text = format!(
        "[connections.lake]\nkind = \"s3\"\nbucket = \"fake-bucket\"\nregion = \"us-east-1\"\nendpoint = \"{base}\"\n\n[targets.dev]\nconnection = \"caller\"\nloader_schema = \"RAW\"\n\n[sources.orders]\nkind = \"files\"\ndescription = \"Test table.\"\nconnection = \"lake\"\npath = \"src/\"\npartition_columns = {{ day = \"date\" }}\nwrite_strategy = \"append\"\n"
    );
    let options: serde_json::Map<String, serde_json::Value> =
        [("load_method", load_method), ("file_stage", file_stage)]
            .into_iter()
            .filter(|(_, text)| !text.is_empty())
            .map(|(key, text)| {
                let value = toml::from_str::<toml::Value>(&text.replace("FAKE", &base))
                    .map_err(|error| error.to_string())?;
                serde_json::to_value(value)
                    .map(|value| (key.to_owned(), value))
                    .map_err(|error| error.to_string())
            })
            .collect::<Result<_, String>>()?;
    let sessions = BTreeMap::from([(
        "caller".to_owned(),
        SessionConnection {
            warehouse: Warehouse::Snowflake,
            motherduck: false,
            database: Some("DB".to_owned()),
            caller: Arc::new(SnowflakeCaller { base_url: base }),
            options,
        },
    )]);
    parse_python_project(&text, &|_| None, (&[], sessions)).map_err(|error| error.to_string())
}

/// [`clickhouse_files_project`]'s files loading into the ClickHouse on `clickhouse_port` through a caller's session on it, every table described.
pub(crate) fn clickhouse_files_session_project(
    endpoint: &str,
    clickhouse_port: u16,
    place: (&str, &str),
) -> Result<ProjectConfig, String> {
    let text = clickhouse_files_project(endpoint, clickhouse_port, place).replace(
        "[targets.dev]\nconnection = \"serving\"",
        "[targets.dev]\nconnection = \"caller\"",
    );
    let sessions = BTreeMap::from([(
        "caller".to_owned(),
        SessionConnection {
            options: serde_json::Map::new(),
            warehouse: Warehouse::ClickHouse,
            motherduck: false,
            database: None,
            caller: Arc::new(ClickHouseCaller {
                port: clickhouse_port,
            }),
        },
    )]);
    let mut project = parse_python_project(&text, &|_| None, (&[], sessions))
        .map_err(|error| error.to_string())?;
    project
        .sources
        .values_mut()
        .flat_map(|source| source.tables.values_mut())
        .for_each(|entry| {
            entry
                .description
                .get_or_insert_with(|| "Test table.".to_owned());
        });
    Ok(project)
}

/// The case's project loading through a caller's BigQuery session on `fake`, signed in with the fake's key, in the key's project.
pub(crate) fn caller_bigquery_project(
    text: &str,
    fake: &FakeBigQuery,
) -> Result<ProjectConfig, String> {
    let project = google_credentials(Some(&Secret(fake.key_json.clone())), None, &|_| None)?
        .project()
        .ok_or_else(|| "the fake's key names no project".to_owned())?;
    let text = text.replace(
        "[targets.dev]\nconnection = \"bq\"",
        "[targets.dev]\nconnection = \"caller\"",
    );
    let sessions = BTreeMap::from([(
        "caller".to_owned(),
        SessionConnection {
            options: serde_json::Map::new(),
            warehouse: Warehouse::BigQuery,
            motherduck: false,
            database: Some(project.clone()),
            caller: Arc::new(BigQueryCaller {
                key: fake.key_json.clone(),
                project: project.clone(),
                urls: (fake.base_url.clone(), fake.storage_url.clone()),
            }),
        },
    )]);
    described(
        parse_python_project(&text, &|_| None, (&[], sessions))
            .map_err(|error| error.to_string())?,
    )
}

impl CallerConnection for BigQueryCaller {
    fn open(&self) -> Result<Arc<dyn CallerSession>, SessionError> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| SessionError::new(error.to_string()))?;
        let credentials = google_credentials(Some(&Secret(self.key.clone())), None, &|_| None)
            .map_err(SessionError::new)?;
        let client = BigQueryClient::new(
            reqwest::Client::new(),
            (&self.project, Some("EU")),
            credentials,
            (Some(&self.urls.0), Some(&self.urls.1)),
        );
        Ok(Arc::new(BigQueryCallerSession {
            runtime: Some(runtime),
            client,
        }) as Arc<dyn CallerSession>)
    }

    fn describe(&self) -> String {
        "a service account on a fake BigQuery".to_owned()
    }

    fn supports(&self, primitive: Primitive) -> bool {
        matches!(primitive, Primitive::LoadParquet | Primitive::BigQueryApi)
    }
}

impl Drop for BigQueryCallerSession {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

impl BigQueryCallerSession {
    /// `work` run to its end on the session's runtime, BigQuery's not found as the session's.
    fn block_on<T>(
        &self,
        work: impl std::future::Future<Output = Result<T, ApiError>>,
    ) -> Result<T, SessionError> {
        let runtime = self
            .runtime
            .as_ref()
            .ok_or_else(|| SessionError::new("the session is closed"))?;
        runtime.block_on(work).map_err(|error| {
            let not_found = error.status() == Some(404);
            let kinds: [fn(String) -> SessionError; 2] =
                [SessionError::new, SessionError::not_found];
            kinds[usize::from(not_found)](error.to_string())
        })
    }
}

impl CallerSession for BigQueryCallerSession {
    fn execute(&self, statement: &str) -> Result<(), SessionError> {
        self.block_on(run_query(&self.client, statement))
            .map(|_| ())
    }

    fn query_text(&self, query: &str) -> Result<Vec<Vec<Option<String>>>, SessionError> {
        self.block_on(run_query(&self.client, query))
            .map(|rows| rows.rows)
    }

    fn bigquery_job(&self, job: &serde_json::Value) -> Result<serde_json::Value, SessionError> {
        self.block_on(load_job(&self.client, job, None))
    }

    fn bigquery_table(&self, table: &TableName) -> Result<Option<serde_json::Value>, SessionError> {
        let project = table.database.clone().unwrap_or_default();
        self.block_on(table_metadata(
            &self.client,
            (&project, &table.schema, &table.table),
        ))
    }

    fn load_parquet(&self, table: &TableName, file: &std::path::Path) -> Result<(), SessionError> {
        let failed = |error: String| SessionError::new(error);
        let reader = std::fs::File::open(file)
            .map_err(|error| error.to_string())
            .and_then(|file| {
                ParquetRecordBatchReaderBuilder::try_new(file).map_err(|error| error.to_string())
            })
            .and_then(|builder| builder.build().map_err(|error| error.to_string()))
            .map_err(failed)?;
        let batches = reader
            .collect::<Result<Vec<RecordBatch>, _>>()
            .map_err(|error| failed(error.to_string()))?;
        let project = table.database.clone().unwrap_or_default();
        let parent = table_path(&project, &table.schema, &table.table);
        self.block_on(stream_batches(&self.client, &parent, &batches))
    }
}

/// Append `batches` (at least one, as a written Parquet file holds) to the table at `parent` through one pending Write API stream, reading each answer, then finalize and commit it.
async fn stream_batches(
    client: &BigQueryClient,
    parent: &str,
    batches: &[RecordBatch],
) -> Result<(), ApiError> {
    let protocol = |error: String| ApiError::Protocol(error);
    let stream = create_write_stream(client, parent).await?;
    let (first, rest) = batches
        .split_first()
        .ok_or_else(|| protocol("the file holds no row group".to_owned()))?;
    let mut appends = append_rows(client, arrow_request(&stream.name, 0, first, true)?).await?;
    let mut offset =
        i64::try_from(first.num_rows()).map_err(|error| protocol(error.to_string()))?;
    answered(&mut appends).await?;
    for batch in rest {
        let request = arrow_request(&stream.name, offset, batch, false)?;
        offset += i64::try_from(batch.num_rows()).map_err(|error| protocol(error.to_string()))?;
        appends
            .requests
            .send(request)
            .await
            .map_err(|error| protocol(error.to_string()))?;
        answered(&mut appends).await?;
    }
    drop(appends);
    finalize_write_stream(client, &stream.name).await?;
    batch_commit_write_streams(client, parent, std::slice::from_ref(&stream.name)).await?;
    Ok(())
}

/// Wait for the next answer on `appends`.
async fn answered(appends: &mut AppendStream) -> Result<(), ApiError> {
    appends
        .responses
        .message()
        .await
        .map_err(|status| ApiError::Protocol(status.to_string()))?
        .map(|_| ())
        .ok_or_else(|| ApiError::Protocol("the append stream ended early".to_owned()))
}
