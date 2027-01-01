//! A fake BigQuery project with placed query answers, and the steps of a query job run against it.

use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use serde_json::{Value, json};
use sqlload_testkit::fake_bigquery::models::{FakeAnswer, FakeBigQuery};

use crate::bigquery_api::main::jobs::job_destination::job_destination;
use crate::bigquery_api::main::jobs::start_query_job::start_query_job;
use crate::bigquery_api::main::read_streams::create_read_session::create_read_session;
use crate::bigquery_api::main::read_streams::read_stream::read_stream;
use crate::bigquery_api::models::{BigQueryClient, ReadSessionRequest};

/// The statement the fake answers with ids 1 to 3 in two batches.
pub(crate) const ORDERS: &str = "SELECT id FROM shop.orders";

/// The statement the fake answers as one that writes.
pub(crate) const INSERT: &str = "INSERT INTO shop.orders VALUES (4)";

/// Runs `body` to completion on a current-thread runtime.
pub(crate) fn block_on<T>(
    body: impl std::future::Future<Output = Result<T, String>>,
) -> Result<T, String> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| error.to_string())?
        .block_on(body)
}

/// A fake project answering [`ORDERS`] and [`INSERT`], the statements in `held` never finishing, and a client signed in to it.
pub(crate) async fn answering_project(
    held: &[&str],
) -> Result<(FakeBigQuery, BigQueryClient), String> {
    let fake =
        sqlload_testkit::fake_bigquery::main::start_fake_bigquery::start_fake_bigquery().await?;
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    let batch = |ids: Vec<i64>| {
        RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(ids))])
            .map_err(|error| error.to_string())
    };
    fake.place_answer(
        ORDERS,
        FakeAnswer {
            statement_type: "SELECT".to_owned(),
            fields: json!([{ "name": "id", "type": "INTEGER", "mode": "NULLABLE" }]),
            batches: vec![batch(vec![1, 2])?, batch(vec![3])?],
        },
    );
    fake.place_answer(
        INSERT,
        FakeAnswer {
            statement_type: "INSERT".to_owned(),
            ..FakeAnswer::default()
        },
    );
    fake.state
        .lock()
        .held_jobs
        .extend(held.iter().map(|statement| (*statement).to_owned()));
    let client = BigQueryClient::new(
        sqlload_auth::http::main::http_client::build_http_client(
            &sqlload_auth::http::models::ConnectionCounter::default(),
        )
        .map_err(|error| error.to_string())?,
        ("fake-project", Some("EU")),
        sqlload_auth::google_identity::main::google_credentials::google_credentials(
            Some(&sqlload_auth::auth::models::Secret(fake.key_json.clone())),
            None,
            &|_| None,
        )?,
        (Some(&fake.base_url), Some(&fake.storage_url)),
    );
    Ok((fake, client))
}

/// The `configuration.query` object of `statement`.
pub(crate) fn query(statement: &str) -> Value {
    json!({ "query": statement, "useLegacySql": false })
}

/// The location each of `times` starts of `statement` as job `q1` answered.
pub(crate) async fn started(
    client: &BigQueryClient,
    (statement, times): (&str, usize),
) -> Result<Vec<Option<String>>, String> {
    let mut locations: Vec<Option<String>> = Vec::new();
    for _ in 0..times {
        let location = start_query_job(client, "q1", (&query(statement), None))
            .await
            .map_err(|error| error.to_string())?;
        locations.push(location);
    }
    Ok(locations)
}

/// The result table of the finished job `job` and every id its Storage Read streams send, in order.
pub(crate) async fn result_ids(
    client: &BigQueryClient,
    job: &str,
) -> Result<(String, Vec<i64>), String> {
    let table = job_destination(client, (job, Some("EU")))
        .await
        .map_err(|error| error.to_string())?;
    let request = ReadSessionRequest {
        fields: &[],
        restriction: None,
        snapshot_ms: None,
        max_streams: 1,
    };
    let session = create_read_session(client, &table, &request)
        .await
        .map_err(|error| error.to_string())?;
    let schema = session
        .arrow_schema
        .map(|schema| schema.serialized_schema)
        .unwrap_or_default();
    let mut ids: Vec<i64> = Vec::new();
    for stream in &session.streams {
        read_stream(
            client,
            (&stream.name, &schema),
            async |batch: RecordBatch| {
                let column = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or("id is not INT64")?;
                ids.extend(column.iter().flatten());
                Ok(())
            },
        )
        .await
        .map_err(|error| error.to_string())?;
    }
    Ok((table, ids))
}
