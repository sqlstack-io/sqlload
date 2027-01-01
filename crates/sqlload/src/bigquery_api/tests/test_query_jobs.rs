//! A query job started, polled, read and cancelled step by step, against the fake BigQuery.

use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use serde_json::json;
use sqlload_testkit::fake_bigquery::models::{FakeAnswer, FakeBigQuery};

use crate::bigquery_api::main::cancel_query_job::cancel_query_job;
use crate::bigquery_api::main::create_read_session::create_read_session;
use crate::bigquery_api::main::dry_run_job::dry_run_job;
use crate::bigquery_api::main::job_destination::job_destination;
use crate::bigquery_api::main::poll_query_job::poll_query_job;
use crate::bigquery_api::main::read_stream::read_stream;
use crate::bigquery_api::main::start_query_job::start_query_job;
use crate::bigquery_api::models::{BigQueryClient, ReadSessionRequest};

const STATEMENT: &str = "SELECT id FROM shop.orders";

fn block_on<T>(body: impl std::future::Future<Output = Result<T, String>>) -> Result<T, String> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| error.to_string())?
        .block_on(body)
}

/// A fake project answering [`STATEMENT`] with ids 1 to 3 in two batches, and a client signed in to it.
async fn answering_project() -> Result<(FakeBigQuery, BigQueryClient), String> {
    let fake =
        sqlload_testkit::fake_bigquery::main::start_fake_bigquery::start_fake_bigquery().await?;
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    let batch = |ids: Vec<i64>| {
        RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(ids))])
            .map_err(|error| error.to_string())
    };
    fake.place_answer(
        STATEMENT,
        FakeAnswer {
            statement_type: "SELECT".to_owned(),
            fields: json!([{ "name": "id", "type": "INTEGER", "mode": "NULLABLE" }]),
            batches: vec![batch(vec![1, 2])?, batch(vec![3])?],
        },
    );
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

fn query() -> serde_json::Value {
    json!({ "query": STATEMENT, "useLegacySql": false })
}

#[test]
fn given_a_placed_query_when_dry_running_it_then_its_statement_type_and_fields_come_back_and_no_job_starts()
-> Result<(), String> {
    block_on(async {
        let (fake, client) = answering_project().await?;
        let job = dry_run_job(&client, &query())
            .await
            .map_err(|error| error.to_string())?;
        assert_eq!(job["statistics"]["query"]["statementType"], "SELECT");
        assert_eq!(job["statistics"]["query"]["schema"]["fields"][0]["name"], "id");
        assert!(fake.state.lock().jobs.is_empty(), "a dry run starts no job");
        Ok(())
    })
}

#[test]
fn given_a_started_query_job_when_polling_and_reading_its_result_table_then_every_row_comes_back_in_order_once()
-> Result<(), String> {
    block_on(async {
        let (fake, client) = answering_project().await?;
        let location = start_query_job(&client, "q1", (&query(), Some(5_000)))
            .await
            .map_err(|error| error.to_string())?;
        assert_eq!(location.as_deref(), Some("EU"));
        let sent = fake.state.lock().job_requests[0].clone();
        assert_eq!(sent["configuration"]["jobTimeoutMs"], "5000");
        assert_eq!(sent["jobReference"]["jobId"], "q1");
        let done = poll_query_job(&client, ("q1", location.as_deref()), 0)
            .await
            .map_err(|error| error.to_string())?;
        assert!(done);
        let table = job_destination(&client, ("q1", location.as_deref()))
            .await
            .map_err(|error| error.to_string())?;
        assert_eq!(table, "projects/fake-project/datasets/_anon/tables/q1");
        let session = create_read_session(
            &client,
            &table,
            &ReadSessionRequest {
                fields: &[],
                restriction: None,
                snapshot_ms: None,
                max_streams: 1,
            },
        )
        .await
        .map_err(|error| error.to_string())?;
        let schema = session.arrow_schema.map(|schema| schema.serialized_schema).unwrap_or_default();
        let mut ids: Vec<i64> = Vec::new();
        for stream in &session.streams {
            read_stream(&client, (&stream.name, &schema), async |batch: RecordBatch| {
                let column = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or("id is not INT64")?;
                ids.extend(column.iter().flatten());
                Ok(())
            })
            .await
            .map_err(|error| error.to_string())?;
        }
        assert_eq!(ids, vec![1, 2, 3]);
        Ok(())
    })
}

#[test]
fn given_a_job_id_already_started_when_starting_it_again_then_it_counts_as_started_and_runs_once()
-> Result<(), String> {
    block_on(async {
        let (fake, client) = answering_project().await?;
        for _ in 0..2 {
            let location = start_query_job(&client, "q1", (&query(), None))
                .await
                .map_err(|error| error.to_string())?;
            assert_eq!(location.as_deref(), Some("EU"));
        }
        assert_eq!(fake.state.lock().jobs.len(), 1);
        Ok(())
    })
}

#[test]
fn given_a_job_still_running_when_cancelling_it_then_the_fake_records_the_cancel_and_the_next_poll_is_the_stopped_error()
-> Result<(), String> {
    block_on(async {
        let (fake, client) = answering_project().await?;
        fake.state.lock().held_jobs.insert(STATEMENT.to_owned());
        let location = start_query_job(&client, "q1", (&query(), None))
            .await
            .map_err(|error| error.to_string())?;
        let done = poll_query_job(&client, ("q1", location.as_deref()), 0)
            .await
            .map_err(|error| error.to_string())?;
        assert!(!done, "a held job is still running");
        cancel_query_job(&client, ("q1", location.as_deref())).await;
        assert_eq!(fake.state.lock().cancelled_jobs, vec!["q1".to_owned()]);
        let polled = poll_query_job(&client, ("q1", location.as_deref()), 0).await;
        match polled {
            Err(sqlload_auth::http::errors::ApiError::Status { code, .. }) => {
                assert_eq!(code, "stopped");
            }
            other => return Err(format!("expected the stopped error, got {other:?}")),
        }
        Ok(())
    })
}
