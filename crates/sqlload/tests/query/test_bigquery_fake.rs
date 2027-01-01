//! A query on BigQuery, against the fake BigQuery: the statement checked with a dry run, the job started, polled and read, and cancelled when the query stops.

use std::time::{Duration, Instant};

use serde_json::json;
use sqlload::query::errors::QueryError;
use sqlload::query::main::query::query;
use sqlload::query::models::{CancelHandle, Param, QueryOptions};

use crate::helpers::{
    ORDERS_ASKED, bigquery_answering, bigquery_orders, one_batch, rows, run, run_async,
    storage_read_kinds, storage_read_unknown,
};
use crate::test_types::{BigQueryReadTestCase, BigQueryStopTestCase, BigQueryTypesTestCase};

#[test]
fn given_a_statement_when_querying_bigquery_then_a_select_streams_its_rows_and_a_write_is_refused_after_the_dry_run()
-> Result<(), String> {
    let test_cases = [
        BigQueryReadTestCase {
            description: "a SELECT binds $1 as the named parameter @p1 and streams its rows",
            sql: ORDERS_ASKED,
            params: vec![Param::Int64(1)],
            expected_rows: Ok(vec![vec!["10".to_owned()], vec!["11".to_owned()]]),
            expected_requests: 2,
            expected_parameter: json!({ "name": "p1", "parameterType": { "type": "INT64" }, "parameterValue": { "value": "1" } }),
        },
        BigQueryReadTestCase {
            description: "an INSERT is refused on its dry run, and no job starts",
            sql: "INSERT INTO shop.orders VALUES (1)",
            params: Vec::new(),
            expected_rows: Err(QueryError::ReadOnly(
                "BigQuery reads this statement as INSERT, not a SELECT".to_owned(),
            )),
            expected_requests: 1,
            expected_parameter: serde_json::Value::Null,
        },
    ];
    for test_case in test_cases {
        run_async(async {
            let (fake, warehouse) = bigquery_orders(&[]).await?;
            let answer = run(
                &warehouse,
                test_case.sql,
                &test_case.params,
                QueryOptions::default(),
            )
            .await
            .map(|(_, batches)| rows(&batches));
            assert_eq!(answer, test_case.expected_rows, "{}", test_case.description);
            let requests = fake.state.lock().job_requests.clone();
            assert_eq!(
                requests.len(),
                test_case.expected_requests,
                "{}",
                test_case.description
            );
            let last = &requests[requests.len() - 1];
            assert_eq!(
                last["configuration"]["query"]["queryParameters"][0], test_case.expected_parameter,
                "{}",
                test_case.description
            );
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn given_a_job_still_running_when_the_query_stops_then_it_ends_with_the_stops_error_and_the_job_is_cancelled()
-> Result<(), String> {
    let test_cases = [
        BigQueryStopTestCase {
            description: "a cancel through the handle",
            deadline: Duration::from_secs(60),
            cancel_after: Duration::from_millis(300),
            expected_error: Some(QueryError::Cancelled),
            expected_cancelled: 1,
        },
        BigQueryStopTestCase {
            description: "the deadline",
            deadline: Duration::from_millis(300),
            cancel_after: Duration::from_secs(60),
            expected_error: Some(QueryError::DeadlineExceeded),
            expected_cancelled: 1,
        },
    ];
    for test_case in test_cases {
        run_async(async {
            let (fake, warehouse) = bigquery_orders(&[crate::helpers::ORDERS_SENT]).await?;
            let cancel = CancelHandle::new();
            let later = cancel.clone();
            tokio::spawn(async move {
                tokio::time::sleep(test_case.cancel_after).await;
                later.cancel();
            });
            let options = QueryOptions {
                deadline: Some(Instant::now() + test_case.deadline),
                cancel: Some(cancel),
            };
            let answer = query(
                &warehouse.connection,
                ORDERS_ASKED,
                &[Param::Int64(1)],
                options,
            )
            .await;
            assert_eq!(
                answer.err(),
                test_case.expected_error,
                "{}",
                test_case.description
            );
            let state = fake.state.lock();
            let cancelled: Vec<bool> = state
                .cancelled_jobs
                .iter()
                .map(|job| state.jobs[job].cancelled)
                .filter(|cancelled| *cancelled)
                .collect();
            assert_eq!(
                cancelled.len(),
                test_case.expected_cancelled,
                "{}",
                test_case.description
            );
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn given_what_the_storage_read_api_sends_when_querying_bigquery_then_each_column_streams_as_its_planned_exact_type()
-> Result<(), String> {
    let (fields, sent, streamed) = storage_read_kinds()?;
    let (unknown_fields, unknown) = storage_read_unknown()?;
    let test_cases = [
        BigQueryTypesTestCase {
            description: "decimals stay, a geography's and an interval's text become the module's, a range and a list of intervals convert child by child",
            fields,
            sent,
            expected_batch: Ok(streamed),
        },
        BigQueryTypesTestCase {
            description: "a type with no exact Arrow type sent as anything but text is refused, naming the type",
            fields: unknown_fields,
            sent: unknown,
            expected_batch: Err(QueryError::Decode(
                "column \"x\": BigQuery's GRAPH_PATH has no exact Arrow type, and the Storage Read API sent it as Int64; cast it to STRING in the query".to_owned(),
            )),
        },
    ];
    for test_case in test_cases {
        run_async(async {
            let warehouse = bigquery_answering(
                "SELECT * FROM shop.kinds",
                (test_case.fields, test_case.sent),
            )
            .await?;
            let streamed = run(
                &warehouse,
                "SELECT * FROM shop.kinds",
                &[],
                QueryOptions::default(),
            )
            .await
            .map(|(_, batches)| one_batch(batches));
            assert_eq!(
                streamed, test_case.expected_batch,
                "{}",
                test_case.description
            );
            Ok(())
        })?;
    }
    Ok(())
}
