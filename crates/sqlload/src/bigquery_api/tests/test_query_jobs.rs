//! A query job started, polled, read and cancelled step by step, against the fake BigQuery.

use sqlload_testkit::fake_bigquery::constants::CANCELLED_JOB;

use crate::bigquery_api::main::jobs::cancel_query_job::cancel_query_job;
use crate::bigquery_api::main::jobs::dry_run_job::dry_run_job;
use crate::bigquery_api::main::jobs::poll_query_job::poll_query_job;
use crate::bigquery_api::main::jobs::start_query_job::start_query_job;
use crate::bigquery_api::tests::helpers::{
    INSERT, ORDERS, answering_project, block_on, query, result_ids, started,
};
use crate::bigquery_api::tests::test_types::{
    CancelJobTestCase, DryRunTestCase, JobReadTestCase, StartJobTestCase,
};

#[test]
fn given_a_placed_query_when_dry_running_it_then_its_statement_type_and_fields_come_back_and_no_job_starts()
-> Result<(), String> {
    let test_cases = [
        DryRunTestCase {
            description: "a SELECT reports its statement type and its column",
            statement: ORDERS,
            expected_statement_type: "SELECT",
            expected_first_field: serde_json::json!("id"),
        },
        DryRunTestCase {
            description: "an INSERT reports that it writes, and has no columns",
            statement: INSERT,
            expected_statement_type: "INSERT",
            expected_first_field: serde_json::Value::Null,
        },
    ];
    for test_case in test_cases {
        block_on(async {
            let (fake, client) = answering_project(&[]).await?;
            let job = dry_run_job(&client, &query(test_case.statement))
                .await
                .map_err(|error| error.to_string())?;
            let statistics = &job["statistics"]["query"];
            assert_eq!(
                statistics["statementType"], test_case.expected_statement_type,
                "{}",
                test_case.description
            );
            assert_eq!(
                statistics["schema"]["fields"][0]["name"], test_case.expected_first_field,
                "{}",
                test_case.description
            );
            assert_eq!(fake.state.lock().jobs.len(), 0, "{}", test_case.description);
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn given_a_started_query_job_when_polling_and_reading_its_result_table_then_every_row_comes_back_in_order_once()
-> Result<(), String> {
    let test_cases = [
        JobReadTestCase {
            description: "with a deadline, the job carries it as jobTimeoutMs",
            timeout_ms: Some(5_000),
            expected_timeout: serde_json::json!("5000"),
            expected_table: "projects/fake-project/datasets/_anon/tables/q1",
            expected_ids: vec![1, 2, 3],
        },
        JobReadTestCase {
            description: "without one, the job has no timeout of its own",
            timeout_ms: None,
            expected_timeout: serde_json::Value::Null,
            expected_table: "projects/fake-project/datasets/_anon/tables/q1",
            expected_ids: vec![1, 2, 3],
        },
    ];
    for test_case in test_cases {
        block_on(async {
            let (fake, client) = answering_project(&[]).await?;
            let location = start_query_job(&client, "q1", (&query(ORDERS), test_case.timeout_ms))
                .await
                .map_err(|error| error.to_string())?;
            let sent = fake.state.lock().job_requests[0].clone();
            assert_eq!(
                sent["configuration"]["jobTimeoutMs"], test_case.expected_timeout,
                "{}",
                test_case.description
            );
            let done = poll_query_job(&client, ("q1", location.as_deref()), 0)
                .await
                .map_err(|error| error.to_string())?;
            assert!(done, "{}", test_case.description);
            let (table, ids) = result_ids(&client, "q1").await?;
            assert_eq!(table, test_case.expected_table, "{}", test_case.description);
            assert_eq!(ids, test_case.expected_ids, "{}", test_case.description);
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn given_a_job_id_already_started_when_starting_it_again_then_it_counts_as_started_and_runs_once()
-> Result<(), String> {
    let test_cases = [
        StartJobTestCase {
            description: "a first start runs the job where the client runs jobs",
            starts: 1,
            expected_locations: vec![Some("EU".to_owned())],
            expected_jobs: 1,
        },
        StartJobTestCase {
            description: "a second start of the same id is BigQuery's duplicate refusal, read as started",
            starts: 2,
            expected_locations: vec![Some("EU".to_owned()), Some("EU".to_owned())],
            expected_jobs: 1,
        },
    ];
    for test_case in test_cases {
        block_on(async {
            let (fake, client) = answering_project(&[]).await?;
            let locations = started(&client, (ORDERS, test_case.starts)).await?;
            assert_eq!(
                locations, test_case.expected_locations,
                "{}",
                test_case.description
            );
            assert_eq!(
                fake.state.lock().jobs.len(),
                test_case.expected_jobs,
                "{}",
                test_case.description
            );
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn given_a_job_when_cancelling_it_then_the_fake_records_the_cancel_and_a_running_job_ends_stopped()
-> Result<(), String> {
    let test_cases = [
        CancelJobTestCase {
            description: "a job still running ends with BigQuery's stopped error",
            held: &[ORDERS],
            expected_first_poll: Ok(false),
            expected_cancelled: vec!["q1".to_owned()],
            expected_last_poll: Err(format!("HTTP 400 stopped: {CANCELLED_JOB}")),
        },
        CancelJobTestCase {
            description: "a job that has finished stays finished",
            held: &[],
            expected_first_poll: Ok(true),
            expected_cancelled: vec!["q1".to_owned()],
            expected_last_poll: Ok(true),
        },
    ];
    for test_case in test_cases {
        block_on(async {
            let (fake, client) = answering_project(test_case.held).await?;
            let location = started(&client, (ORDERS, 1))
                .await?
                .into_iter()
                .next()
                .flatten();
            let at = ("q1", location.as_deref());
            let poll = async || {
                poll_query_job(&client, at, 0)
                    .await
                    .map_err(|error| error.to_string())
            };
            assert_eq!(
                poll().await,
                test_case.expected_first_poll,
                "{}",
                test_case.description
            );
            cancel_query_job(&client, at).await;
            assert_eq!(
                fake.state.lock().cancelled_jobs,
                test_case.expected_cancelled,
                "{}",
                test_case.description
            );
            assert_eq!(
                poll().await,
                test_case.expected_last_poll,
                "{}",
                test_case.description
            );
            Ok(())
        })?;
    }
    Ok(())
}
