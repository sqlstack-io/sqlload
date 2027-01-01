//! Query jobs a test placed answers for: `jobs.insert` (dry run or not), `jobs.getQueryResults`, `jobs.get` and `jobs.cancel`, and the result table a Storage Read session reads.

use arrow_array::RecordBatch;
use axum::http::StatusCode;
use serde_json::{Value, json};

use crate::fake_bigquery::_helpers::statements::{Outcome, google_error};
use crate::fake_bigquery::constants::{ANON_DATASET, CANCELLED_JOB, FAKE_LOCATION, FAKE_PROJECT};
use crate::fake_bigquery::models::{FakeJob, SharedState};

/// `jobs.insert`: a dry run answers the placed statement type and schema; otherwise the job starts, done at once unless its statement is held, and a job id already used is refused as BigQuery refuses it.
pub(crate) fn insert_job(state: &SharedState, body: &[u8]) -> Outcome {
    let request: Value = serde_json::from_slice(body).map_err(|error| {
        (
            StatusCode::BAD_REQUEST,
            google_error(400, "invalid", &error.to_string()),
        )
    })?;
    let statement = request["configuration"]["query"]["query"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    let mut state = state.lock();
    state.job_requests.push(request.clone());
    let Some(answer) = state.answers.get(&statement).cloned() else {
        let message = format!("Syntax error: the fake has no answer placed for {statement}");
        return Err((
            StatusCode::BAD_REQUEST,
            google_error(400, "invalidQuery", &message),
        ));
    };
    if request["configuration"]["dryRun"].as_bool() == Some(true) {
        return Ok(json!({
            "configuration": request["configuration"],
            "status": { "state": "DONE" },
            "statistics": { "query": {
                "statementType": answer.statement_type,
                "schema": { "fields": answer.fields },
            } },
        }));
    }
    let id = match request["jobReference"]["jobId"].as_str() {
        Some(id) => id.to_owned(),
        None => {
            state.job_ids += 1;
            format!("job_{}", state.job_ids)
        }
    };
    if state.jobs.contains_key(&id) {
        let message = format!("Already Exists: Job {FAKE_PROJECT}:{FAKE_LOCATION}.{id}");
        return Err((
            StatusCode::CONFLICT,
            google_error(409, "duplicate", &message),
        ));
    }
    let job = FakeJob {
        done: !state.held_jobs.contains(&statement),
        statement,
        cancelled: false,
    };
    let resource = job_resource(&id, &job);
    state.jobs.insert(id, job);
    Ok(resource)
}

/// `jobs.getQueryResults` with `maxResults=0`: whether the job is complete, and a cancelled job's `stopped` error.
pub(crate) fn job_results(state: &SharedState, id: &str) -> Outcome {
    let state = state.lock();
    let job = state.jobs.get(id).ok_or_else(|| not_found(id))?;
    let mut answer = json!({
        "jobReference": job_reference(id),
        "jobComplete": job.done || job.cancelled,
    });
    if job.cancelled {
        answer["errors"] = json!([{ "reason": "stopped", "message": CANCELLED_JOB }]);
    }
    Ok(answer)
}

/// `jobs.get`: the job's state and the anonymous table holding its result.
pub(crate) fn job(state: &SharedState, id: &str) -> Outcome {
    let state = state.lock();
    let job = state.jobs.get(id).ok_or_else(|| not_found(id))?;
    Ok(job_resource(id, job))
}

/// `jobs.cancel`: recorded, and a job still running ends `stopped`; a job no test placed answers an empty job, as the fake always did.
pub(crate) fn cancel_job(state: &SharedState, id: &str) -> Outcome {
    let mut state = state.lock();
    state.cancelled_jobs.push(id.to_owned());
    let Some(job) = state.jobs.get_mut(id) else {
        return Ok(json!({}));
    };
    if !job.done {
        job.cancelled = true;
    }
    let resource = job_resource(id, job);
    Ok(json!({ "job": resource }))
}

/// Whether a `getQueryResults` answer says the job is still running, so the fake waits a moment before answering, as BigQuery's server wait would.
pub(crate) fn still_running(outcome: &Outcome) -> bool {
    matches!(outcome, Ok(answer) if answer["jobComplete"] == json!(false))
}

/// The batches a placed answer's result table reads as, for the anonymous table `table` names; `None` when it names no job of a placed answer.
pub(crate) fn result_batches(
    state: &crate::fake_bigquery::models::FakeState,
    table: &str,
) -> Option<Vec<RecordBatch>> {
    let id = table.strip_prefix(&format!("{ANON_DATASET}."))?;
    let job = state
        .jobs
        .iter()
        .find(|(job, _)| job.eq_ignore_ascii_case(id))?
        .1;
    Some(state.answers.get(&job.statement)?.batches.clone())
}

fn job_reference(id: &str) -> Value {
    json!({ "projectId": FAKE_PROJECT, "jobId": id, "location": FAKE_LOCATION })
}

fn job_resource(id: &str, job: &FakeJob) -> Value {
    let mut status = json!({ "state": if job.done || job.cancelled { "DONE" } else { "RUNNING" } });
    if job.cancelled {
        status["errorResult"] = json!({ "reason": "stopped", "message": CANCELLED_JOB });
    }
    json!({
        "jobReference": job_reference(id),
        "status": status,
        "configuration": { "query": {
            "query": job.statement,
            "destinationTable": { "projectId": FAKE_PROJECT, "datasetId": ANON_DATASET, "tableId": id },
        } },
    })
}

fn not_found(id: &str) -> (StatusCode, Value) {
    (
        StatusCode::NOT_FOUND,
        google_error(
            404,
            "notFound",
            &format!("Not found: Job {FAKE_PROJECT}:{FAKE_LOCATION}.{id}"),
        ),
    )
}
