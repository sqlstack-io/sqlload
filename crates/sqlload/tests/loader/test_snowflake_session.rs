use sqlload::loader::main::connect_targets::connect_targets;
use sqlload::loader::models::PlanOptions;

use crate::helpers::{found, not_found, plan_apply_load, run_async};
use crate::session_helpers::snowflake_session_project;
use crate::test_types::SnowflakeSessionTestCase;

const EXISTING: &str = "type = \"external_stage\"\nurl = \"s3://fake-bucket/\"\nname = \"DB.RAW.LAKE_STAGE\"\nregion = \"us-east-1\"\nendpoint = \"FAKE\"";
const IN_PLACE: &str =
    "Snowflake COPYs directly from s3://fake-bucket/src/ (nothing through the loader)";
const FROM_STAGE: &str = "FROM @DB.RAW.LAKE_STAGE/src/";
const PUT: &str = "PUT 'file://";

#[test]
fn given_a_callers_snowflake_session_with_a_load_method_when_loading_files_under_its_stage_then_snowflake_copies_them_in_place()
-> Result<(), String> {
    let test_cases = [
        SnowflakeSessionTestCase {
            description: "an existing external stage covering the files: Snowflake COPYs them from it, and nothing is put",
            load_method: EXISTING,
            stages: &["LAKE_STAGE"],
            expected_plan: &[IN_PLACE],
            expected_sent: &[FROM_STAGE],
            expected_unsent: &[PUT],
            expected_error: "",
            expected_loads: true,
        },
        SnowflakeSessionTestCase {
            description: "no load_method: SQLLoad reads the files and puts Parquet on the user stage",
            load_method: "",
            stages: &["LAKE_STAGE"],
            expected_plan: &[" into Arrow"],
            expected_sent: &[PUT],
            expected_unsent: &[FROM_STAGE],
            expected_error: "",
            expected_loads: false,
        },
        SnowflakeSessionTestCase {
            description: "the named stage missing: the plan refuses the table, with no fallback",
            load_method: EXISTING,
            stages: &[],
            expected_plan: &["stage LAKE_STAGE does not exist or this role cannot see it"],
            expected_sent: &[],
            expected_unsent: &[FROM_STAGE, PUT],
            expected_error: "stage LAKE_STAGE does not exist",
            expected_loads: false,
        },
        SnowflakeSessionTestCase {
            description: "a stage SQLLoad would create: refused before planning, as a session only uses an existing one",
            load_method: "type = \"external_stage\"\nurl = \"s3://fake-bucket/\"\nstorage_integration = \"LAKE_INT\"",
            stages: &["LAKE_STAGE"],
            expected_plan: &[],
            expected_sent: &[],
            expected_unsent: &[FROM_STAGE, PUT],
            expected_error: "only external_stage with the name of an existing stage",
            expected_loads: false,
        },
    ];
    run_async(|| async move {
        for test_case in &test_cases {
            let fake =
                sqlload_testkit::fake_snowflake::main::start_fake_snowflake::start_fake_snowflake()
                    .await?;
            fake.state
                .lock()
                .stages
                .extend(test_case.stages.iter().map(|name| {
                    (
                        (*name).to_owned(),
                        ("s3://fake-bucket/".to_owned(), String::new()),
                    )
                }));
            let project = snowflake_session_project(&fake, test_case.load_method).await?;
            let (plan, outcome) = async {
                let destinations = connect_targets(&project)
                    .await
                    .map_err(|error| error.to_string())?;
                Ok::<_, String>(
                    plan_apply_load(&project, &destinations, &PlanOptions::default()).await,
                )
            }
            .await
            .unwrap_or_else(|error| (String::new(), Err(error)));
            let sent = fake.state.lock().statements.clone();
            let error = outcome.err().unwrap_or_default();
            assert_eq!(
                (
                    not_found(std::slice::from_ref(&plan), test_case.expected_plan),
                    not_found(&sent, test_case.expected_sent),
                    found(&sent, test_case.expected_unsent),
                ),
                (Vec::new(), Vec::new(), Vec::new()),
                "{}: {plan}\n{error}\n{sent:?}",
                test_case.description
            );
            assert_eq!(
                (
                    error.contains(test_case.expected_error),
                    test_case.expected_loads && !error.is_empty(),
                ),
                (true, false),
                "{}: {error}",
                test_case.description
            );
        }
        Ok(())
    })
}
