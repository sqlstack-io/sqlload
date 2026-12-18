use sqlload_testkit::postgres::main::connect::connect;
use sqlload_testkit::postgres::main::start_postgres_version::start_postgres_version;

use crate::helpers::{cdc_project, duckdb_text, run_async, run_sqlload};
use crate::test_postgres_cdc::SETUP;
use crate::test_types::CdcRoleTestCase;

#[test]
fn given_a_role_without_replication_when_resnapshotting_a_postgres_cdc_source_then_the_slot_is_dropped_as_the_login_user()
-> Result<(), String> {
    let test_cases = [
        CdcRoleTestCase {
            description: "a role without REPLICATION owning the tables resnapshots",
            settings: "role = \"Cdc Team\"\n",
            expected_result: (true, "1:snapshot,2:snapshot,3:snapshot"),
        },
        CdcRoleTestCase {
            description: "without a role the login user resnapshots",
            settings: "",
            expected_result: (true, "1:snapshot,2:snapshot,3:snapshot"),
        },
    ];
    for test_case in test_cases {
        run_async(|| async move {
            let postgres = start_postgres_version("17-alpine").await?;
            let client = connect(&postgres).await?;
            client
                .batch_execute(SETUP)
                .await
                .map_err(|error| error.to_string())?;
            client
                .batch_execute(
                    "CREATE ROLE \"Cdc Team\" NOREPLICATION; GRANT \"Cdc Team\" TO sqlload; \
                     GRANT CREATE ON DATABASE app TO \"Cdc Team\"; \
                     ALTER TABLE public.orders OWNER TO \"Cdc Team\"; \
                     ALTER TABLE public.items OWNER TO \"Cdc Team\";",
                )
                .await
                .map_err(|error| error.to_string())?;
            let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
            let database = folder.path().join("out.duckdb");
            let config = folder.path().join("sqlload.toml");
            let project = cdc_project(postgres.port, &database).replacen(
                "dbname = \"app\"\n",
                &format!("dbname = \"app\"\n{}", test_case.settings),
                1,
            );
            std::fs::write(&config, project).map_err(|error| error.to_string())?;
            let first = run_sqlload(&config, &["load", "app"], ("", ""))?;
            let resnapshot =
                run_sqlload(&config, &["load", "app", "--resnapshot", "--yes"], ("", ""))?;
            assert_eq!(
                (
                    first.0 && resnapshot.0,
                    duckdb_text(
                        &database,
                        "SELECT string_agg(id || ':' || _sqlload_op, ',' ORDER BY id) FROM raw.app__orders"
                    )?
                    .as_str()
                ),
                test_case.expected_result,
                "{}:\n{}\n{}",
                test_case.description,
                first.1,
                resnapshot.1
            );
            Ok(())
        })?;
    }
    Ok(())
}
