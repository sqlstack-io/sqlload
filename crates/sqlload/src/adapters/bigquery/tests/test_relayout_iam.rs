use serde_json::json;

use crate::adapters::bigquery::_helpers::session::relayout::relayout_rename;
use crate::adapters::bigquery::tests::helpers::{block_on, swapped_policy};
use crate::adapters::bigquery::tests::test_types::{RelayoutIamTestCase, RelayoutRenameTestCase};

#[test]
fn given_a_table_with_iam_bindings_when_a_reload_lays_it_out_anew_then_the_recreated_table_keeps_them()
-> Result<(), String> {
    let viewer =
        json!([{"role": "roles/bigquery.dataViewer", "members": ["group:bi@example.com"]}]);
    let test_cases = [
        RelayoutIamTestCase {
            description: "a relayout reads the policy and checks it may set it before the rename, then sets it on the new table before the kept one is dropped",
            bindings: Some(viewer.clone()),
            relayout: true,
            denies_set: false,
            expected_error: "",
            expected_bindings: viewer.clone(),
            expected_rows: 2,
            expected_calls: &[
                "getIamPolicy raw.orders after 0 statements",
                "testIamPermissions raw.orders after 0 statements",
                "setIamPolicy raw.orders after 2 statements",
            ],
        },
        RelayoutIamTestCase {
            description: "an identity that can't set the policy fails before the rename, and the table keeps its rows and bindings",
            bindings: Some(viewer.clone()),
            relayout: true,
            denies_set: true,
            expected_error: "raw.orders has IAM bindings, which recreating it to lay it out anew would drop, and this connection lacks bigquery.tables.setIamPolicy",
            expected_bindings: viewer.clone(),
            expected_rows: 1,
            expected_calls: &[
                "getIamPolicy raw.orders after 0 statements",
                "testIamPermissions raw.orders after 0 statements",
            ],
        },
        RelayoutIamTestCase {
            description: "a relayout of a table without bindings neither checks nor sets a policy, even for an identity that can't set one",
            bindings: None,
            relayout: true,
            denies_set: true,
            expected_error: "",
            expected_bindings: serde_json::Value::Null,
            expected_rows: 2,
            expected_calls: &["getIamPolicy raw.orders after 0 statements"],
        },
        RelayoutIamTestCase {
            description: "a plain swap replaces the table in place, which keeps its bindings, so it makes no IAM call",
            bindings: Some(viewer.clone()),
            relayout: false,
            denies_set: true,
            expected_error: "",
            expected_bindings: viewer,
            expected_rows: 2,
            expected_calls: &[],
        },
    ];

    for test_case in test_cases {
        let (error, bindings, rows, calls) = block_on(swapped_policy(
            test_case.bindings,
            (test_case.relayout, test_case.denies_set),
        ))?;

        assert_eq!(
            error.is_empty(),
            test_case.expected_error.is_empty(),
            "{}: {error}",
            test_case.description
        );
        assert!(
            error.contains(test_case.expected_error),
            "{}: {error}",
            test_case.description
        );
        assert_eq!(
            bindings, test_case.expected_bindings,
            "{}",
            test_case.description
        );
        assert_eq!(rows, test_case.expected_rows, "{}", test_case.description);
        assert_eq!(calls, test_case.expected_calls, "{}", test_case.description);
    }
    Ok(())
}

#[test]
fn given_a_statement_when_reading_a_relayout_rename_then_only_the_rename_render_swap_writes_names_its_table()
 {
    let test_cases = [
        RelayoutRenameTestCase {
            description: "a relayout's rename names its project, dataset and table",
            statement: "ALTER TABLE `my-project`.`raw`.`orders` RENAME TO `orders__sqlload_relayout`",
            expected_table: Some(["my-project", "raw", "orders"]),
        },
        RelayoutRenameTestCase {
            description: "a domain-scoped project, whose name holds a dot, stays one part",
            statement: "ALTER TABLE `example.com:shop`.`raw`.`orders` RENAME TO `orders__sqlload_relayout`",
            expected_table: Some(["example.com:shop", "raw", "orders"]),
        },
        RelayoutRenameTestCase {
            description: "a target without a database names no project, so the rename's table takes the destination's",
            statement: "ALTER TABLE `raw`.`orders` RENAME TO `orders__sqlload_relayout`",
            expected_table: Some(["dest-project", "raw", "orders"]),
        },
        RelayoutRenameTestCase {
            description: "a rename to another name isn't a relayout",
            statement: "ALTER TABLE `p`.`raw`.`orders` RENAME TO `orders_old`",
            expected_table: None,
        },
        RelayoutRenameTestCase {
            description: "another ALTER isn't a relayout",
            statement: "ALTER TABLE `p`.`raw`.`orders` ADD COLUMN `x` INT64",
            expected_table: None,
        },
        RelayoutRenameTestCase {
            description: "the relayout's CREATE isn't its rename",
            statement: "CREATE TABLE `p`.`raw`.`orders` LIKE `p`.`raw`.`b`",
            expected_table: None,
        },
    ];

    for test_case in test_cases {
        let table = relayout_rename(test_case.statement, "dest-project");

        assert_eq!(
            table,
            test_case
                .expected_table
                .map(|parts| parts.map(str::to_owned)),
            "{}",
            test_case.description
        );
    }
}
