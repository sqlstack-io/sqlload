use crate::project::main::databricks_warehouse_id::databricks_warehouse_id;
use crate::project::tests::test_types::DatabricksWarehouseIdTestCase;

#[test]
fn given_a_databricks_http_path_when_reading_its_warehouse_then_only_a_sql_warehouses_path_names_one()
 {
    let test_cases = [
        DatabricksWarehouseIdTestCase {
            description: "a SQL warehouse's path, as its connection details show it",
            http_path: "/sql/1.0/warehouses/abc123",
            expected: Ok("abc123"),
        },
        DatabricksWarehouseIdTestCase {
            description: "the older endpoints path, without its leading slash and with a trailing one",
            http_path: "sql/1.0/endpoints/abc123/",
            expected: Ok("abc123"),
        },
        DatabricksWarehouseIdTestCase {
            description: "a cluster's path names no SQL warehouse",
            http_path: "/sql/protocolv1/o/123/0123-456789-abcdef",
            expected: Err("is not a SQL warehouse's"),
        },
        DatabricksWarehouseIdTestCase {
            description: "a warehouse path without an ID",
            http_path: "/sql/1.0/warehouses/",
            expected: Err("is not a SQL warehouse's"),
        },
    ];
    for test_case in test_cases {
        let found = databricks_warehouse_id(test_case.http_path);
        match test_case.expected {
            Ok(id) => assert_eq!(found, Ok(id), "{}", test_case.description),
            Err(text) => assert!(
                found.as_ref().is_err_and(|problem| problem.contains(text)),
                "{}: {found:?}",
                test_case.description
            ),
        }
    }
}
