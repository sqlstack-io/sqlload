//! A query on Databricks, against the fake Databricks workspace: the read-only check, `DESCRIBE QUERY` for the columns, the statement run with its result as Arrow files behind links, parameters as named markers, and a cancel on the warehouse when the query stops.

use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use serde_json::json;
use sqlload::query::errors::QueryError;
use sqlload::query::main::describe_table::describe_table;
use sqlload::query::main::list_schemas::list_schemas;
use sqlload::query::main::list_tables::list_tables;
use sqlload::query::main::query::query;
use sqlload::query::models::{CancelHandle, Param, QueryOptions, TableKind};

use crate::helpers::{
    databricks_answering, databricks_kinds, one_batch, one_column, rows, run, run_async,
};
use crate::test_types::{
    DatabricksCatalogTestCase, DatabricksReadTestCase, DatabricksStopTestCase,
    DatabricksTypesTestCase,
};

const ORDERS_ASKED: &str = "SELECT order_id FROM shop.orders WHERE customer_id = $1";
const ORDERS_SENT: &str = "SELECT order_id FROM shop.orders WHERE customer_id = :p1";

#[test]
fn given_a_statement_when_querying_databricks_then_a_select_streams_through_links_and_a_write_or_mixed_interval_is_refused_before_it_runs()
-> Result<(), String> {
    let orders = one_column("order_id", Arc::new(Int64Array::from(vec![10, 11])))?;
    let time = one_column("t", Arc::new(StringArray::from(vec!["12:34:56.000000"])))?;
    let test_cases = [
        DatabricksReadTestCase {
            description: "a SELECT binds $1 as :p1, is described, then runs with its result behind links",
            sql: ORDERS_ASKED,
            params: vec![Param::Int64(1)],
            answers: vec![(ORDERS_SENT, vec![("order_id", "BIGINT")], vec![orders])],
            expected_rows: Ok(vec![vec!["10".to_owned()], vec!["11".to_owned()]]),
            expected_statements: vec![
                "DESCRIBE QUERY SELECT order_id FROM shop.orders WHERE customer_id = :p1",
                ORDERS_SENT,
            ],
            expected_dispositions: vec!["INLINE", "INLINE", "EXTERNAL_LINKS"],
            expected_parameters: json!([{ "name": "p1", "type": "BIGINT", "value": "1" }]),
        },
        DatabricksReadTestCase {
            description: "a time binds as STRING, as Databricks has no TIME",
            sql: "SELECT $1 AS t",
            params: vec![Param::Time(
                chrono::NaiveTime::from_hms_opt(12, 34, 56).ok_or("time")?,
            )],
            answers: vec![("SELECT :p1 AS t", vec![("t", "STRING")], vec![time])],
            expected_rows: Ok(vec![vec!["12:34:56.000000".to_owned()]]),
            expected_statements: vec!["DESCRIBE QUERY SELECT :p1 AS t", "SELECT :p1 AS t"],
            expected_dispositions: vec!["INLINE", "INLINE", "EXTERNAL_LINKS"],
            expected_parameters: json!([{ "name": "p1", "type": "STRING", "value": "12:34:56.000000" }]),
        },
        DatabricksReadTestCase {
            description: "an INSERT is refused before anything is sent",
            sql: "INSERT INTO shop.orders VALUES (1)",
            params: Vec::new(),
            answers: Vec::new(),
            expected_rows: Err(QueryError::ReadOnly(
                "a Databricks query starts with SELECT, WITH, VALUES, TABLE or FROM".to_owned(),
            )),
            expected_statements: Vec::new(),
            expected_dispositions: vec!["INLINE"],
            expected_parameters: serde_json::Value::Null,
        },
        DatabricksReadTestCase {
            description: "an interval with months and days is refused before anything is sent",
            sql: "SELECT $1 AS i",
            params: vec![Param::Interval {
                months: 1,
                days: 2,
                microseconds: 0,
            }],
            answers: Vec::new(),
            expected_rows: Err(QueryError::Sql {
                message: "a Databricks interval holds months or days and time, not both; bind them as two parameters".to_owned(),
                code: None,
            }),
            expected_statements: Vec::new(),
            expected_dispositions: vec!["INLINE"],
            expected_parameters: serde_json::Value::Null,
        },
    ];
    for test_case in test_cases {
        run_async(async {
            let (fake, warehouse) = databricks_answering(test_case.answers, &[], "Etc/UTC").await?;
            let answer = run(
                &warehouse,
                test_case.sql,
                &test_case.params,
                QueryOptions::default(),
            )
            .await
            .map(|(_, batches)| rows(&batches));
            let state = fake.state.lock();
            let requests = state.requests.clone();
            let outcome = (
                answer,
                state.statements[1..].to_vec(),
                requests
                    .iter()
                    .map(|request| {
                        request["disposition"]
                            .as_str()
                            .unwrap_or_default()
                            .to_owned()
                    })
                    .collect::<Vec<String>>(),
                requests[requests.len() - 1]["parameters"].clone(),
            );
            assert_eq!(
                outcome,
                (
                    test_case.expected_rows,
                    test_case
                        .expected_statements
                        .iter()
                        .map(|statement| (*statement).to_owned())
                        .collect::<Vec<String>>(),
                    test_case
                        .expected_dispositions
                        .iter()
                        .map(|disposition| (*disposition).to_owned())
                        .collect::<Vec<String>>(),
                    test_case.expected_parameters,
                ),
                "{}",
                test_case.description
            );
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn given_a_statement_still_running_when_the_databricks_query_stops_then_it_ends_with_the_stops_error_and_the_statement_is_cancelled()
-> Result<(), String> {
    let test_cases = [
        DatabricksStopTestCase {
            description: "a cancel through the handle",
            deadline: Duration::from_secs(60),
            cancel_after: Duration::from_millis(300),
            expected_error: Some(QueryError::Cancelled),
            expected_cancelled: 1,
        },
        DatabricksStopTestCase {
            description: "the deadline",
            deadline: Duration::from_millis(300),
            cancel_after: Duration::from_secs(60),
            expected_error: Some(QueryError::DeadlineExceeded),
            expected_cancelled: 1,
        },
    ];
    for test_case in test_cases {
        run_async(async {
            let orders = one_column("order_id", Arc::new(Int64Array::from(vec![10])))?;
            let (fake, warehouse) = databricks_answering(
                vec![(ORDERS_SENT, vec![("order_id", "BIGINT")], vec![orders])],
                &[ORDERS_SENT],
                "Etc/UTC",
            )
            .await?;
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
                (answer.err(), fake.state.lock().cancelled.len()),
                (test_case.expected_error, test_case.expected_cancelled),
                "{}",
                test_case.description
            );
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn given_what_databricks_sends_when_querying_then_each_column_streams_as_its_planned_exact_type()
-> Result<(), String> {
    let (sent, expected) = databricks_kinds()?;
    let empty = RecordBatch::new_empty(Arc::new(Schema::new(vec![Field::new(
        "i",
        DataType::Int32,
        true,
    )])));
    let test_cases = [
        DatabricksTypesTestCase {
            description: "exact types in the session's zone, and a geometry cast to its text in the statement",
            described: vec![
                ("i", "INT"),
                ("d", "DECIMAL(18,2)"),
                ("ts", "TIMESTAMP"),
                ("dt", "INTERVAL DAY TO SECOND"),
                ("arr", "ARRAY<INT>"),
                ("g", "GEOMETRY(4326)"),
            ],
            sent,
            expected_statement: "SELECT q.c0 AS `i`, q.c1 AS `d`, q.c2 AS `ts`, q.c3 AS `dt`, q.c4 AS `arr`, CAST(q.c5 AS STRING) AS `g` FROM (SELECT * FROM shop.kinds\n) AS q(c0, c1, c2, c3, c4, c5)",
            expected_batch: expected,
        },
        DatabricksTypesTestCase {
            description: "a result with no files streams one empty batch in the planned schema",
            described: vec![("i", "INT")],
            sent: Vec::new(),
            expected_statement: "SELECT * FROM shop.kinds",
            expected_batch: empty,
        },
    ];
    for test_case in test_cases {
        run_async(async {
            let described = test_case.described.clone();
            let (fake, warehouse) = databricks_answering(
                vec![
                    (
                        "SELECT * FROM shop.kinds",
                        described.clone(),
                        test_case.sent.clone(),
                    ),
                    (test_case.expected_statement, described, test_case.sent),
                ],
                &[],
                "Europe/Paris",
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
            let last = fake.state.lock().statements.last().cloned();
            assert_eq!(
                (streamed, last),
                (
                    Ok(test_case.expected_batch),
                    Some(test_case.expected_statement.to_owned())
                ),
                "{}",
                test_case.description
            );
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn given_a_workspace_catalog_when_listed_and_described_then_it_matches_the_query_types()
-> Result<(), String> {
    let test_cases = [DatabricksCatalogTestCase {
        description: "the catalog's schemas and tables, and a table described with the columns its SELECT * streams",
        expected_schema: "shop",
        expected_tables: vec![
            ("customers", TableKind::Table),
            ("kinds", TableKind::Table),
            ("orders", TableKind::Table),
        ],
        expected_columns: vec!["i", "ts"],
    }];
    run_async(async {
        let kinds = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("i", DataType::Int32, true),
                Field::new(
                    "ts",
                    DataType::Timestamp(
                        arrow_schema::TimeUnit::Microsecond,
                        Some("Etc/UTC".into()),
                    ),
                    true,
                ),
            ])),
            vec![
                Arc::new(arrow_array::Int32Array::from(vec![Some(1), None])),
                Arc::new(
                    arrow_array::TimestampMicrosecondArray::from(vec![Some(0), None])
                        .with_timezone("Etc/UTC"),
                ),
            ],
        )
        .map_err(|error| error.to_string())?;
        let described = vec![("i", "INT"), ("ts", "TIMESTAMP")];
        let (fake, warehouse) = databricks_answering(
            vec![
                ("SELECT * FROM shop.kinds", described.clone(), vec![kinds]),
                ("SELECT * FROM `main`.`shop`.`kinds`", described, Vec::new()),
            ],
            &[],
            "Europe/Paris",
        )
        .await?;
        for table in ["customers", "kinds", "orders"] {
            fake.place_table(&format!("shop.{table}"), &[], Vec::new());
        }
        for test_case in &test_cases {
            let schemas = list_schemas(&warehouse.connection)
                .await
                .map_err(|error| error.to_string())?;
            assert!(
                schemas
                    .iter()
                    .any(|schema| schema.name == test_case.expected_schema),
                "{}: {schemas:?}",
                test_case.description
            );
            let tables = list_tables(&warehouse.connection, test_case.expected_schema)
                .await
                .map_err(|error| error.to_string())?;
            let listed: Vec<(&str, TableKind)> = tables
                .iter()
                .map(|table| (table.name.as_str(), table.kind))
                .collect();
            assert_eq!(
                listed, test_case.expected_tables,
                "{}",
                test_case.description
            );
            let description =
                describe_table(&warehouse.connection, test_case.expected_schema, "kinds")
                    .await
                    .map_err(|error| error.to_string())?;
            let names: Vec<&str> = description
                .columns
                .iter()
                .map(|field| field.name().as_str())
                .collect();
            assert_eq!(
                names, test_case.expected_columns,
                "{}",
                test_case.description
            );
            let (schema, _) = run(
                &warehouse,
                "SELECT * FROM shop.kinds",
                &[],
                QueryOptions::default(),
            )
            .await
            .map_err(|error| error.to_string())?;
            let queried: Vec<Field> = schema
                .fields()
                .iter()
                .map(|field| field.as_ref().clone())
                .collect();
            assert_eq!(description.columns, queried, "{}", test_case.description);
        }
        Ok(())
    })
}
