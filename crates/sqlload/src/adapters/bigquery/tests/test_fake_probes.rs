use crate::adapters::bigquery::tests::helpers::{
    block_on, cursor_probe, fake_answer, probed_project, rows_probe,
};
use crate::adapters::bigquery::tests::test_types::FakeProbeTestCase;
use crate::column_types::models::ColumnType;

/// What the probes' reads of a table partitioned by `day` with `require_partition_filter` filter on.
const DAY_FILTER: &str = " WHERE (`day` IS NOT NULL OR `day` IS NULL)";

#[test]
fn given_tables_that_require_a_partition_filter_when_the_adapters_probes_reach_the_fake_bigquery_then_every_read_must_filter_and_they_answer_rows_and_cursor()
-> Result<(), String> {
    let probe = cursor_probe("orders", "day", &ColumnType::Date);
    let test_cases = [
        FakeProbeTestCase {
            description: "the cursor probe on a DATE answers that rows exist and the latest day, not the first or last placed",
            statement: probe.clone(),
            expected_answer: Some("1,2026-01-10"),
        },
        FakeProbeTestCase {
            description: "an INT64 cursor's maximum is by value: 10, not 9",
            statement: cursor_probe("orders", "id", &ColumnType::Int),
            expected_answer: Some("1,10"),
        },
        FakeProbeTestCase {
            description: "a TIMESTAMP cursor's maximum is its UNIX_MICROS",
            statement: cursor_probe("orders", "loaded_at", &ColumnType::TimestampTz),
            expected_answer: Some("1,1767312000000000"),
        },
        FakeProbeTestCase {
            description: "rows whose cursor is all NULL answer rows and no maximum",
            statement: cursor_probe("blank", "day", &ColumnType::Date),
            expected_answer: Some("1"),
        },
        FakeProbeTestCase {
            description: "an empty table answers no rows and no maximum",
            statement: cursor_probe("empty", "day", &ColumnType::Date),
            expected_answer: Some("0"),
        },
        FakeProbeTestCase {
            description: "the cursor probe is refused when its second read, the maximum, doesn't filter on day",
            statement: probe.replace(
                &format!("{DAY_FILTER}) AS `__sqlload_maximal`"),
                ") AS `__sqlload_maximal`",
            ),
            expected_answer: None,
        },
        FakeProbeTestCase {
            description: "the cursor probe is refused when its row check doesn't filter on day, though its maximum does",
            statement: probe.replace(&format!("{DAY_FILTER} LIMIT 1"), " LIMIT 1"),
            expected_answer: None,
        },
        FakeProbeTestCase {
            description: "the row check alone, as a load sends it for a table without its cursor column, answers that rows exist",
            statement: rows_probe(),
            expected_answer: Some("1"),
        },
        FakeProbeTestCase {
            description: "the row check alone is refused without the filter",
            statement: rows_probe().replace(DAY_FILTER, ""),
            expected_answer: None,
        },
        FakeProbeTestCase {
            description: "a read in a subquery is refused without its own filter, though the joined reads before it filter on day",
            statement: "SELECT COUNT(*) FROM `raw`.`blank` AS a JOIN `raw`.`orders` AS b ON a.`day` = b.`day` WHERE a.`day` IS NOT NULL AND b.`id` IN (SELECT `id` FROM `raw`.`orders`)".to_owned(),
            expected_answer: None,
        },
    ];
    block_on(async {
        let (_fake, client) = probed_project().await?;
        for test_case in &test_cases {
            let answered = fake_answer(&client, &test_case.statement).await;
            assert_eq!(
                (
                    answered.as_deref().ok(),
                    answered.as_ref().err().is_some_and(|error| error.contains(
                        "without a filter over column(s) 'day' that can be used for partition elimination"
                    )),
                ),
                (test_case.expected_answer, test_case.expected_answer.is_none()),
                "{}: the answer, and whether BigQuery refused it for lacking the partition filter ({answered:?}, to {})",
                test_case.description,
                test_case.statement
            );
        }
        Ok(())
    })
}
