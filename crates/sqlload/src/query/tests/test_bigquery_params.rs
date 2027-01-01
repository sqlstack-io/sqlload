//! Each parameter as BigQuery reads it: its type and its value's text.

use crate::query::_helpers::bigquery::params::query_config;
use crate::query::models::Param;
use crate::query::tests::test_types::BigQueryParamTestCase;

#[test]
fn given_parameters_when_binding_them_on_bigquery_then_each_gets_the_type_and_text_bigquery_reads()
{
    let test_cases = [
        BigQueryParamTestCase {
            description: "NULL binds as a STRING with no value",
            param: Param::Null,
            expected_type: "STRING",
            expected_value: None,
        },
        BigQueryParamTestCase {
            description: "an infinity binds by name",
            param: Param::Float64(f64::NEG_INFINITY),
            expected_type: "FLOAT64",
            expected_value: Some("-Infinity"),
        },
        BigQueryParamTestCase {
            description: "29 integer and 9 fraction digits fit NUMERIC",
            param: Param::Decimal("-12345678901234567890123456789.123456789".to_owned()),
            expected_type: "NUMERIC",
            expected_value: Some("-12345678901234567890123456789.123456789"),
        },
        BigQueryParamTestCase {
            description: "a tenth fraction digit needs BIGNUMERIC",
            param: Param::Decimal("1.0123456789".to_owned()),
            expected_type: "BIGNUMERIC",
            expected_value: Some("1.0123456789"),
        },
        BigQueryParamTestCase {
            description: "a thirtieth integer digit needs BIGNUMERIC",
            param: Param::Decimal("123456789012345678901234567890".to_owned()),
            expected_type: "BIGNUMERIC",
            expected_value: Some("123456789012345678901234567890"),
        },
        BigQueryParamTestCase {
            description: "leading and trailing zeros don't count toward NUMERIC's digits",
            param: Param::Decimal("0001.5000000000".to_owned()),
            expected_type: "NUMERIC",
            expected_value: Some("0001.5000000000"),
        },
        BigQueryParamTestCase {
            description: "bytes bind as base64",
            param: Param::Bytes(vec![1, 2, 255]),
            expected_type: "BYTES",
            expected_value: Some("AQL/"),
        },
        BigQueryParamTestCase {
            description: "each part of an interval carries its own sign",
            param: Param::Interval {
                months: -14,
                days: 3,
                microseconds: -3_723_000_005,
            },
            expected_type: "INTERVAL",
            expected_value: Some("-1-2 3 -1:2:3.000005"),
        },
        BigQueryParamTestCase {
            description: "an interval of days alone",
            param: Param::Interval {
                months: 0,
                days: -1,
                microseconds: 0,
            },
            expected_type: "INTERVAL",
            expected_value: Some("0-0 -1 0:0:0.000000"),
        },
    ];
    for test_case in test_cases {
        let query = query_config("SELECT $1", std::slice::from_ref(&test_case.param));
        assert_eq!(query["query"], "SELECT @p1", "{}", test_case.description);
        let sent = &query["queryParameters"][0];
        assert_eq!(sent["name"], "p1", "{}", test_case.description);
        assert_eq!(
            sent["parameterType"]["type"], test_case.expected_type,
            "{}",
            test_case.description
        );
        assert_eq!(
            sent["parameterValue"]["value"].as_str(),
            test_case.expected_value,
            "{}",
            test_case.description
        );
    }
}
