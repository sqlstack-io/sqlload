use crate::adapters::snowflake::tests::helpers::staged_float_lists;
use crate::adapters::snowflake::tests::test_types::ListsAsJsonTestCase;

#[test]
fn given_float_arrays_when_staging_for_snowflake_then_every_value_is_json_parse_json_reads_back_exactly()
 {
    let test_cases = [
        ListsAsJsonTestCase {
            description: "finite floats, NULL elements, empty and NULL arrays load as JSON text",
            rows: vec![Some(vec![Some(1.5), None]), Some(vec![]), None],
            element: arrow_schema::DataType::Float64,
            expected_text: "[1.5,null]|[]|null",
        },
        ListsAsJsonTestCase {
            description: "NaN and infinities are Snowflake's tokens beside NULL elements and lists, never null",
            rows: vec![
                Some(vec![Some(f64::NAN), None, Some(f64::INFINITY)]),
                None,
                Some(vec![Some(f64::NEG_INFINITY), Some(0.1)]),
            ],
            element: arrow_schema::DataType::Float64,
            expected_text: "[NaN,null,Infinity]|null|[-Infinity,0.1]",
        },
        ListsAsJsonTestCase {
            description: "64-bit extremes keep every digit",
            rows: vec![Some(vec![Some(f64::MAX), Some(5e-324), Some(-0.0)])],
            element: arrow_schema::DataType::Float64,
            expected_text: "[1.7976931348623157e+308,5e-324,-0.0]",
        },
        ListsAsJsonTestCase {
            description: "32-bit floats are widened as a float column widens them, with the same tokens and NULLs",
            rows: vec![
                Some(vec![
                    Some(0.1),
                    Some(f64::NAN),
                    None,
                    Some(f64::NEG_INFINITY),
                ]),
                None,
                Some(vec![Some(f64::INFINITY), Some(3.4028234663852886e38)]),
            ],
            element: arrow_schema::DataType::Float32,
            expected_text: "[0.10000000149011612,NaN,null,-Infinity]|null|[Infinity,3.4028234663852886e+38]",
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            staged_float_lists(test_case.rows, test_case.element),
            Ok(test_case.expected_text.to_owned()),
            "{}",
            test_case.description
        );
    }
}
