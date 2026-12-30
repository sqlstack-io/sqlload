use crate::row_batches::_helpers::json_seed::raw_cell;
use crate::row_batches::_helpers::nonfinite_tokens::{first_nonfinite, masked};
use crate::row_batches::tests::test_types::{NonFiniteTokensTestCase, RawCellTestCase};

#[test]
fn given_json_text_holding_snowflake_tokens_when_masking_then_only_values_are_masked_and_every_offset_stays()
 {
    let test_cases = [
        NonFiniteTokensTestCase {
            description: "each token where a value starts becomes a number of its length",
            text: "[1.5,NaN,Infinity,-Infinity]",
            expected_masked: "[1.5,0e0,0e000000,-0e000000]",
            expected_first: Some("NaN"),
        },
        NonFiniteTokensTestCase {
            description: "tokens in strings, keys and after escaped quotes stay text",
            text: r#"{"NaN":"Infinity","a\"NaN":-Infinity}"#,
            expected_masked: r#"{"NaN":"Infinity","a\"NaN":-0e000000}"#,
            expected_first: Some("-inf"),
        },
        NonFiniteTokensTestCase {
            description: "a token where no value starts stays, so the text still fails as JSON",
            text: "[1NaN, NaN]",
            expected_masked: "[1NaN, 0e0]",
            expected_first: Some("NaN"),
        },
        NonFiniteTokensTestCase {
            description: "text without tokens is left alone, whitespace and numbers such as 1e400 included",
            text: "{ \"x\" : [ 1e400 , \"NaN\" ] }",
            expected_masked: "{ \"x\" : [ 1e400 , \"NaN\" ] }",
            expected_first: None,
        },
    ];
    for test_case in test_cases {
        let found = masked(test_case.text);
        assert_eq!(
            (
                found.as_ref(),
                found.len(),
                first_nonfinite(test_case.text).map(|value| match (value.is_nan(), value > 0.0) {
                    (true, _) => "NaN",
                    (false, true) => "inf",
                    (false, false) => "-inf",
                })
            ),
            (
                test_case.expected_masked,
                test_case.text.len(),
                test_case.expected_first
            ),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_whole_scalar_token_when_reading_its_cell_then_it_is_a_float_and_a_quoted_one_text() {
    let test_cases = [
        RawCellTestCase {
            description: "NaN is a float",
            text: "NaN",
            expected_cell: "Ok(Float(NaN))",
        },
        RawCellTestCase {
            description: "Infinity is a float",
            text: "Infinity",
            expected_cell: "Ok(Float(inf))",
        },
        RawCellTestCase {
            description: "-Infinity is a float",
            text: "-Infinity",
            expected_cell: "Ok(Float(-inf))",
        },
        RawCellTestCase {
            description: "a quoted token is text",
            text: "\"NaN\"",
            expected_cell: "Ok(Text(\"NaN\"))",
        },
        RawCellTestCase {
            description: "a number beyond a double stays a number's text",
            text: "1e400",
            expected_cell: "Ok(Number(\"1e400\"))",
        },
        RawCellTestCase {
            description: "a negative integer stays an integer",
            text: "-1",
            expected_cell: "Ok(Int(-1))",
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            format!(
                "{:?}",
                raw_cell(test_case.text).map_err(|error| error.to_string())
            ),
            test_case.expected_cell,
            "{}",
            test_case.description
        );
    }
}
