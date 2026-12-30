use crate::row_batches::main::normalise_batch::normalise_batch;
use crate::row_batches::models::NonFinite;
use crate::row_batches::tests::helpers::{
    all_null, infinite_record, nan_list, nested, render, widths,
};
use crate::row_batches::tests::test_types::{NonFiniteJsonTestCase, NormaliseBatchTestCase};

#[test]
fn given_arrow_batches_when_normalising_then_types_match_inferred_rows_and_nested_is_json() {
    let test_cases = [
        NormaliseBatchTestCase {
            description: "narrow ints and floats widen to 64 bits, large strings are strings, timestamps are UTC microseconds, u64 beyond i64 is text",
            batch: widths,
            expected_batch: "i:Int64,f:Float64,s:Utf8,u:Int64,big:Utf8,t:Timestamp(µs, \"UTC\") / 1|0.5|a|1|1|2023-11-14T22:13:20.123456Z; NULL|1.25|b|2|18446744073709551615|1970-01-01T00:00:00Z",
        },
        NormaliseBatchTestCase {
            description: "lists and structs become JSON text in field order; a null row is NULL",
            batch: nested,
            expected_batch: "l:Utf8(json),r:Utf8(json) / [1,2]|{\"k\":\"x\\\"y\"}; NULL|{\"k\":null}",
        },
        NormaliseBatchTestCase {
            description: "a null column stays null until the schema settles",
            batch: all_null,
            expected_batch: "n:Null / NULL; NULL",
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            normalise_batch(&(test_case.batch)(), (&[], NonFinite::Refuse, 0))
                .map(|batch| render(&batch)),
            Ok(test_case.expected_batch.to_owned()),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_nan_or_infinity_inside_a_nested_value_when_normalising_then_on_nonfinite_decides_and_the_default_fails()
 {
    let test_cases = [
        NonFiniteJsonTestCase {
            description: "a NaN in a list fails by default, naming the column, its row and the list pin",
            batch: nan_list,
            nonfinite: NonFinite::Refuse,
            expected_batch: Err(
                "column l: row 2 of a batch holds NaN inside a nested value, which json can't hold; pin l as array(float) when it is a list of numbers, or set on_nonfinite = \"null\" to load NaN and infinities as NULL",
            ),
        },
        NonFiniteJsonTestCase {
            description: "an infinite 32-bit float in a struct fails by default, with the float pin",
            batch: infinite_record,
            nonfinite: NonFinite::Refuse,
            expected_batch: Err(
                "column r: row 2 of a batch holds -inf inside a nested value, which json can't hold; pin r as float, or set on_nonfinite = \"null\" to load NaN and infinities as NULL",
            ),
        },
        NonFiniteJsonTestCase {
            description: "on_nonfinite = \"null\" loads the NaN as null and keeps the other elements",
            batch: nan_list,
            nonfinite: NonFinite::Null,
            expected_batch: Ok("l:Utf8(json) / [1.5]; [1.5,null]"),
        },
        NonFiniteJsonTestCase {
            description: "a destination that keeps them writes Snowflake's own tokens",
            batch: infinite_record,
            nonfinite: NonFinite::Keep,
            expected_batch: Ok("r:Utf8(json) / {\"x\":1.0}; {\"x\":-Infinity}"),
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            normalise_batch(&(test_case.batch)(), (&[], test_case.nonfinite, 0))
                .map(|batch| render(&batch)),
            test_case
                .expected_batch
                .map(str::to_owned)
                .map_err(str::to_owned),
            "{}",
            test_case.description
        );
    }
}
