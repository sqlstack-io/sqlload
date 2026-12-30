use crate::row_batches::models::FlattenObjects;
use crate::row_batches::models::NonFinite;
use crate::row_batches::tests::helpers::{flattened, flattened_maps, paths};
use crate::row_batches::tests::test_types::{FlattenBatchTestCase, FlattenMapTestCase};

#[test]
fn given_listed_top_level_objects_when_flattening_then_one_level_becomes_typed_columns_and_the_rest_stays_json()
 {
    let test_cases = [
        FlattenBatchTestCase {
            description: "the ticket's example: a listed object expands one level where it stands, nested values and unlisted maps stay JSON",
            rows: "{\"order_id\":7,\"customer\":{\"country\":\"GB\",\"address\":{\"city\":\"Leeds\"}},\"line_totals\":{\"sku-14\":12.5}}\n",
            flatten: || paths(&["customer"]),
            keep: &[],
            pinned: &[],
            excluded: &[],
            max_depth: 1000,
            expected_batch: Ok(
                "order_id:Int64,customer__country:Utf8,customer__address:Utf8(json),line_totals:Utf8(json) / 7|GB|{\"city\":\"Leeds\"}|{\"sku-14\":12.5}",
            ),
        },
        FlattenBatchTestCase {
            description: "keys are typed across rows; a NULL, missing or empty object and a missing key are NULL; a key only later rows have is added",
            rows: "{\"id\":1,\"c\":{\"n\":1,\"ok\":true}}\n{\"id\":2,\"c\":null}\n{\"id\":3}\n{\"id\":4,\"c\":{}}\n{\"id\":5,\"c\":{\"n\":2.5,\"tier\":\"gold\"}}\n",
            flatten: || paths(&["c"]),
            keep: &[],
            pinned: &[],
            excluded: &[],
            max_depth: 1000,
            expected_batch: Ok(
                "id:Int64,c__n:Float64,c__ok:Boolean,c__tier:Utf8 / 1|1.0|true|NULL; 2|NULL|NULL|NULL; 3|NULL|NULL|NULL; 4|NULL|NULL|NULL; 5|2.5|NULL|gold",
            ),
        },
        FlattenBatchTestCase {
            description: "a listed object that only ever held NULL adds no columns",
            rows: "{\"id\":1,\"c\":null}\n",
            flatten: || paths(&["c"]),
            keep: &[],
            pinned: &[],
            excluded: &[],
            max_depth: 1000,
            expected_batch: Ok("id:Int64 / 1"),
        },
        FlattenBatchTestCase {
            description: "a listed name the data does not have changes nothing",
            rows: "{\"id\":1}\n",
            flatten: || paths(&["c"]),
            keep: &[],
            pinned: &[],
            excluded: &[],
            max_depth: 1000,
            expected_batch: Ok("id:Int64 / 1"),
        },
        FlattenBatchTestCase {
            description: "a list where an object was listed fails with the column, the row and the shape",
            rows: "{\"c\":{\"a\":1}}\n{\"c\":[1,2]}\n",
            flatten: || paths(&["c"]),
            keep: &[],
            pinned: &[],
            excluded: &[],
            max_depth: 1000,
            expected_batch: Err("flatten c: row 2 of a batch holds a list, not an object"),
        },
        FlattenBatchTestCase {
            description: "a scalar column where an object was listed fails",
            rows: "{\"c\":\"GB\"}\n",
            flatten: || paths(&["c"]),
            keep: &[],
            pinned: &[],
            excluded: &[],
            max_depth: 1000,
            expected_batch: Err("flatten c: row 1 of a batch holds a text value, not an object"),
        },
        FlattenBatchTestCase {
            description: "objects mixed with a scalar name the scalar's row",
            rows: "{\"c\":{\"a\":1}}\n{\"c\":\"GB\"}\n",
            flatten: || paths(&["c"]),
            keep: &[],
            pinned: &[],
            excluded: &[],
            max_depth: 1000,
            expected_batch: Err(
                "flatten c: row 2 of a batch holds a scalar (other rows hold objects), not an object",
            ),
        },
        FlattenBatchTestCase {
            description: "a number where an object was listed fails in words",
            rows: "{\"c\":5}\n",
            flatten: || paths(&["c"]),
            keep: &[],
            pinned: &[],
            excluded: &[],
            max_depth: 1000,
            expected_batch: Err("flatten c: row 1 of a batch holds a number, not an object"),
        },
        FlattenBatchTestCase {
            description: "a flattened name that is already a field fails",
            rows: "{\"c__a\":0,\"c\":{\"a\":1}}\n",
            flatten: || paths(&["c"]),
            keep: &[],
            pinned: &[],
            excluded: &[],
            max_depth: 1000,
            expected_batch: Err(
                "flatten c: the key a gives column c__a, which the data already has",
            ),
        },
        FlattenBatchTestCase {
            description: "two listed objects giving the same name fail",
            rows: "{\"a\":{\"_b\":1},\"a_\":{\"b\":2}}\n",
            flatten: || paths(&["a", "a_"]),
            keep: &[],
            pinned: &[],
            excluded: &[],
            max_depth: 1000,
            expected_batch: Err(
                "flatten a_: the key b gives column a___b, which flattening a also gives",
            ),
        },
    ];
    for test_case in test_cases {
        let result = flattened(&test_case);
        assert_eq!(
            result
                .as_ref()
                .map(String::as_str)
                .map_err(|error| error.split(';').next().unwrap_or_default()),
            test_case.expected_batch,
            "{}: {result:?}",
            test_case.description
        );
    }
}

#[test]
fn given_dotted_paths_or_all_when_flattening_then_objects_flatten_at_every_level_asked_and_a_json_pin_keeps_one_whole()
 {
    let test_cases = [
        FlattenBatchTestCase {
            description: "a dotted path two levels deep flattens the object inside its flattened parent",
            rows: "{\"id\":1,\"customer\":{\"name\":\"Ann\",\"address\":{\"city\":\"Oslo\",\"geo\":{\"lat\":1}}}}\n",
            flatten: || paths(&["customer", "customer.address"]),
            keep: &[],
            pinned: &[],
            excluded: &[],
            max_depth: 1000,
            expected_batch: Ok(
                "id:Int64,customer__name:Utf8,customer__address__city:Utf8,customer__address__geo:Utf8(json) / 1|Ann|Oslo|{\"lat\":1}",
            ),
        },
        FlattenBatchTestCase {
            description: "\"all\" flattens every object at every level, and leaves lists and scalars as they are",
            rows: "{\"id\":1,\"c\":{\"a\":{\"x\":1}},\"tags\":[1],\"line_totals\":{\"sku-14\":12.5,\"sku-99\":3.0}}\n",
            flatten: || FlattenObjects::All,
            keep: &[],
            pinned: &[],
            excluded: &[],
            max_depth: 1000,
            expected_batch: Ok(
                "id:Int64,c__a__x:Int64,tags:Utf8(json),line_totals__sku-14:Float64,line_totals__sku-99:Float64 / 1|1|[1]|12.5|3.0",
            ),
        },
        FlattenBatchTestCase {
            description: "under \"all\", a json pin keeps a map whole, by its loaded name",
            rows: "{\"id\":1,\"LineTotals\":{\"sku-14\":12.5},\"c\":{\"n\":1}}\n",
            flatten: || FlattenObjects::All,
            keep: &["line_totals"],
            pinned: &[],
            excluded: &[],
            max_depth: 1000,
            expected_batch: Ok("id:Int64,LineTotals:Utf8(json),c__n:Int64 / 1|{\"sku-14\":12.5}|1"),
        },
        FlattenBatchTestCase {
            description: "a json pin on a nested object keeps it whole inside its flattened parent",
            rows: "{\"c\":{\"n\":1,\"m\":{\"k\":2}}}\n",
            flatten: || FlattenObjects::All,
            keep: &["c__m"],
            pinned: &[],
            excluded: &[],
            max_depth: 1000,
            expected_batch: Ok("c__n:Int64,c__m:Utf8(json) / 1|{\"k\":2}"),
        },
        FlattenBatchTestCase {
            description: "pinning a flattened object as text fails, pointing at a json pin",
            rows: "{\"line_totals\":{\"sku-14\":12.5}}\n",
            flatten: || FlattenObjects::All,
            keep: &[],
            pinned: &[("line_totals", "text")],
            excluded: &[],
            max_depth: 1000,
            expected_batch: Err(
                "columns line_totals = \"text\": flatten replaces line_totals with its keys' columns",
            ),
        },
        FlattenBatchTestCase {
            description: "an exclude_columns pattern matching an object but not its columns fails rather than let them load",
            rows: "{\"id\":1,\"api_secret\":{\"key\":\"k\"}}\n",
            flatten: || FlattenObjects::All,
            keep: &[],
            pinned: &[],
            excluded: &["*_secret"],
            max_depth: 1000,
            expected_batch: Err(
                "exclude_columns *_secret names api_secret, which flatten replaces with api_secret__<key> columns the pattern doesn't match",
            ),
        },
        FlattenBatchTestCase {
            description: "the pattern matches the object's name as the data spells it",
            rows: "{\"apiToken\":{\"v\":1}}\n",
            flatten: || FlattenObjects::All,
            keep: &[],
            pinned: &[],
            excluded: &["*Token"],
            max_depth: 1000,
            expected_batch: Err(
                "exclude_columns *Token names apiToken, which flatten replaces with apiToken__<key> columns the pattern doesn't match",
            ),
        },
        FlattenBatchTestCase {
            description: "a pattern matching the object's columns too leaves them to exclude_columns",
            rows: "{\"id\":1,\"api_secret\":{\"key\":\"k\"}}\n",
            flatten: || FlattenObjects::All,
            keep: &[],
            pinned: &[],
            excluded: &["*secret*"],
            max_depth: 1000,
            expected_batch: Ok("id:Int64,api_secret__key:Utf8 / 1|k"),
        },
        FlattenBatchTestCase {
            description: "objects deeper than max_depth stay JSON",
            rows: "{\"c\":{\"a\":{\"x\":1}}}\n",
            flatten: || FlattenObjects::All,
            keep: &[],
            pinned: &[],
            excluded: &[],
            max_depth: 1,
            expected_batch: Ok("c__a:Utf8(json) / {\"x\":1}"),
        },
    ];
    for test_case in test_cases {
        let result = flattened(&test_case);
        assert_eq!(
            result
                .as_ref()
                .map(String::as_str)
                .map_err(|error| error.split(';').next().unwrap_or_default()),
            test_case.expected_batch,
            "{}: {result:?}",
            test_case.description
        );
    }
}

#[test]
fn given_a_map_holding_nan_or_infinities_when_flattening_then_float_values_keep_them_and_nested_ones_follow_on_nonfinite()
 {
    let test_cases = [
        FlattenMapTestCase {
            description: "a float value keeps NaN and infinities by default, a NULL map is a row of NULLs",
            column: "m",
            flatten: &["m"],
            nonfinite: NonFinite::Refuse,
            expected_batch: Ok(
                "m__a:Float64,m__b:Float64,m__c:Float64 / 1.5|NaN|NULL; NULL|NULL|NULL; inf|NULL|-inf",
            ),
        },
        FlattenMapTestCase {
            description: "where json keeps them a float value is the same",
            column: "m",
            flatten: &["m"],
            nonfinite: NonFinite::Keep,
            expected_batch: Ok(
                "m__a:Float64,m__b:Float64,m__c:Float64 / 1.5|NaN|NULL; NULL|NULL|NULL; inf|NULL|-inf",
            ),
        },
        FlattenMapTestCase {
            description: "on_nonfinite = null loads a float value as NULL (a key with no other value has no type yet, as a column of NULLs)",
            column: "m",
            flatten: &["m"],
            nonfinite: NonFinite::Null,
            expected_batch: Ok(
                "m__a:Float64,m__b:Null,m__c:Null / 1.5|NULL|NULL; NULL|NULL|NULL; NULL|NULL|NULL",
            ),
        },
        FlattenMapTestCase {
            description: "a map of lists flattens to Arrow lists, which keep the NaN for a pin or json to decide",
            column: "s",
            flatten: &["s"],
            nonfinite: NonFinite::Refuse,
            expected_batch: Ok("s__v:List(Float64) / [1.0, NaN]; NULL; NULL"),
        },
        FlattenMapTestCase {
            description: "flattening a map of maps reaches the inner map's float values, NaN kept, even where json keeps tokens",
            column: "n",
            flatten: &["n", "n.k"],
            nonfinite: NonFinite::Keep,
            expected_batch: Ok("n__k__x:Float64 / NaN; 2.0; NULL"),
        },
        FlattenMapTestCase {
            description: "flattening a map of maps by default keeps the NaN in its float column instead of refusing it",
            column: "n",
            flatten: &["n", "n.k"],
            nonfinite: NonFinite::Refuse,
            expected_batch: Ok("n__k__x:Float64 / NaN; 2.0; NULL"),
        },
        FlattenMapTestCase {
            description: "on_nonfinite = null loads the inner map's NaN as NULL",
            column: "n",
            flatten: &["n", "n.k"],
            nonfinite: NonFinite::Null,
            expected_batch: Ok("n__k__x:Float64 / NULL; 2.0; NULL"),
        },
        FlattenMapTestCase {
            description: "a dictionary-encoded float value keeps NaN by default",
            column: "d",
            flatten: &["d"],
            nonfinite: NonFinite::Refuse,
            expected_batch: Ok("d__x:Float64 / NaN; 2.0"),
        },
        FlattenMapTestCase {
            description: "on_nonfinite = null loads a dictionary-encoded NaN as NULL",
            column: "d",
            flatten: &["d"],
            nonfinite: NonFinite::Null,
            expected_batch: Ok("d__x:Float64 / NULL; 2.0"),
        },
    ];
    for test_case in test_cases {
        let result = flattened_maps(test_case.column, test_case.flatten, test_case.nonfinite);
        assert_eq!(
            result
                .as_ref()
                .map(String::as_str)
                .map_err(|error| error.split(';').next().unwrap_or_default()),
            test_case.expected_batch,
            "{}: {result:?}",
            test_case.description
        );
    }
}
