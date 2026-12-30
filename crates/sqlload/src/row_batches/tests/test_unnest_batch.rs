use crate::row_batches::models::FlattenObjects;
use crate::row_batches::models::NonFinite;
use crate::row_batches::tests::helpers::{
    every_list, items_parts_tags, paths, tags_only, token_split, unnested,
};
use crate::row_batches::tests::test_types::{TokenSplitTestCase, UnnestBatchTestCase};

// Child ids are base64(shake_128("<parent id>_<child table>_<position>").digest(10)) without padding, computed with Python's hashlib: dlt 1.32.0's get_nested_row_hash.

#[test]
fn given_list_fields_when_unnesting_then_their_items_become_linked_child_rows_as_dlt_makes_them() {
    let test_cases = [
        UnnestBatchTestCase {
            description: "objects, a list inside them and scalars: each its table, linked by parent id and position, an empty or NULL list gives no rows",
            rows: "{\"id\":1,\"items\":[{\"sku\":\"a\",\"parts\":[1,2]},{\"sku\":\"b\"}],\"tags\":[\"x\",\"y\"]}\n{\"id\":2,\"items\":[],\"tags\":null}\n",
            unnest: items_parts_tags,
            max_depth: 1000,
            ids: &["P1", "P2"],
            roots: None,
            chosen: &[],
            flatten: FlattenObjects::default,
            expected_batches: Ok(&[
                "id:Int64 / 1; 2",
                "orders__items = sku:Utf8,_sqlload_parent_id:Utf8,_sqlload_list_idx:Int64,_sqlload_row_id:Utf8 / a|P1|0|kSG+OAUJsLWF8Q; b|P1|1|mPLBfITNXt50Yg",
                "orders__items__parts = value:Int64,_sqlload_parent_id:Utf8,_sqlload_list_idx:Int64,_sqlload_row_id:Utf8 / 1|kSG+OAUJsLWF8Q|0|8qAwaxawytfkAw; 2|kSG+OAUJsLWF8Q|1|6IR6ucYOHMhXRQ",
                "orders__tags = value:Utf8,_sqlload_parent_id:Utf8,_sqlload_list_idx:Int64,_sqlload_row_id:Utf8 / x|P1|0|1+5nzIHNA4e8vg; y|P1|1|lyALiK/3E0Fv4w",
            ]),
        },
        UnnestBatchTestCase {
            description: "under a merge every level carries the root row's id",
            rows: "{\"id\":1,\"items\":[{\"sku\":\"a\",\"parts\":[1]}]}\n",
            unnest: items_parts_tags,
            max_depth: 1000,
            ids: &["P1"],
            roots: Some(&["P1"]),
            chosen: &[],
            flatten: FlattenObjects::default,
            expected_batches: Ok(&[
                "id:Int64 / 1",
                "orders__items = sku:Utf8,_sqlload_root_id:Utf8,_sqlload_parent_id:Utf8,_sqlload_list_idx:Int64,_sqlload_row_id:Utf8 / a|P1|P1|0|kSG+OAUJsLWF8Q",
                "orders__items__parts = value:Int64,_sqlload_root_id:Utf8,_sqlload_parent_id:Utf8,_sqlload_list_idx:Int64,_sqlload_row_id:Utf8 / 1|P1|kSG+OAUJsLWF8Q|0|8qAwaxawytfkAw",
            ]),
        },
        UnnestBatchTestCase {
            description: "all, cut at max_depth 1: the list inside the items stays a JSON column, a scalar column stays in the parent",
            rows: "{\"id\":1,\"note\":\"n\",\"items\":[{\"sku\":\"a\",\"parts\":[1,2]}]}\n",
            unnest: every_list,
            max_depth: 1,
            ids: &["P1"],
            roots: None,
            chosen: &[],
            flatten: FlattenObjects::default,
            expected_batches: Ok(&[
                "id:Int64,note:Utf8 / 1|n",
                "orders__items = sku:Utf8,parts:Utf8(json),_sqlload_parent_id:Utf8,_sqlload_list_idx:Int64,_sqlload_row_id:Utf8 / a|[1,2]|P1|0|kSG+OAUJsLWF8Q",
                "chosen: id=false,items=true,note=false",
            ]),
        },
        UnnestBatchTestCase {
            description: "lists in a list: each inner list is an item with a list field, as dlt's orders__m__list",
            rows: "{\"id\":1,\"m\":[[1,2],[3]]}\n",
            unnest: every_list,
            max_depth: 1000,
            ids: &["P1"],
            roots: None,
            chosen: &[],
            flatten: FlattenObjects::default,
            expected_batches: Ok(&[
                "id:Int64 / 1",
                "orders__m = _sqlload_parent_id:Utf8,_sqlload_list_idx:Int64,_sqlload_row_id:Utf8 / P1|0|v6Rwb1UkNtE0rA; P1|1|1/Eu6rJ09tjFuA",
                "orders__m__list = value:Int64,_sqlload_parent_id:Utf8,_sqlload_list_idx:Int64,_sqlload_row_id:Utf8 / 1|v6Rwb1UkNtE0rA|0|V4it2p9NB3ueLA; 2|v6Rwb1UkNtE0rA|1|MemscPod7WeYZw; 3|1/Eu6rJ09tjFuA|0|PZUUw3OF+jLPLw",
                "chosen: id=false,m=true,m.list=true,m.list.value=false",
            ]),
        },
        UnnestBatchTestCase {
            description: "a listed field holding one object, as XML gives a single match, is a list of it: the child row, no parent column",
            rows: "{\"id\":1,\"tags\":[{\"k\":\"x\"}]}\n{\"id\":2,\"tags\":{\"k\":\"z\"}}\n",
            unnest: tags_only,
            max_depth: 1000,
            ids: &["P1", "P2"],
            roots: None,
            chosen: &[],
            flatten: FlattenObjects::default,
            expected_batches: Ok(&[
                "id:Int64 / 1; 2",
                "orders__tags = k:Utf8,_sqlload_parent_id:Utf8,_sqlload_list_idx:Int64,_sqlload_row_id:Utf8 / x|P1|0|1+5nzIHNA4e8vg; z|P2|0|RLNQPupPJM5VLA",
            ]),
        },
        UnnestBatchTestCase {
            description: "an item field taking a linking column's name is refused, naming it",
            rows: "{\"id\":1,\"tags\":[{\"_sqlload_parent_id\":\"q\"}]}\n",
            unnest: tags_only,
            max_depth: 1000,
            ids: &["P1"],
            roots: None,
            chosen: &[],
            flatten: FlattenObjects::default,
            expected_batches: Err(
                "tags: its items have a field _sqlload_parent_id, the name of the column linking orders__tags to its parent; rename it before loading",
            ),
        },
        UnnestBatchTestCase {
            description: "all, at every level: lists move down a table, objects and scalars stay columns of their own table",
            rows: "{\"id\":1,\"meta\":{\"k\":1},\"items\":[{\"sku\":\"a\",\"dims\":{\"w\":2},\"parts\":[1]}]}\n",
            unnest: every_list,
            max_depth: 1000,
            ids: &["P1"],
            roots: None,
            chosen: &[],
            flatten: FlattenObjects::default,
            expected_batches: Ok(&[
                "id:Int64,meta:Utf8(json) / 1|{\"k\":1}",
                "orders__items = sku:Utf8,dims:Utf8(json),_sqlload_parent_id:Utf8,_sqlload_list_idx:Int64,_sqlload_row_id:Utf8 / a|{\"w\":2}|P1|0|kSG+OAUJsLWF8Q",
                "orders__items__parts = value:Int64,_sqlload_parent_id:Utf8,_sqlload_list_idx:Int64,_sqlload_row_id:Utf8 / 1|kSG+OAUJsLWF8Q|0|8qAwaxawytfkAw",
                "chosen: id=false,items=true,items.dims=false,items.parts=true,items.parts.value=false,items.sku=false,meta=false",
            ]),
        },
        UnnestBatchTestCase {
            description: "all: a NULL or missing list gives no rows, as an empty one does",
            rows: "{\"id\":1,\"tags\":[\"x\"]}\n{\"id\":2,\"tags\":null}\n{\"id\":3}\n{\"id\":4,\"tags\":[]}\n",
            unnest: every_list,
            max_depth: 1000,
            ids: &["P1", "P2", "P3", "P4"],
            roots: None,
            chosen: &[],
            flatten: FlattenObjects::default,
            expected_batches: Ok(&[
                "id:Int64 / 1; 2; 3; 4",
                "orders__tags = value:Utf8,_sqlload_parent_id:Utf8,_sqlload_list_idx:Int64,_sqlload_row_id:Utf8 / x|P1|0|1+5nzIHNA4e8vg",
                "chosen: id=false,tags=true,tags.value=false",
            ]),
        },
        UnnestBatchTestCase {
            description: "all: a column only NULL or empty so far decides nothing and stays a column",
            rows: "{\"id\":1,\"tags\":[]}\n{\"id\":2,\"tags\":null}\n",
            unnest: every_list,
            max_depth: 1000,
            ids: &["P1", "P2"],
            roots: None,
            chosen: &[],
            flatten: FlattenObjects::default,
            expected_batches: Ok(&[
                "id:Int64,tags:Utf8(json) / 1|[]; 2|NULL",
                "chosen: id=false",
            ]),
        },
        UnnestBatchTestCase {
            description: "all: a column the plan chose as no list keeps a later list as JSON",
            rows: "{\"id\":1,\"meta\":[1,2]}\n",
            unnest: every_list,
            max_depth: 1000,
            ids: &["P1"],
            roots: None,
            chosen: &[("meta", false)],
            flatten: FlattenObjects::default,
            expected_batches: Ok(&[
                "id:Int64,meta:Utf8(json) / 1|[1,2]",
                "chosen: id=false,meta=false",
            ]),
        },
        UnnestBatchTestCase {
            description: "under naming = \"source\", a key spelt as a flattened object's column fails rather than one value dropping the other",
            rows: "{\"id\":1,\"items\":[{\"dims\":{\"w\":2},\"dims__w\":3}]}\n",
            unnest: items_parts_tags,
            max_depth: 1000,
            ids: &["P1"],
            roots: None,
            chosen: &[],
            flatten: || paths(&["items.dims"]),
            expected_batches: Err(
                "items: two keys \"dims__w\" (one may come from flattening an object) load as dims__w; a list's items must not have keys that load under one name",
            ),
        },
        UnnestBatchTestCase {
            description: "all: an object where a list field was chosen fails, naming the column",
            rows: "{\"id\":1,\"tags\":{\"k\":\"x\"}}\n",
            unnest: every_list,
            max_depth: 1000,
            ids: &["P1"],
            roots: None,
            chosen: &[("tags", true)],
            flatten: FlattenObjects::default,
            expected_batches: Err(
                "tags: unnest = \"all\" took tags as a list field from its values so far, and a row holds a value that is not a list there; list the paths to unnest without tags, so it stays a JSON column, or fix the row",
            ),
        },
        UnnestBatchTestCase {
            description: "all: a scalar where a nested list field was chosen fails, naming its path",
            rows: "{\"id\":1,\"items\":[{\"parts\":[1]},{\"parts\":5}]}\n",
            unnest: every_list,
            max_depth: 1000,
            ids: &["P1"],
            roots: None,
            chosen: &[],
            flatten: FlattenObjects::default,
            expected_batches: Err(
                "items.parts: unnest = \"all\" took items.parts as a list field from its values so far, and a row holds a value that is not a list there; list the paths to unnest without items.parts, so it stays a JSON column, or fix the row",
            ),
        },
    ];
    for test_case in &test_cases {
        assert_eq!(
            unnested(test_case),
            test_case
                .expected_batches
                .map(|shown| shown.iter().map(|line| (*line).to_owned()).collect())
                .map_err(str::to_owned),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_nan_and_infinities_written_as_tokens_when_unnesting_then_float_columns_keep_them_and_json_left_holding_one_follows_the_destination()
 {
    let test_cases = [
        TokenSplitTestCase {
            description: "a list mixing ints and NaN loads as a float column holding NaN",
            items: &["[1,NaN,2]"],
            notes: &["{}"],
            max_depth: 1000,
            nonfinite: NonFinite::Refuse,
            expected_batches: Ok(&[
                "notes:Utf8(json) / {}",
                "orders__items = value:Float64,_sqlload_parent_id:Utf8,_sqlload_list_idx:Int64,_sqlload_row_id:Utf8 / 1.0|P1|0|kSG+OAUJsLWF8Q; NaN|P1|1|mPLBfITNXt50Yg; 2.0|P1|2|9lKhBG98kwTmJA",
            ]),
        },
        TokenSplitTestCase {
            description: "a token inside a string stays text, a bare one beside it is a float",
            items: &[r#"[{"s":"NaN","x":Infinity}]"#],
            notes: &["{}"],
            max_depth: 1000,
            nonfinite: NonFinite::Refuse,
            expected_batches: Ok(&[
                "notes:Utf8(json) / {}",
                "orders__items = s:Utf8,x:Float64,_sqlload_parent_id:Utf8,_sqlload_list_idx:Int64,_sqlload_row_id:Utf8 / NaN|inf|P1|0|kSG+OAUJsLWF8Q",
            ]),
        },
        TokenSplitTestCase {
            description: "a list past max_depth stays json in its child row, which fails naming it, the row and the fixes, where json can't hold the token",
            items: &["[]", r#"[{"v":[-Infinity]}]"#],
            notes: &["{}", "{}"],
            max_depth: 1,
            nonfinite: NonFinite::Refuse,
            expected_batches: Err(
                "column items.v: row 2 of a batch holds -inf inside a nested value, which json can't hold; unnest or flatten items.v (raising max_depth when it is deeper) so its numbers load as float columns, or set on_nonfinite = \"null\" to load NaN and infinities as NULL",
            ),
        },
        TokenSplitTestCase {
            description: "where json holds them, the child row keeps the token",
            items: &[r#"[{"v":[-Infinity]}]"#],
            notes: &["{}"],
            max_depth: 1,
            nonfinite: NonFinite::Keep,
            expected_batches: Ok(&[
                "notes:Utf8(json) / {}",
                "orders__items = v:Utf8(json),_sqlload_parent_id:Utf8,_sqlload_list_idx:Int64,_sqlload_row_id:Utf8 / [-Infinity]|P1|0|kSG+OAUJsLWF8Q",
            ]),
        },
        TokenSplitTestCase {
            description: "a json column the parent keeps fails on a token, naming its row",
            items: &["[1]", "[2]"],
            notes: &["{}", r#"{"k":NaN}"#],
            max_depth: 1000,
            nonfinite: NonFinite::Refuse,
            expected_batches: Err(
                "column notes: row 2 of a batch holds NaN inside a nested value, which json can't hold; unnest or flatten notes (raising max_depth when it is deeper) so its numbers load as float columns, or set on_nonfinite = \"null\" to load NaN and infinities as NULL",
            ),
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            token_split(&test_case),
            test_case
                .expected_batches
                .map(|batches| batches.iter().map(|batch| (*batch).to_owned()).collect())
                .map_err(str::to_owned),
            "{}",
            test_case.description
        );
    }
}
