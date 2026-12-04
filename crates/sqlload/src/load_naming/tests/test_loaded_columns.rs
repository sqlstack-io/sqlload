use std::collections::BTreeMap;

use crate::column_types::models::Warehouse;
use crate::load_naming::main::loaded_columns::loaded_columns;
use crate::load_naming::main::named_batch::named_batch;
use crate::load_naming::main::numbered_header::numbered_header;
use crate::load_naming::models::{
    ColumnName, NameMemo, NameRules, Naming, NumberedName, OnDuplicateNames, RenameColumn,
};
use crate::load_naming::tests::helpers::{field_names, int_batch};
use crate::load_naming::tests::test_types::{
    LoadedColumnsTestCase, NamedBatchTestCase, NumberedHeaderTestCase, RenumberedTestCase,
};

const NO_KEPT: &[(&str, &str, usize)] = &[];
const SNAKE: Naming = Naming::SnakeCase;
const NUMBER: OnDuplicateNames = OnDuplicateNames::Number;

#[test]
fn given_a_tables_columns_when_naming_them_then_naming_rename_and_numbering_apply_in_turn() {
    let test_cases = [
        LoadedColumnsTestCase {
            description: "snake_case is the default naming",
            columns: &["Order ID", "Qty", "createdAt"],
            naming: SNAKE,
            max_length: None,
            renamed: &[],
            returned: &[],
            on_duplicate_names: NUMBER,
            kept: NO_KEPT,
            existing: &[],
            expected_names: Ok("order_id,qty,created_at"),
        },
        LoadedColumnsTestCase {
            description: "naming = \"source\" keeps the source's names",
            columns: &["Order ID", "Qty"],
            naming: Naming::Source,
            max_length: None,
            renamed: &[],
            returned: &[],
            on_duplicate_names: NUMBER,
            kept: NO_KEPT,
            existing: &[],
            expected_names: Ok("Order ID,Qty"),
        },
        LoadedColumnsTestCase {
            description: "a rename map names a column by its source name or its default name",
            columns: &["Order ID", "Qty"],
            naming: SNAKE,
            max_length: None,
            renamed: &[("Order ID", "order_ref"), ("qty", "quantity")],
            returned: &[],
            on_duplicate_names: NUMBER,
            kept: NO_KEPT,
            existing: &[],
            expected_names: Ok("order_ref,quantity"),
        },
        LoadedColumnsTestCase {
            description: "a rename function tells repeated headers apart by position",
            columns: &["Qty", "Qty"],
            naming: SNAKE,
            max_length: None,
            renamed: &[],
            returned: &[(2, "qty_returned")],
            on_duplicate_names: NUMBER,
            kept: NO_KEPT,
            existing: &[],
            expected_names: Ok("qty,qty_returned"),
        },
        LoadedColumnsTestCase {
            description: "a rename that makes a clash fails, even when numbering would resolve it",
            columns: &["Order ID", "Qty"],
            naming: SNAKE,
            max_length: None,
            renamed: &[("Qty", "order_id")],
            returned: &[],
            on_duplicate_names: NUMBER,
            kept: NO_KEPT,
            existing: &[],
            expected_names: Err(
                "rename gives column \"Qty\" the name order_id, which column \"Order ID\" loads as too; give each a name of its own",
            ),
        },
        LoadedColumnsTestCase {
            description: "a rename that makes a clash fails under on_duplicate_names = \"fail\" too",
            columns: &["Order ID", "Qty"],
            naming: SNAKE,
            max_length: None,
            renamed: &[],
            returned: &[(2, "Order_ID")],
            on_duplicate_names: OnDuplicateNames::Fail,
            kept: NO_KEPT,
            existing: &[],
            expected_names: Err(
                "rename gives column \"Qty\" the name Order_ID, which column \"Order ID\" loads as too; give each a name of its own",
            ),
        },
        LoadedColumnsTestCase {
            description: "a repeated header is numbered, skipping a name the table already has",
            columns: &["qty", "qty_1", "qty"],
            naming: SNAKE,
            max_length: None,
            renamed: &[],
            returned: &[],
            on_duplicate_names: NUMBER,
            kept: NO_KEPT,
            existing: &[],
            expected_names: Ok("qty,qty_1,qty_2"),
        },
        LoadedColumnsTestCase {
            description: "a name taken by a later column is skipped too",
            columns: &["qty", "qty", "qty_1"],
            naming: SNAKE,
            max_length: None,
            renamed: &[],
            returned: &[],
            on_duplicate_names: NUMBER,
            kept: NO_KEPT,
            existing: &[],
            expected_names: Ok("qty,qty_2,qty_1"),
        },
        LoadedColumnsTestCase {
            description: "different source names meeting after snake_case are numbered in source-name order, not by position",
            columns: &["OrderID", "Order ID"],
            naming: SNAKE,
            max_length: None,
            renamed: &[],
            returned: &[],
            on_duplicate_names: NUMBER,
            kept: NO_KEPT,
            existing: &[],
            expected_names: Ok("order_id_1,order_id"),
        },
        LoadedColumnsTestCase {
            description: "names that differ only by case meet under naming = \"source\", as warehouses fold case",
            columns: &["Qty", "qty"],
            naming: Naming::Source,
            max_length: None,
            renamed: &[],
            returned: &[],
            on_duplicate_names: NUMBER,
            kept: NO_KEPT,
            existing: &[],
            expected_names: Ok("Qty,qty_1"),
        },
        LoadedColumnsTestCase {
            description: "a numbered name is cut so the number fits the destination's limit",
            columns: &["abcdefgh", "abcdefgh"],
            naming: SNAKE,
            max_length: Some(8),
            renamed: &[],
            returned: &[],
            on_duplicate_names: NUMBER,
            kept: NO_KEPT,
            existing: &[],
            expected_names: Ok("abcdefgh,abcdef_1"),
        },
        LoadedColumnsTestCase {
            description: "on_duplicate_names = \"fail\" names the columns and the fixes",
            columns: &["OrderID", "Order ID"],
            naming: SNAKE,
            max_length: None,
            renamed: &[],
            returned: &[],
            on_duplicate_names: OnDuplicateNames::Fail,
            kept: NO_KEPT,
            existing: &[],
            expected_names: Err(
                "columns \"OrderID\" and \"Order ID\" both load as order_id; give them names of their own with rename, or set on_duplicate_names = \"number\"",
            ),
        },
        LoadedColumnsTestCase {
            description: "a repeated header under on_duplicate_names = \"fail\" is named by its place",
            columns: &["Qty", "Qty"],
            naming: SNAKE,
            max_length: None,
            renamed: &[],
            returned: &[],
            on_duplicate_names: OnDuplicateNames::Fail,
            kept: NO_KEPT,
            existing: &[],
            expected_names: Err(
                "columns \"Qty\" (column 1) and \"Qty\" (column 2) both load as qty; give them names of their own with rename, or set on_duplicate_names = \"number\"",
            ),
        },
        LoadedColumnsTestCase {
            description: "numbers given before stay with their source names, and a new clash gets the next free number though it sorts first",
            columns: &["OrderID", "Order ID", "ORDER_ID"],
            naming: SNAKE,
            max_length: None,
            renamed: &[],
            returned: &[],
            on_duplicate_names: NUMBER,
            kept: &[("order_id", "Order ID", 0), ("order_id_1", "OrderID", 0)],
            existing: &[],
            expected_names: Ok("order_id_1,order_id,order_id_2"),
        },
        LoadedColumnsTestCase {
            description: "a number given before stays with its source name when the clash is gone",
            columns: &["OrderID"],
            naming: SNAKE,
            max_length: None,
            renamed: &[],
            returned: &[],
            on_duplicate_names: NUMBER,
            kept: &[("order_id", "Order ID", 0), ("order_id_1", "OrderID", 0)],
            existing: &[],
            expected_names: Ok("order_id_1"),
        },
        LoadedColumnsTestCase {
            description: "a name whose source column has gone is never given to another",
            columns: &["OrderID", "ORDER_ID"],
            naming: SNAKE,
            max_length: None,
            renamed: &[],
            returned: &[],
            on_duplicate_names: NUMBER,
            kept: &[("order_id", "Order ID", 0), ("order_id_1", "OrderID", 0)],
            existing: &[],
            expected_names: Err(
                "column order_id holds \"Order ID\" from earlier loads, which the source no longer has, and \"ORDER_ID\" would now load into it; give \"ORDER_ID\" a name of its own with rename, or rename it to order_id if it is the same column under a new name",
            ),
        },
        LoadedColumnsTestCase {
            description: "renaming the new column onto the gone one's name keeps every number",
            columns: &["OrderID", "ORDER_ID"],
            naming: SNAKE,
            max_length: None,
            renamed: &[("ORDER_ID", "order_id")],
            returned: &[],
            on_duplicate_names: NUMBER,
            kept: &[("order_id", "Order ID", 0), ("order_id_1", "OrderID", 0)],
            existing: &[],
            expected_names: Ok("order_id_1,order_id"),
        },
        LoadedColumnsTestCase {
            description: "a clash on a column the table has, which no earlier load recorded, can't be numbered without guessing which column it holds",
            columns: &["OrderID", "Order ID"],
            naming: SNAKE,
            max_length: None,
            renamed: &[],
            returned: &[],
            on_duplicate_names: NUMBER,
            kept: NO_KEPT,
            existing: &["order_id"],
            expected_names: Err(
                "columns \"Order ID\" and \"OrderID\" now both load as order_id, which the table already has, and no earlier load recorded which of them it holds; give all but one a name of its own with rename",
            ),
        },
        LoadedColumnsTestCase {
            description: "a column the table has under another case loads into it under its exact spelling; a new one takes snake_case",
            columns: &[
                "x_return_rate:mean",
                "to_",
                "LOADED_AT",
                "refund_share_P",
                "New Col",
            ],
            naming: SNAKE,
            max_length: None,
            renamed: &[],
            returned: &[],
            on_duplicate_names: NUMBER,
            kept: NO_KEPT,
            existing: &["X_RETURN_RATE:MEAN", "TO_", "LOADED_AT", "REFUND_SHARE_P"],
            expected_names: Ok("X_RETURN_RATE:MEAN,TO_,LOADED_AT,REFUND_SHARE_P,new_col"),
        },
        LoadedColumnsTestCase {
            description: "existing names win under naming = \"source\" too",
            columns: &["refund_share_P", "Order ID"],
            naming: Naming::Source,
            max_length: None,
            renamed: &[],
            returned: &[],
            on_duplicate_names: NUMBER,
            kept: NO_KEPT,
            existing: &["REFUND_SHARE_P"],
            expected_names: Ok("REFUND_SHARE_P,Order ID"),
        },
        LoadedColumnsTestCase {
            description: "an exact match wins over one by case on a table that has both",
            columns: &["Qty"],
            naming: SNAKE,
            max_length: None,
            renamed: &[],
            returned: &[],
            on_duplicate_names: NUMBER,
            kept: NO_KEPT,
            existing: &["QTY", "Qty"],
            expected_names: Ok("Qty"),
        },
        LoadedColumnsTestCase {
            description: "a rename still wins over a column the table has",
            columns: &["to_", "Amount"],
            naming: SNAKE,
            max_length: None,
            renamed: &[("to_", "recipient")],
            returned: &[],
            on_duplicate_names: NUMBER,
            kept: NO_KEPT,
            existing: &["TO_", "AMOUNT"],
            expected_names: Ok("recipient,AMOUNT"),
        },
        LoadedColumnsTestCase {
            description: "two source names matching one column the table has fail, naming both",
            columns: &["Id", "ID", "qty"],
            naming: SNAKE,
            max_length: None,
            renamed: &[],
            returned: &[],
            on_duplicate_names: NUMBER,
            kept: NO_KEPT,
            existing: &["ID"],
            expected_names: Err(
                "columns \"ID\" and \"Id\" now both load as ID, which the table already has, and no earlier load recorded which of them it holds; give all but one a name of its own with rename",
            ),
        },
        LoadedColumnsTestCase {
            description: "case twins an earlier load numbered keep their numbers on a table that has both columns",
            columns: &["Id", "ID"],
            naming: SNAKE,
            max_length: None,
            renamed: &[],
            returned: &[],
            on_duplicate_names: NUMBER,
            kept: &[("id", "ID", 0), ("id_1", "Id", 0)],
            existing: &["id", "id_1"],
            expected_names: Ok("id_1,id"),
        },
        LoadedColumnsTestCase {
            description: "renaming one of two source names matching a column the table has resolves the clash",
            columns: &["Id", "ID"],
            naming: SNAKE,
            max_length: None,
            renamed: &[("Id", "legacy_id")],
            returned: &[],
            on_duplicate_names: NUMBER,
            kept: NO_KEPT,
            existing: &["ID"],
            expected_names: Ok("legacy_id,ID"),
        },
    ];
    for test_case in test_cases {
        let columns: Vec<ColumnName> = test_case
            .columns
            .iter()
            .enumerate()
            .map(|(index, name)| ColumnName {
                position: index + 1,
                source: (*name).to_owned(),
                read_as: (*name).to_owned(),
            })
            .collect();
        let rules = NameRules {
            naming: test_case.naming,
            max_length: test_case.max_length,
            renamed: test_case
                .renamed
                .iter()
                .map(|(from, to)| ((*from).to_owned(), (*to).to_owned()))
                .collect(),
            on_duplicate_names: test_case.on_duplicate_names,
            kept: test_case
                .kept
                .iter()
                .map(|(column, source, repeat)| NumberedName {
                    column: (*column).to_owned(),
                    source: (*source).to_owned(),
                    repeat: *repeat,
                })
                .collect(),
            function: None,
            existing: test_case
                .existing
                .iter()
                .map(|name| (*name).to_owned())
                .collect(),
            ..NameRules::default()
        };
        let returned: BTreeMap<usize, String> = test_case
            .returned
            .iter()
            .map(|(position, name)| (*position, (*name).to_owned()))
            .collect();
        let rename = |_: &[RenameColumn]| Ok(returned.clone());
        let names = loaded_columns(&columns, &rules, &rename)
            .map(|names| {
                names
                    .columns
                    .iter()
                    .map(|column| column.loaded.clone())
                    .collect::<Vec<_>>()
                    .join(",")
            })
            .map_err(|problems| problems.join("; "));
        assert_eq!(
            names.as_deref(),
            test_case.expected_names.map_err(str::to_owned).as_deref(),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_header_row_when_reading_it_then_a_repeated_name_is_numbered_past_every_name_it_has() {
    let test_cases = [
        NumberedHeaderTestCase {
            description: "names the header has once stay as they are",
            header: &["id", "Qty"],
            expected_read: "id,Qty",
        },
        NumberedHeaderTestCase {
            description: "a repeat, exact or in another case, is numbered past the names the header has",
            header: &["Qty", "Qty_1", "Qty", "qty"],
            expected_read: "Qty,Qty_1,Qty_2<Qty,qty_3<qty",
        },
    ];
    for test_case in test_cases {
        let header: Vec<String> = test_case
            .header
            .iter()
            .map(|name| (*name).to_owned())
            .collect();
        let read: Vec<String> = numbered_header(&header)
            .into_iter()
            .map(|(name, repeat)| {
                let repeated = repeat
                    .map(|repeat| format!("<{repeat}"))
                    .unwrap_or_default();
                format!("{name}{repeated}")
            })
            .collect();
        assert_eq!(
            read.join(","),
            test_case.expected_read,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_batches_bringing_new_fields_when_naming_them_then_each_field_keeps_the_name_it_first_loaded_as()
 {
    let test_cases = [
        NamedBatchTestCase {
            description: "fields meeting in one batch: numbering in source-name order",
            batches: &[&["name", "Name"]],
            excluded: &[],
            expected_names: Ok(&["name_1,name"]),
            expected_numbered: "name<Name,name_1<name",
        },
        NamedBatchTestCase {
            description: "a later field meeting one an earlier batch named takes the next number, and the earlier keeps its name",
            batches: &[&["name"], &["Name", "name"]],
            excluded: &[],
            expected_names: Ok(&["name", "name_1,name"]),
            expected_numbered: "name_1<Name,name<name",
        },
        NamedBatchTestCase {
            description: "fields that meet no other record no numbering",
            batches: &[&["a"], &["B", "a"]],
            excluded: &[],
            expected_names: Ok(&["a", "b,a"]),
            expected_numbered: "",
        },
        NamedBatchTestCase {
            description: "exclude_columns leaves out a field by the name it arrives under, before naming changes it",
            batches: &[&["accessToken", "id", "api_secret__key"]],
            excluded: &["accessToken", "*secret*"],
            expected_names: Ok(&["id"]),
            expected_numbered: "",
        },
    ];
    let rename = |_: &[RenameColumn]| Ok(BTreeMap::new());
    for test_case in test_cases {
        let rules = NameRules {
            excluded: test_case
                .excluded
                .iter()
                .map(|name| (*name).to_owned())
                .collect(),
            ..NameRules::default()
        };
        let mut memo = NameMemo::default();
        let outcome: Result<Vec<String>, String> = test_case
            .batches
            .iter()
            .map(|fields| {
                let (named, next) = named_batch(
                    int_batch(fields),
                    std::mem::take(&mut memo),
                    &rules,
                    &rename,
                );
                memo = next;
                named.map(|batch| field_names(&batch))
            })
            .collect();
        assert_eq!(
            outcome,
            test_case
                .expected_names
                .map(|names| names.iter().map(|name| (*name).to_owned()).collect())
                .map_err(str::to_owned),
            "{}",
            test_case.description
        );
        let numbered: Vec<String> = memo
            .numbered
            .iter()
            .map(|name| format!("{}<{}", name.column, name.source))
            .collect();
        assert_eq!(
            numbered.join(","),
            test_case.expected_numbered,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_reload_when_two_columns_meet_an_existing_one_then_only_a_column_an_earlier_load_numbered_numbers_afresh()
 {
    let test_cases = [
        RenumberedTestCase {
            description: "Snowflake: a pair an earlier load numbered reloads, its names stored upper-cased",
            warehouse: Warehouse::Snowflake,
            existing: &["ID", "SCORE", "SCORE_1"],
            renumbered: &["score", "score_1"],
            expected_problem: "",
        },
        RenumberedTestCase {
            description: "Snowflake: a pair meeting a column another tool made fails naming both",
            warehouse: Warehouse::Snowflake,
            existing: &["ID", "SCORE"],
            renumbered: &[],
            expected_problem: "which the table already has",
        },
        RenumberedTestCase {
            description: "DuckDB: a pair an earlier load numbered reloads",
            warehouse: Warehouse::DuckDb,
            existing: &["id", "score", "score_1"],
            renumbered: &["score", "score_1"],
            expected_problem: "",
        },
    ];
    for test_case in test_cases {
        let columns: Vec<ColumnName> = ["ID", "Score", "SCORE"]
            .iter()
            .enumerate()
            .map(|(index, name)| ColumnName {
                position: index + 1,
                source: (*name).to_owned(),
                read_as: (*name).to_owned(),
            })
            .collect();
        let owned = |names: &[&str]| names.iter().map(|name| (*name).to_owned()).collect();
        let rules = NameRules {
            naming: SNAKE,
            on_duplicate_names: NUMBER,
            existing: owned(test_case.existing),
            renumbered: owned(test_case.renumbered),
            warehouse: Some(test_case.warehouse),
            ..NameRules::default()
        };
        let rename = |_: &[RenameColumn]| Ok(BTreeMap::new());
        let problem: String = loaded_columns(&columns, &rules, &rename)
            .err()
            .map(|problems| problems.join("; "))
            .unwrap_or_default();
        assert_eq!(
            problem.is_empty(),
            test_case.expected_problem.is_empty(),
            "{}: {problem}",
            test_case.description
        );
        assert!(
            problem.contains(test_case.expected_problem),
            "{}: {problem}",
            test_case.description
        );
    }
}
