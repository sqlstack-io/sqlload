use crate::column_types::models::ColumnType;
use crate::column_types::models::Warehouse;
use crate::load_naming::models::Naming;
use crate::loader::_helpers::python::fitting_type;
use crate::loader::constants::FILES_MISSING_COLUMN;
use crate::loader::tests::helpers::{
    crossed_schema, inferred_columns, integer_code, live_paths, lower_case_rows, problems_for,
    spelling,
};
use crate::loader::tests::test_types::{
    ChildPathsTestCase, DeclaredProblemsTestCase, FittingTypeTestCase, InferredTableTestCase,
    MissingColumnsTestCase, SourceSpellingTestCase,
};
use crate::project::models::OnSchemaChange;
use crate::schema_plan::main::missing_columns_warnings::missing_columns_warnings;

#[test]
fn given_an_inferred_and_a_live_type_when_choosing_then_the_live_type_wins_when_the_values_fit() {
    let test_cases = [
        FittingTypeTestCase {
            description: "ints fit a text column",
            inferred: ColumnType::Int,
            live: Some(ColumnType::Text),
            expected_type: ColumnType::Text,
        },
        FittingTypeTestCase {
            description: "ints fit a float column",
            inferred: ColumnType::Int,
            live: Some(ColumnType::Float),
            expected_type: ColumnType::Float,
        },
        FittingTypeTestCase {
            description: "floats do not fit an int column, so planning decides about widening",
            inferred: ColumnType::Float,
            live: Some(ColumnType::Int),
            expected_type: ColumnType::Float,
        },
        FittingTypeTestCase {
            description: "text does not fit a timestamp column",
            inferred: ColumnType::Text,
            live: Some(ColumnType::TimestampTz),
            expected_type: ColumnType::Text,
        },
        FittingTypeTestCase {
            description: "no live column keeps the inferred type",
            inferred: ColumnType::Json,
            live: None,
            expected_type: ColumnType::Json,
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            fitting_type(test_case.inferred, test_case.live),
            test_case.expected_type,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_crossed_batches_when_inferring_the_table_then_columns_follow_the_data_and_the_live_table()
{
    let test_cases = [
        InferredTableTestCase {
            description: "Arrow types map to portable types; metadata columns are not data; declared columns no row had are kept",
            schema: crossed_schema,
            declared: &["total"],
            planned: &["total"],
            null_columns: &[],
            live: &[],
            expected_columns: "id:int,score:float,code:text,at:timestamp_tz,meta:json,total:text",
        },
        InferredTableTestCase {
            description: "a value that fits the live column takes its type",
            schema: integer_code,
            declared: &[],
            planned: &[],
            null_columns: &[],
            live: &[("CODE", ColumnType::Text)],
            expected_columns: "code:text",
        },
        InferredTableTestCase {
            description: "upper-case live columns (Snowflake) known at plan are not added again beside the data's lower-case ones",
            schema: lower_case_rows,
            declared: &[],
            planned: &["SEQ", "KIND"],
            null_columns: &[],
            live: &[("SEQ", ColumnType::Int), ("KIND", ColumnType::Text)],
            expected_columns: "seq:int,kind:text",
        },
        InferredTableTestCase {
            description: "a declared column the data has in another case is not added twice",
            schema: lower_case_rows,
            declared: &["SEQ", "note"],
            planned: &["SEQ", "note"],
            null_columns: &[],
            live: &[],
            expected_columns: "seq:int,kind:text,note:text",
        },
        InferredTableTestCase {
            description: "a column that only held NULL takes the live type instead of text",
            schema: lower_case_rows,
            declared: &[],
            planned: &[],
            null_columns: &["seq"],
            live: &[("SEQ", ColumnType::Int)],
            expected_columns: "seq:int,kind:text",
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            inferred_columns(&test_case),
            test_case.expected_columns,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_live_column_when_naming_it_for_a_python_table_then_the_lower_case_spelling_is_used_when_the_warehouse_stores_it_so()
-> Result<(), String> {
    let test_cases = [
        SourceSpellingTestCase {
            description: "Snowflake stores plain lower-case names in upper case",
            stored: "UPDATED_AT",
            warehouse: Warehouse::Snowflake,
            expected_name: "updated_at",
        },
        SourceSpellingTestCase {
            description: "a quoted mixed-case Snowflake name keeps its spelling",
            stored: "Updated",
            warehouse: Warehouse::Snowflake,
            expected_name: "Updated",
        },
        SourceSpellingTestCase {
            description: "DuckDB keeps lower-case names",
            stored: "seq",
            warehouse: Warehouse::DuckDb,
            expected_name: "seq",
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            spelling(&test_case)?,
            test_case.expected_name,
            "{}",
            test_case.description
        );
    }
    Ok(())
}

#[test]
fn given_declared_keys_when_the_data_lacks_them_then_close_names_and_missing_masks_fail()
-> Result<(), String> {
    let test_cases = [
        DeclaredProblemsTestCase {
            description: "under naming = \"source\", a mask key in another case than the data's column names that column",
            settings: r#"{"naming": "source", "mask": {"Email": "hash"}}"#,
            columns: &["id", "email"],
            rows: 1,
            expected_problems: "",
        },
        DeclaredProblemsTestCase {
            description: "a mask key matching two columns only ignoring case fails rather than guess",
            settings: r#"{"naming": "source", "mask": {"EMAIL": "hash"}}"#,
            columns: &["id", "Email", "email"],
            rows: 1,
            expected_problems: "mask key EMAIL names more than one column: Email (loads as Email) and email (loads as email); write it as Email or email to name one, or tell them apart with rename",
        },
        DeclaredProblemsTestCase {
            description: "a misspelt columns key fails with the right name",
            settings: r#"{"columns": {"totl": "int"}}"#,
            columns: &["id", "total"],
            rows: 1,
            expected_problems: "columns key totl names no column of the data; did you mean total?",
        },
        DeclaredProblemsTestCase {
            description: "a key that is one field's source name and another's loaded name names two columns, so it fails rather than guess",
            settings: r#"{"columns": {"a_b": "double"}}"#,
            columns: &["a_B>a_b", "a_b>a_b_1"],
            rows: 1,
            expected_problems: "columns key a_b names more than one column: a_B (loads as a_b) and a_b (loads as a_b_1); write it as a_B or a_b_1 to name one, or tell them apart with rename",
        },
        DeclaredProblemsTestCase {
            description: "a key matches a field by its source name or its loaded name, and a typo of either is a near miss",
            settings: r#"{"columns": {"x_P": "double", "y_q": "int", "z_x": "int"}}"#,
            columns: &["x_P>x_p", "y_Q>y_q", "z_R>z_r"],
            rows: 1,
            expected_problems: "columns key z_x names no column of the data; did you mean z_r?",
        },
        DeclaredProblemsTestCase {
            description: "a key naming a field only as naming would spell it, neither its source nor its loaded name, is a near miss however many edits away",
            settings: r#"{"columns": {"OrderIDNumberValue": "int"}}"#,
            columns: &["order_id_number_value"],
            rows: 1,
            expected_problems: "columns key OrderIDNumberValue names no column of the data; did you mean order_id_number_value?",
        },
        DeclaredProblemsTestCase {
            description: "a masked column the data does not have fails while there are rows",
            settings: r#"{"mask": {"ssn": "hash"}}"#,
            columns: &["id"],
            rows: 3,
            expected_problems: "mask ssn names no column of the data",
        },
        DeclaredProblemsTestCase {
            description: "no rows, nothing to mask",
            settings: r#"{"mask": {"ssn": "hash"}}"#,
            columns: &[],
            rows: 0,
            expected_problems: "",
        },
        DeclaredProblemsTestCase {
            description: "a declared column no row had is created as declared",
            settings: r#"{"columns": {"extra": "int"}, "mask": {"id": "hash"}}"#,
            columns: &["id"],
            rows: 1,
            expected_problems: "",
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            problems_for(&test_case)?,
            test_case.expected_problems,
            "{}",
            test_case.description
        );
    }
    Ok(())
}

#[test]
fn given_live_child_tables_when_reading_their_paths_then_each_warehouses_spelling_gives_the_fields_path()
-> Result<(), String> {
    let test_cases = [
        ChildPathsTestCase {
            description: "Snowflake lists plain names upper-cased; their paths are the fields as the rows name them",
            warehouse: Warehouse::Snowflake,
            naming: Naming::Source,
            pinned: &[],
            parent: "s__t",
            tables: &["S__T__ITEMS", "S__T__ITEMS__PARTS"],
            expected_paths: &[
                ("items", "S__T__ITEMS"),
                ("items.parts", "S__T__ITEMS__PARTS"),
            ],
        },
        ChildPathsTestCase {
            description: "DuckDB lists them as written",
            warehouse: Warehouse::DuckDb,
            naming: Naming::Source,
            pinned: &[],
            parent: "s__t",
            tables: &["s__t__items"],
            expected_paths: &[("items", "s__t__items")],
        },
        ChildPathsTestCase {
            description: "under snake_case naming a pinned child column gives the path of a list in a flattened object, whose field holds __; an unpinned table's path comes from its name",
            warehouse: Warehouse::DuckDb,
            naming: Naming::SnakeCase,
            pinned: &["items.dims__tags.value"],
            parent: "s__t",
            tables: &[
                "s__t__items",
                "s__t__items__dims__tags",
                "s__t__notes__lines",
            ],
            expected_paths: &[
                ("items", "s__t__items"),
                ("items.dims__tags", "s__t__items__dims__tags"),
                ("notes.lines", "s__t__notes__lines"),
            ],
        },
        ChildPathsTestCase {
            description: "Snowflake keeps mixed-case names: pins on Items and items each give their own table its path",
            warehouse: Warehouse::Snowflake,
            naming: Naming::Source,
            pinned: &["Items.sku", "items.sku"],
            parent: "s__t",
            tables: &["S__T__ITEMS", "s__t__Items"],
            expected_paths: &[("items", "S__T__ITEMS"), ("Items", "s__t__Items")],
        },
        ChildPathsTestCase {
            description: "a pin whose table is not listed never takes the path of a listed table another pin spells exactly",
            warehouse: Warehouse::Snowflake,
            naming: Naming::Source,
            pinned: &["Items.sku", "items.sku"],
            parent: "s__t",
            tables: &["s__t__Items"],
            expected_paths: &[("Items", "s__t__Items")],
        },
        ChildPathsTestCase {
            description: "Postgres lists an upper-case parent's pinned child folded, which still takes the pin's path",
            warehouse: Warehouse::Postgres,
            naming: Naming::SnakeCase,
            pinned: &["items.dims__tags.value"],
            parent: "S__T",
            tables: &["s__t__items__dims__tags"],
            expected_paths: &[("items.dims__tags", "s__t__items__dims__tags")],
        },
        ChildPathsTestCase {
            description: "Postgres lists an upper-case parent's children folded to lower case",
            warehouse: Warehouse::Postgres,
            naming: Naming::Source,
            pinned: &[],
            parent: "S__T",
            tables: &["s__t__items", "other__items"],
            expected_paths: &[("items", "s__t__items")],
        },
    ];
    for test_case in test_cases {
        let found = live_paths(&test_case)?;
        let found: Vec<(&str, &str)> = found
            .iter()
            .map(|(path, table)| (path.as_str(), table.as_str()))
            .collect();
        assert_eq!(found, test_case.expected_paths, "{}", test_case.description);
    }
    Ok(())
}

#[test]
fn given_declared_columns_the_data_lacks_when_on_schema_change_decides_then_each_warns_or_the_table_fails()
 {
    let test_cases = [
        MissingColumnsTestCase {
            description: "append_new_columns loads each as NULL, with a warning",
            missing: &["coupon", "region"],
            on_schema_change: OnSchemaChange::AppendNewColumns,
            expected_result: Ok(&[
                "declared column coupon is in none of the sampled files, so rows without it load as NULL",
                "declared column region is in none of the sampled files, so rows without it load as NULL",
            ]),
        },
        MissingColumnsTestCase {
            description: "ignore loads it as NULL too, with a warning",
            missing: &["coupon"],
            on_schema_change: OnSchemaChange::Ignore,
            expected_result: Ok(&[
                "declared column coupon is in none of the sampled files, so rows without it load as NULL",
            ]),
        },
        MissingColumnsTestCase {
            description: "fail refuses the table",
            missing: &["coupon"],
            on_schema_change: OnSchemaChange::Fail,
            expected_result: Err(
                "declared column coupon is in none of the sampled files and on_schema_change = \"fail\"; add it to the data, or remove it from columns",
            ),
        },
        MissingColumnsTestCase {
            description: "fail with nothing missing refuses nothing",
            missing: &[],
            on_schema_change: OnSchemaChange::Fail,
            expected_result: Ok(&[]),
        },
    ];
    for test_case in test_cases {
        let missing: Vec<String> = test_case
            .missing
            .iter()
            .map(|name| (*name).to_owned())
            .collect();
        let warned =
            missing_columns_warnings(&missing, FILES_MISSING_COLUMN, test_case.on_schema_change);
        let actual = warned
            .as_ref()
            .map(|lines| lines.iter().map(String::as_str).collect::<Vec<&str>>())
            .map_err(String::as_str);
        assert_eq!(
            actual,
            test_case.expected_result.map(<[&str]>::to_vec),
            "{}",
            test_case.description
        );
    }
}
