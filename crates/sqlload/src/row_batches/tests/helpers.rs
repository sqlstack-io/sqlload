use std::sync::Arc;

use arrow_array::builder::{Float64Builder, Int32Builder, ListBuilder};
use arrow_array::{
    ArrayRef, Float32Array, Int8Array, LargeStringArray, RecordBatch, StringArray, StructArray,
    TimestampNanosecondArray, UInt64Array, new_null_array,
};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef};

use crate::column_types::constants::ARROW_TYPE_METADATA_KEY;
use crate::row_batches::main::columns_batch::columns_batch;
use crate::row_batches::main::conform_batch::conform_batch;
use crate::row_batches::main::flatten_batch::flatten_batch;
use crate::row_batches::main::json_rows::json_rows;
use crate::row_batches::main::merge_schema::merge_schema;
use crate::row_batches::main::projection::projection;
use crate::row_batches::main::settled_schema::settled_schema;
use crate::row_batches::models::NonFinite;
use crate::row_batches::models::{FieldSpec, JsonLayout, JsonRead};
use crate::row_batches::tests::test_types::{
    FlattenBatchTestCase, JsonRowsTestCase, ProjectionTestCase,
};

/// `batch` as `name:type,... / v|v|...; ...`, with `(json)` after JSON columns and `NULL` for nulls.
pub(crate) fn render(batch: &RecordBatch) -> String {
    let schema = batch.schema();
    let fields: Vec<String> = schema
        .fields()
        .iter()
        .map(|field| {
            let marker = field
                .metadata()
                .get(ARROW_TYPE_METADATA_KEY)
                .map_or(String::new(), |kind| format!("({kind})"));
            format!("{}:{}{marker}", field.name(), field.data_type())
        })
        .collect();
    let options = FormatOptions::default().with_null("NULL");
    let formatters: Vec<ArrayFormatter<'_>> = batch
        .columns()
        .iter()
        .map(|column| ArrayFormatter::try_new(column.as_ref(), &options))
        .collect::<Result<_, _>>()
        .unwrap_or_default();
    let rows: Vec<String> = (0..batch.num_rows())
        .map(|row| {
            formatters
                .iter()
                .map(|formatter| formatter.value(row).to_string())
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect();
    format!("{} / {}", fields.join(","), rows.join("; "))
}

/// The batches `json_rows` produces for the test case, rendered.
pub(crate) fn read_json(test_case: &JsonRowsTestCase) -> Result<Vec<String>, String> {
    let read = JsonRead {
        layout: test_case.layout,
        path: test_case.path.map(str::to_owned),
        batch_rows: test_case.batch_rows,
        projection: None,
    };
    let mut batches: Vec<String> = Vec::new();
    json_rows(test_case.text.as_bytes(), &read, &mut |columns| {
        batches.push(render(&columns_batch(columns, false)?));
        Ok(())
    })?;
    Ok(batches)
}

/// The batches `json_rows` produces for the projection test case, rendered; a projection that can't be built is its error.
pub(crate) fn read_projected(test_case: &ProjectionTestCase) -> Result<Vec<String>, String> {
    let fields: Option<Vec<FieldSpec>> = test_case
        .fields
        .map(|text| serde_json::from_str(text).map_err(|error| error.to_string()))
        .transpose()?;
    let read = JsonRead {
        layout: test_case.layout,
        path: None,
        batch_rows: test_case.batch_rows,
        projection: projection(fields.as_deref(), test_case.keep_record)?,
    };
    let mut batches: Vec<String> = Vec::new();
    json_rows(test_case.text.as_bytes(), &read, &mut |columns| {
        batches.push(render(&columns_batch(columns, false)?));
        Ok(())
    })?;
    Ok(batches)
}

/// The NDJSON `texts` read as batches, merged, settled and cast to one schema, rendered as one batch.
pub(crate) fn merged_table(texts: &[&str]) -> Result<String, String> {
    let read = JsonRead {
        layout: JsonLayout::Lines,
        path: None,
        batch_rows: usize::MAX,
        projection: None,
    };
    let mut batches: Vec<RecordBatch> = Vec::new();
    for text in texts {
        json_rows(text.as_bytes(), &read, &mut |columns| {
            batches.push(columns_batch(columns, false)?);
            Ok(())
        })?;
    }
    let merged = batches.iter().fold(Schema::empty(), |seen, batch| {
        merge_schema(&seen, &batch.schema())
    });
    let schema: SchemaRef = Arc::new(settled_schema(&merged));
    let conformed: Vec<RecordBatch> = batches
        .iter()
        .map(|batch| conform_batch(batch, (&schema, NonFinite::Refuse)))
        .collect::<Result<_, String>>()?;
    let table = arrow_select::concat::concat_batches(&schema, &conformed)
        .map_err(|error| error.to_string())?;
    Ok(render(&table))
}

/// Narrow ints and floats, large strings, u64 values in and beyond i64, and nanosecond timestamps with an offset.
pub(crate) fn widths() -> RecordBatch {
    let columns: Vec<(&str, ArrayRef)> = vec![
        ("i", Arc::new(Int8Array::from(vec![Some(1), None]))),
        ("f", Arc::new(Float32Array::from(vec![0.5, 1.25]))),
        ("s", Arc::new(LargeStringArray::from(vec!["a", "b"]))),
        ("u", Arc::new(UInt64Array::from(vec![1, 2]))),
        ("big", Arc::new(UInt64Array::from(vec![1, u64::MAX]))),
        (
            "t",
            Arc::new(
                TimestampNanosecondArray::from(vec![1_700_000_000_123_456_789, 0])
                    .with_timezone("+01:00"),
            ),
        ),
    ];
    RecordBatch::try_from_iter(columns)
        .unwrap_or_else(|_| RecordBatch::new_empty(Arc::new(Schema::empty())))
}

/// A list column and a struct column, with a null list.
pub(crate) fn nested() -> RecordBatch {
    let mut list = ListBuilder::new(Int32Builder::new());
    list.values().append_value(1);
    list.values().append_value(2);
    list.append(true);
    list.append(false);
    let inner: ArrayRef = Arc::new(LargeStringArray::from(vec![Some("x\"y"), None]));
    let record = StructArray::from(vec![(
        Arc::new(Field::new("k", DataType::LargeUtf8, true)),
        inner,
    )]);
    let columns: Vec<(&str, ArrayRef)> =
        vec![("l", Arc::new(list.finish())), ("r", Arc::new(record))];
    RecordBatch::try_from_iter(columns)
        .unwrap_or_else(|_| RecordBatch::new_empty(Arc::new(Schema::empty())))
}

/// A list of doubles, `[1.5]` then `[1.5, NaN]`.
pub(crate) fn nan_list() -> RecordBatch {
    let mut list = ListBuilder::new(Float64Builder::new());
    list.values().append_value(1.5);
    list.append(true);
    list.values().append_value(1.5);
    list.values().append_value(f64::NAN);
    list.append(true);
    let columns: Vec<(&str, ArrayRef)> = vec![("l", Arc::new(list.finish()))];
    RecordBatch::try_from_iter(columns)
        .unwrap_or_else(|_| RecordBatch::new_empty(Arc::new(Schema::empty())))
}

/// A struct with a 32-bit float field, `{x: 1}` then `{x: -inf}`.
pub(crate) fn infinite_record() -> RecordBatch {
    let inner: ArrayRef = Arc::new(Float32Array::from(vec![1.0, f32::NEG_INFINITY]));
    let record = StructArray::from(vec![(
        Arc::new(Field::new("x", DataType::Float32, true)),
        inner,
    )]);
    let columns: Vec<(&str, ArrayRef)> = vec![("r", Arc::new(record))];
    RecordBatch::try_from_iter(columns)
        .unwrap_or_else(|_| RecordBatch::new_empty(Arc::new(Schema::empty())))
}

/// One column of Arrow's null type.
pub(crate) fn all_null() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Null, true)]));
    let arrays: Vec<ArrayRef> = vec![new_null_array(&DataType::Null, 2)];
    RecordBatch::try_new(schema, arrays)
        .unwrap_or_else(|_| RecordBatch::new_empty(Arc::new(Schema::empty())))
}

/// The NDJSON `test_case.rows` read as one batch, then flattened as the case says; the rendered batch, or the error.
pub(crate) fn flattened(test_case: &FlattenBatchTestCase) -> Result<String, String> {
    let read = JsonRead {
        layout: JsonLayout::Lines,
        path: None,
        batch_rows: usize::MAX,
        projection: None,
    };
    let mut batches: Vec<RecordBatch> = Vec::new();
    json_rows(test_case.rows.as_bytes(), &read, |columns| {
        batches.push(columns_batch(columns, false)?);
        Ok(())
    })?;
    let batch = batches.first().ok_or("no rows")?;
    let rule = crate::row_batches::models::Flatten {
        excluded: crate::row_batches::models::ExcludePatterns::new(
            test_case
                .excluded
                .iter()
                .map(|pattern| (*pattern).to_owned())
                .collect(),
        )
        .map_err(|error| error.to_string())?,
        ..flatten_rule(
            (test_case.flatten)(),
            (test_case.keep, test_case.pinned),
            (
                test_case.max_depth,
                crate::load_naming::models::Naming::SnakeCase,
            ),
        )
    };
    flatten_batch(batch, &rule).map(|batch| render(&batch))
}

/// The map `column` names, flattened at `flatten` with NaN and infinities as `nonfinite` says: `m`, text to doubles, `{a: 1.5, b: NaN}`, NULL, `{a: inf, c: -inf}`; `s`, text to lists of doubles, `{v: [1, NaN]}`, NULL, `{}`; `n`, text to maps of text to doubles, `{k: {x: NaN}}`, `{k: {x: 2}}`, NULL; or `d`, text to dictionary-encoded doubles, `{x: NaN}`, `{x: 2}`; the rendered batch, or the error.
pub(crate) fn flattened_maps(
    column: &str,
    flatten: &[&str],
    nonfinite: NonFinite,
) -> Result<String, String> {
    use arrow_array::builder::{MapBuilder, StringBuilder};
    let mut floats = MapBuilder::new(None, StringBuilder::new(), Float64Builder::new());
    for (key, value) in [("a", 1.5), ("b", f64::NAN)] {
        floats.keys().append_value(key);
        floats.values().append_value(value);
    }
    floats.append(true).map_err(|error| error.to_string())?;
    floats.append(false).map_err(|error| error.to_string())?;
    for (key, value) in [("a", f64::INFINITY), ("c", f64::NEG_INFINITY)] {
        floats.keys().append_value(key);
        floats.values().append_value(value);
    }
    floats.append(true).map_err(|error| error.to_string())?;
    let mut lists = MapBuilder::new(
        None,
        StringBuilder::new(),
        ListBuilder::new(Float64Builder::new()),
    );
    lists.keys().append_value("v");
    lists.values().values().append_value(1.0);
    lists.values().values().append_value(f64::NAN);
    lists.values().append(true);
    lists.append(true).map_err(|error| error.to_string())?;
    lists.append(false).map_err(|error| error.to_string())?;
    lists.append(true).map_err(|error| error.to_string())?;
    let mut maps = MapBuilder::new(
        None,
        StringBuilder::new(),
        MapBuilder::new(None, StringBuilder::new(), Float64Builder::new()),
    );
    for value in [f64::NAN, 2.0] {
        maps.keys().append_value("k");
        maps.values().keys().append_value("x");
        maps.values().values().append_value(value);
        maps.values()
            .append(true)
            .map_err(|error| error.to_string())?;
        maps.append(true).map_err(|error| error.to_string())?;
    }
    maps.append(false).map_err(|error| error.to_string())?;
    let mut encoded = MapBuilder::new(
        None,
        StringBuilder::new(),
        arrow_array::builder::PrimitiveDictionaryBuilder::<
            arrow_array::types::Int32Type,
            arrow_array::types::Float64Type,
        >::new(),
    );
    for value in [f64::NAN, 2.0] {
        encoded.keys().append_value("x");
        encoded.values().append_value(value);
        encoded.append(true).map_err(|error| error.to_string())?;
    }
    let all: [(&str, ArrayRef); 4] = [
        ("m", Arc::new(floats.finish())),
        ("s", Arc::new(lists.finish())),
        ("n", Arc::new(maps.finish())),
        ("d", Arc::new(encoded.finish())),
    ];
    let columns: Vec<(&str, ArrayRef)> = all
        .into_iter()
        .filter(|(name, _)| *name == column)
        .collect();
    let batch = RecordBatch::try_from_iter(columns).map_err(|error| error.to_string())?;
    let rule = crate::row_batches::models::Flatten {
        nonfinite,
        ..flatten_rule(
            paths(flatten),
            (&[], &[]),
            (1000, crate::load_naming::models::Naming::SnakeCase),
        )
    };
    flatten_batch(&batch, &rule).map(|batch| render(&batch))
}

/// The flatten rule flattening `objects`, keeping `keep` whole and refusing to flatten `pinned`, down to `max_depth`, matching names as `naming` does.
pub(crate) fn flatten_rule(
    objects: crate::row_batches::models::FlattenObjects,
    (keep, pinned): (&[&str], &[(&str, &str)]),
    (max_depth, naming): (u32, crate::load_naming::models::Naming),
) -> crate::row_batches::models::Flatten {
    crate::row_batches::models::Flatten {
        objects,
        keep: keep.iter().map(|name| (*name).to_owned()).collect(),
        pinned: pinned
            .iter()
            .map(|(name, column_type)| ((*name).to_owned(), (*column_type).to_owned()))
            .collect(),
        max_depth,
        naming,
        excluded: crate::row_batches::models::ExcludePatterns::default(),
        as_text: false,
        nonfinite: NonFinite::Refuse,
    }
}

/// The objects at the dotted `paths`.
pub(crate) fn paths(paths: &[&str]) -> crate::row_batches::models::FlattenObjects {
    crate::row_batches::models::FlattenObjects::Paths(
        paths.iter().map(|path| (*path).to_owned()).collect(),
    )
}

/// `texts` converted by [`json_lists`](crate::row_batches::main::json_lists::json_lists) to lists of `element`, joined by `|` with NULL as `null`; an error up to its first `: `.
pub(crate) fn shown_json_lists(
    texts: &[Option<&str>],
    element: &crate::column_types::models::ColumnType,
) -> Result<String, String> {
    let texts: arrow_array::ArrayRef =
        std::sync::Arc::new(arrow_array::StringArray::from(texts.to_vec()));
    let list_type = crate::column_types::main::arrow_field::arrow_field(
        "",
        &crate::column_types::models::ColumnType::Array(Box::new(element.clone())),
    )
    .ok_or("no Arrow list type")?
    .data_type()
    .clone();
    let cut = |error: String| error.split(": ").next().unwrap_or_default().to_owned();
    let lists =
        crate::row_batches::main::json_lists::json_lists(&texts, &list_type).map_err(cut)?;
    let options = arrow_cast::display::FormatOptions::default().with_null("null");
    let formatter = arrow_cast::display::ArrayFormatter::try_new(lists.as_ref(), &options)
        .map_err(|error| error.to_string())?;
    Ok((0..lists.len())
        .map(|row| formatter.value(row).to_string())
        .collect::<Vec<_>>()
        .join("|"))
}

/// `test_case`'s rows split by [`unnest_batch`](crate::row_batches::main::unnest_batch::unnest_batch) into `orders` and its child tables under SQLLoad's naming: the parent rendered, then each child as `table = rendered`.
pub(crate) fn unnested(
    test_case: &crate::row_batches::tests::test_types::UnnestBatchTestCase,
) -> Result<Vec<String>, String> {
    let read = JsonRead {
        layout: JsonLayout::Lines,
        path: None,
        batch_rows: usize::MAX,
        projection: None,
    };
    let mut batches: Vec<RecordBatch> = Vec::new();
    json_rows(test_case.rows.as_bytes(), &read, |columns| {
        batches.push(columns_batch(columns, false)?);
        Ok(())
    })?;
    let batch = batches.first().ok_or("no rows")?;
    let ids: Vec<String> = test_case.ids.iter().map(|id| (*id).to_owned()).collect();
    let roots: Option<Vec<String>> = test_case
        .roots
        .map(|roots| roots.iter().map(|id| (*id).to_owned()).collect());
    let unnest = (test_case.unnest)();
    let flatten = crate::row_batches::models::Flatten {
        objects: (test_case.flatten)(),
        max_depth: test_case.max_depth,
        naming: crate::load_naming::models::Naming::Source,
        ..crate::row_batches::models::Flatten::default()
    };
    let request = crate::row_batches::models::UnnestRequest {
        table: "orders",
        unnest: &unnest,
        max_depth: test_case.max_depth,
        naming: crate::load_naming::models::Naming::Source,
        compat: crate::load_naming::models::Compat::Sqlload,
        name_limit: None,
        flatten: &flatten,
        live: &[],
        ids: &ids,
        roots: roots.as_deref(),
        nonfinite: crate::row_batches::models::NonFinite::Refuse,
    };
    let mut choices: crate::row_batches::types::ListChoices = test_case
        .chosen
        .iter()
        .map(|(path, chosen)| ((*path).to_owned(), *chosen))
        .collect();
    let split =
        crate::row_batches::main::unnest_batch::unnest_batch(batch, &request, &mut choices)?;
    let mut shown = vec![render(&split.parent)];
    shown.extend(
        split
            .children
            .iter()
            .map(|child| format!("{} = {}", child.table, render(&child.batch))),
    );
    let chosen: Vec<String> = choices
        .iter()
        .map(|(path, chosen)| format!("{path}={chosen}"))
        .collect();
    shown.extend(
        (unnest == crate::row_batches::models::Unnest::All)
            .then(|| format!("chosen: {}", chosen.join(","))),
    );
    Ok(shown)
}

/// `unnest` naming `items`, `items.parts` and `tags`.
pub(crate) fn items_parts_tags() -> crate::row_batches::models::Unnest {
    crate::row_batches::models::Unnest::Paths(vec![
        "items".to_owned(),
        "items.parts".to_owned(),
        "tags".to_owned(),
    ])
}

/// `unnest = "all"`.
pub(crate) fn every_list() -> crate::row_batches::models::Unnest {
    crate::row_batches::models::Unnest::All
}

/// `unnest` naming `tags` alone.
pub(crate) fn tags_only() -> crate::row_batches::models::Unnest {
    crate::row_batches::models::Unnest::Paths(vec!["tags".to_owned()])
}

/// `test_case`'s `items` and `notes`, `json` columns holding Snowflake's tokens as SQLLoad writes them when a table unnests, split with `items` unnested; the parent rendered, then each child as `table = rendered`.
pub(crate) fn token_split(
    test_case: &crate::row_batches::tests::test_types::TokenSplitTestCase,
) -> Result<Vec<String>, String> {
    let json = |name: &str| {
        Field::new(name, DataType::Utf8, true).with_metadata(std::collections::HashMap::from([(
            ARROW_TYPE_METADATA_KEY.to_owned(),
            crate::column_types::models::ColumnType::Json.to_string(),
        )]))
    };
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(test_case.items.to_vec())),
        Arc::new(StringArray::from(test_case.notes.to_vec())),
    ];
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![json("items"), json("notes")])),
        columns,
    )
    .map_err(|error| error.to_string())?;
    let ids: Vec<String> = (1..=batch.num_rows())
        .map(|row| format!("P{row}"))
        .collect();
    let unnest = crate::row_batches::models::Unnest::Paths(vec!["items".to_owned()]);
    let flatten = crate::row_batches::models::Flatten::default();
    let request = crate::row_batches::models::UnnestRequest {
        table: "orders",
        unnest: &unnest,
        max_depth: test_case.max_depth,
        naming: crate::load_naming::models::Naming::Source,
        compat: crate::load_naming::models::Compat::Sqlload,
        name_limit: None,
        flatten: &flatten,
        live: &[],
        ids: &ids,
        roots: None,
        nonfinite: test_case.nonfinite,
    };
    let split = crate::row_batches::main::unnest_batch::unnest_batch(
        &batch,
        &request,
        &mut crate::row_batches::types::ListChoices::default(),
    )?;
    let mut shown = vec![render(&split.parent)];
    shown.extend(
        split
            .children
            .iter()
            .map(|child| format!("{} = {}", child.table, render(&child.batch))),
    );
    Ok(shown)
}
