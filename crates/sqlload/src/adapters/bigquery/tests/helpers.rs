use crate::adapters::bigquery::models::BigQuerySql;
use crate::adapters::contract::models::TableName;
use crate::adapters::contract::types::SqlAdapter;

/// `` `p`.`raw`.`orders` ``'s name.
pub(crate) fn orders() -> TableName {
    TableName {
        database: Some("p".to_owned()),
        schema: "raw".to_owned(),
        table: "orders".to_owned(),
    }
}

/// A planned column `name` of `column_type`, mapped from the source.
pub(crate) fn desired(
    name: &str,
    column_type: crate::column_types::models::ColumnType,
) -> crate::schema_plan::models::DesiredColumn {
    crate::schema_plan::models::DesiredColumn {
        name: name.to_owned(),
        column_type,
        origin: crate::schema_plan::models::ColumnOrigin::Source,
    }
}

/// A batch of the named `columns`.
pub(crate) fn batch_of(
    columns: Vec<(&str, arrow_array::ArrayRef)>,
) -> Result<arrow_array::RecordBatch, String> {
    arrow_array::RecordBatch::try_from_iter(columns).map_err(|error| error.to_string())
}

/// Each column of `batch` as `name: type = value|value`, NULLs as `null`, columns joined by `; `.
pub(crate) fn shown(batch: &arrow_array::RecordBatch) -> Result<String, String> {
    let options = arrow_cast::display::FormatOptions::default().with_null("null");
    let mut shown: Vec<String> = Vec::new();
    for (field, array) in batch.schema().fields().iter().zip(batch.columns()) {
        let formatter = arrow_cast::display::ArrayFormatter::try_new(array, &options)
            .map_err(|error| error.to_string())?;
        let values: Vec<String> = (0..array.len())
            .map(|row| formatter.value(row).to_string())
            .collect();
        shown.push(format!(
            "{}: {} = {}",
            field.name(),
            field.data_type(),
            values.join("|")
        ));
    }
    Ok(shown.join("; "))
}

/// Ids 0 to `rows - 1`, each with a note of `note_bytes` `x`s.
pub(crate) fn noted_ids(rows: i64, note_bytes: usize) -> Result<arrow_array::RecordBatch, String> {
    let note = "x".repeat(note_bytes);
    batch_of(vec![
        (
            "id",
            std::sync::Arc::new(arrow_array::Int64Array::from_iter_values(0..rows)),
        ),
        (
            "note",
            std::sync::Arc::new(arrow_array::StringArray::from_iter_values(
                (0..rows).map(|_| note.as_str()),
            )),
        ),
    ])
}

/// The ids `requests` decode back to, read as Arrow IPC from each one's schema and rows, as `first..=last (count)`.
pub(crate) fn decoded_ids(
    requests: &[(crate::bigquery_api::models::AppendRowsRequest, usize)],
) -> Result<String, String> {
    let mut ids: Vec<i64> = Vec::new();
    for (request, _) in requests {
        let data = request.arrow_rows.clone().unwrap_or_default();
        let mut bytes = data.writer_schema.unwrap_or_default().serialized_schema;
        bytes.extend(data.rows.unwrap_or_default().serialized_record_batch);
        let reader = arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None)
            .map_err(|error| error.to_string())?;
        for decoded in reader {
            let decoded = decoded.map_err(|error| error.to_string())?;
            let column = arrow_array::cast::AsArray::as_primitive::<arrow_array::types::Int64Type>(
                decoded.column(0),
            );
            ids.extend(column.values().iter().copied());
        }
    }
    Ok(format!(
        "{}..={} ({})",
        ids.first().copied().unwrap_or(-1),
        ids.last().copied().unwrap_or(-1),
        ids.len()
    ))
}

/// A list of `decimal(10,2)` values per row, given as hundredths; `None` is a NULL list or a NULL element.
pub(crate) fn decimal_lists(
    rows: Vec<Option<Vec<Option<i128>>>>,
) -> Result<arrow_array::ListArray, String> {
    use arrow_array::Array;
    use arrow_array::cast::AsArray;
    let lists =
        arrow_array::ListArray::from_iter_primitive::<arrow_array::types::Decimal128Type, _, _>(
            rows,
        );
    let values = lists
        .values()
        .as_primitive::<arrow_array::types::Decimal128Type>()
        .clone()
        .with_precision_and_scale(10, 2)
        .map_err(|error| error.to_string())?;
    arrow_array::ListArray::try_new(
        std::sync::Arc::new(arrow_schema::Field::new(
            "item",
            values.data_type().clone(),
            true,
        )),
        lists.offsets().clone(),
        std::sync::Arc::new(values),
        lists.nulls().cloned(),
    )
    .map_err(|error| error.to_string())
}

/// A BigQuery layout: partitioned by `partition_by` (none when empty), clustered by `cluster_by`, and with `require_partition_filter` when `filtered`.
pub(crate) fn layout_of(
    partition_by: &str,
    cluster_by: &[&str],
    filtered: bool,
) -> crate::loader::models::TableLayout {
    crate::loader::models::TableLayout {
        partition_by: (!partition_by.is_empty()).then(|| partition_by.to_owned()),
        cluster_by: (!cluster_by.is_empty()).then(|| names(cluster_by)),
        table_settings: filtered
            .then(|| {
                (
                    "require_partition_filter".to_owned(),
                    crate::project::models::LayoutSetting::Bool(true),
                )
            })
            .into_iter()
            .collect(),
        ..crate::loader::models::TableLayout::default()
    }
}

/// `orders`' build table, `` `p`.`raw`.`orders__sqlload_staging_load1` ``.
pub(crate) fn orders_build() -> TableName {
    TableName {
        table: "orders__sqlload_staging_load1".to_owned(),
        ..orders()
    }
}

/// `names` as owned strings.
pub(crate) fn names(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| (*name).to_owned()).collect()
}

/// A merge on `key`, without dedupe.
pub(crate) fn merge_on(key: &[&str]) -> crate::adapters::contract::models::WriteMode {
    crate::adapters::contract::models::WriteMode::Merge {
        unique_key: names(key),
        not_null_keys: Vec::new(),
        dedupe: None,
    }
}

/// `raw.<table>`, named without a project as a target without `database` names it.
fn raw(table: &str) -> TableName {
    TableName {
        database: None,
        schema: "raw".to_owned(),
        table: table.to_owned(),
    }
}

/// The cursor probe the adapter renders for cursor `column` of `column_type` on `raw.<table>`, partitioned by `day` with `require_partition_filter`.
pub(crate) fn cursor_probe(
    table: &str,
    column: &str,
    column_type: &crate::column_types::models::ColumnType,
) -> String {
    let probe = BigQuerySql.render_max_cursor(&crate::adapters::contract::models::CursorQuery {
        table: &raw(table),
        column,
        coalesce: &[],
        column_type,
        lookback: None,
        scope: &[],
        layout: &layout_of("day", &[], true),
    });
    probe.map(|read| read.sql).unwrap_or_default()
}

/// The row check alone the adapter renders for `raw.orders`, laid out as [`cursor_probe`]'s tables are.
pub(crate) fn rows_probe() -> String {
    BigQuerySql.render_table_rows(&raw("orders"), (&[], &layout_of("day", &[], true)))
}

/// Run `body` to completion on a fresh runtime.
pub(crate) fn block_on<T>(
    body: impl std::future::Future<Output = Result<T, String>>,
) -> Result<T, String> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| error.to_string())?
        .block_on(body)
}

/// A fake BigQuery project holding `raw.orders` (three rows whose `day`, `id` and `loaded_at` are greatest in different rows), `raw.blank` (a row whose cursors are NULL) and an empty `raw.empty`, each partitioned by `day` with `require_partition_filter`; and a client signed in to it.
pub(crate) async fn probed_project() -> Result<
    (
        sqlload_testkit::fake_bigquery::models::FakeBigQuery,
        crate::bigquery_api::models::BigQueryClient,
    ),
    String,
> {
    let fake =
        sqlload_testkit::fake_bigquery::main::start_fake_bigquery::start_fake_bigquery().await?;
    let rows = [
        (
            "raw.orders",
            vec![
                serde_json::json!({ "id": "9", "day": "2026-01-03", "loaded_at": "2026-01-01T00:00:00Z" }),
                serde_json::json!({ "id": "10", "day": "2026-01-10", "loaded_at": "2026-01-01T12:00:00Z" }),
                serde_json::json!({ "id": "2", "day": "2026-01-02", "loaded_at": "2026-01-02T00:00:00Z" }),
            ],
        ),
        (
            "raw.blank",
            vec![serde_json::json!({ "id": "1", "day": null, "loaded_at": null })],
        ),
        ("raw.empty", Vec::new()),
    ];
    for (table, placed) in rows {
        fake.place_table(
            table,
            &[("id", "INT64"), ("day", "DATE"), ("loaded_at", "TIMESTAMP")],
        );
        fake.lay_out(
            table,
            "PARTITION BY `day` OPTIONS (require_partition_filter = TRUE)",
        );
        fake.place_rows(table, &placed);
    }
    let client = fake_client(&fake)?;
    Ok((fake, client))
}

/// A client signed in to `fake`'s project.
pub(crate) fn fake_client(
    fake: &sqlload_testkit::fake_bigquery::models::FakeBigQuery,
) -> Result<crate::bigquery_api::models::BigQueryClient, String> {
    Ok(crate::bigquery_api::models::BigQueryClient::new(
        sqlload_auth::http::main::http_client::build_http_client(
            &sqlload_auth::http::models::ConnectionCounter::default(),
        )
        .map_err(|error| error.to_string())?,
        ("fake-project", Some("EU")),
        sqlload_auth::google_identity::main::google_credentials::google_credentials(
            Some(&sqlload_auth::auth::models::Secret(fake.key_json.clone())),
            None,
            &|_| None,
        )?,
        (Some(&fake.base_url), Some(&fake.storage_url)),
    ))
}

/// `raw.orders` holding one row and its build table holding two, both `id INT64`, in a new fake project whose `raw.orders` has `bindings`, if any; then the statements of a swap of `orders` from its build table (a relayout when `relayout`) run through SQLLoad's own client, signed in as an identity that may set IAM policies unless `denies_set`: the error they failed with (`""` for none), the bindings `raw.orders` holds after, its rows, and each IAM call with how many of the swap's statements ran before it.
pub(crate) async fn swapped_policy(
    bindings: Option<serde_json::Value>,
    (relayout, denies_set): (bool, bool),
) -> Result<(String, serde_json::Value, usize, Vec<String>), String> {
    use crate::adapters::contract::types::SqlAdapter;
    let fake =
        sqlload_testkit::fake_bigquery::main::start_fake_bigquery::start_fake_bigquery().await?;
    fake.place_table("raw.orders", &[("id", "INT64")]);
    fake.place_rows("raw.orders", &[serde_json::json!({"id": "1"})]);
    let build = orders_build();
    let build_key = format!("raw.{}", build.table);
    fake.place_table(&build_key, &[("id", "INT64")]);
    fake.place_rows(
        &build_key,
        &[
            serde_json::json!({"id": "2"}),
            serde_json::json!({"id": "3"}),
        ],
    );
    bindings
        .into_iter()
        .for_each(|bindings| fake.grant("raw.orders", bindings));
    fake.state.lock().denies_set_iam_policy = denies_set;
    let destination = crate::adapters::bigquery::models::BigQueryDestination {
        link: crate::adapters::bigquery::models::BigQueryLink::Api(Box::new(fake_client(&fake)?)),
        project: "p".to_owned(),
        ddl: Default::default(),
    };
    let layout = crate::loader::models::TableLayout {
        relayout,
        ..crate::loader::models::TableLayout::default()
    };
    let statements =
        crate::adapters::bigquery::models::BigQuerySql.render_swap(&orders(), &build, &[], &layout);
    let error = crate::adapters::bigquery::main::session::_run_statements::run_statements(
        &destination,
        &statements,
    )
    .await
    .err()
    .map(|error| error.to_string())
    .unwrap_or_default();
    let calls: Vec<String> = (fake.state.lock().iam_calls.iter())
        .map(|(ran, call)| format!("{call} after {ran} statements"))
        .collect();
    Ok((
        error,
        fake.bindings("raw.orders"),
        fake.rows("raw.orders").len(),
        calls,
    ))
}

/// `statement`'s answer from BigQuery, its values joined by `;`, or the error it fails with.
pub(crate) async fn fake_answer(
    client: &crate::bigquery_api::models::BigQueryClient,
    statement: &str,
) -> Result<String, String> {
    crate::bigquery_api::main::jobs::run_query::run_query(client, statement)
        .await
        .map(|rows| {
            let values: Vec<String> = rows.rows.into_iter().flatten().flatten().collect();
            values.join(";")
        })
        .map_err(|error| error.to_string())
}
