use crate::adapters::contract::models::{MergeDedupe, WriteMode};
use crate::column_parse::main::column_parse::column_parse;
use std::collections::{BTreeSet, HashMap};

use arrow_cast::display::{ArrayFormatter, FormatOptions};

use arrow_schema::{DataType, Field, Schema, TimeUnit};

use crate::column_types::constants::ARROW_TYPE_METADATA_KEY;
use crate::file_store::errors::StoreError;
use crate::files_source::models::{FilesEncoding, FilesRead, FilesTable, TextChecks};
use crate::loader::_helpers::python::child_paths;
use crate::loader::_helpers::python::{
    YieldedData, inferred_table, python_tables, source_spelling,
};
use crate::loader::_helpers::resolve::resolve_tables;
use crate::loader::_helpers::specs::declared_fields;
use crate::loader::_helpers::table_plan::reader_offer;
use crate::loader::errors::LoaderError;
use crate::loader::models::{DestinationPlace, FilesSource, TableSpec, TableTransform};
use crate::loader::tests::test_types::{
    BigQueryReaderTestCase, ChildPathsTestCase, CursorlessFixTestCase, DeclaredProblemsTestCase,
    GcsReaderTestCase, InferredTableTestCase, ItemSpec, OlderFilesTestCase, ReloadOrderTestCase,
    ResolvedNameTestCase, SelectedReaderTestCase, SourceSpellingTestCase, TransformReaderTestCase,
    WriteRefusalTestCase,
};
#[cfg(feature = "duckdb")]
use crate::loader::tests::test_types::{
    CancelledLoadTestCase, CancelledReplaceTestCase, ConnectedDestinationTestCase,
    ExistingTableLoad, ExistingTableTestCase, MergeRebuildTestCase, NullCursorTestCase,
    ResolvedDestinationTestCase,
};
use crate::plan_text::models::{PlanDetail, PlanItem};
use crate::postgres_source::models::{PgType, SourceColumn, SourceTable};
use crate::project::main::parse_python_project::parse_python_project;
use crate::python_sources::models::PythonSource;
use crate::routing::models::{FileFormat, FileSet, Route, Step, Store};
use crate::schema_plan::models::LiveColumn;
use crate::store_paths::models::{HmacKey, Location, StoreKind};
use sqlload_auth::auth::models::Secret;
use sqlload_auth::http::errors::ApiError;

/// The columns of the inferred table, as `name:type` joined by commas.
pub(crate) fn inferred_columns(test_case: &InferredTableTestCase) -> String {
    let planned = SourceTable {
        comment: None,
        schema: String::new(),
        name: "t".to_owned(),
        columns: test_case
            .planned
            .iter()
            .map(|name| SourceColumn {
                name: (*name).to_owned(),
                postgres_type: "python".to_owned(),
                pg_type: PgType::Other,
                column_type: Ok(crate::column_types::models::ColumnType::Text),
                nullable: true,
                source_spelling: None,
                repeat_of: None,
            })
            .collect(),
        primary_key: Vec::new(),
        indexed_columns: Vec::new(),
        estimated_rows: -1,
        estimated_bytes: -1,
        split_pages: None,
        listed_keys: Vec::new(),
        other_location: None,
    };
    let live: Vec<LiveColumn> = test_case
        .live
        .iter()
        .map(|(name, column_type)| LiveColumn {
            name: (*name).to_owned(),
            column_type: column_type.clone(),
            fraction_digits: None,
            held_by: None,
        })
        .collect();
    let live = Some(live.as_slice()).filter(|live| !live.is_empty());
    let declared: Vec<String> = test_case
        .declared
        .iter()
        .map(|name| (*name).to_owned())
        .collect();
    let null_columns: BTreeSet<String> = test_case
        .null_columns
        .iter()
        .map(|name| (*name).to_owned())
        .collect();
    let schema = (test_case.schema)();
    let data = YieldedData {
        schema: &schema,
        null_columns: &null_columns,
        settled: true,
        rows: 1,
    };
    inferred_table(
        (&planned, crate::load_naming::models::Compat::Sqlload),
        &declared,
        &data,
        live,
    )
    .columns
    .iter()
    .map(|column| {
        format!(
            "{}:{}",
            column.name,
            column
                .column_type
                .as_ref()
                .map_or_else(Clone::clone, ToString::to_string)
        )
    })
    .collect::<Vec<_>>()
    .join(",")
}

/// A crossing's schema: an int, a float, text, a UTC timestamp, a JSON column, an all-NULL column and a metadata column.
pub(crate) fn crossed_schema() -> Schema {
    let json = HashMap::from([(ARROW_TYPE_METADATA_KEY.to_owned(), "json".to_owned())]);
    Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("score", DataType::Float64, true),
        Field::new("code", DataType::Utf8, true),
        Field::new(
            "at",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
        Field::new("meta", DataType::Utf8, true).with_metadata(json),
        Field::new("_sqlload_load_id", DataType::Utf8, true),
    ])
}

/// A schema of one integer column, `code`.
pub(crate) fn integer_code() -> Schema {
    Schema::new(vec![Field::new("code", DataType::Int64, true)])
}

/// The yielded columns `seq` and `kind`, where the live table (on Snowflake) has `SEQ`.
pub(crate) fn lower_case_rows() -> Schema {
    Schema::new(vec![
        Field::new("seq", DataType::Int64, true),
        Field::new("kind", DataType::Utf8, true),
    ])
}

/// The spelling chosen for a live column.
pub(crate) fn spelling(test_case: &SourceSpellingTestCase) -> Result<String, String> {
    let mut spec = python_spec("{}")?;
    spec.warehouse = test_case.warehouse;
    Ok(source_spelling(test_case.stored, &spec))
}

/// A project of one Python source `s` whose table `t` has `settings` (the host's JSON) and a description, loading into DuckDB.
fn python_project(settings: &str) -> Result<crate::project::models::ProjectConfig, String> {
    let mut settings: serde_json::Value =
        serde_json::from_str(settings).map_err(|error| error.to_string())?;
    settings["description"] = serde_json::Value::from("Table t.");
    let sources = format!(
        r#"[{{"name": "s", "module": "s.py", "settings": {{"mask_key": "k", "write_strategy": "replace", "tables": {{"t": {settings}}}}}}}]"#
    );
    let python: Vec<PythonSource> =
        serde_json::from_str(&sources).map_err(|error| error.to_string())?;
    parse_python_project(
        "[connections.wh]\nkind = \"duckdb\"\ndatabase = \":memory:\"\n[targets.dev]\nconnection = \"wh\"\nloader_schema = \"RAW\"\n",
        &|_| None,
        (&python, std::collections::BTreeMap::new()),
    )
    .map_err(|error| error.to_string())
}

/// The spec of Python table `t` with `settings` (the host's JSON) and a description, loading into DuckDB.
pub(crate) fn python_spec(settings: &str) -> Result<TableSpec, String> {
    let project = python_project(settings)?;
    let source = &project.sources["s"];
    let resolved = resolve_tables(&project, "s", &python_tables(source));
    resolved
        .specs
        .into_iter()
        .next()
        .ok_or_else(|| format!("no spec: {:?}", resolved.problems))
}

/// The problems of the declared keys against `rows` of data with `columns`, each `arrived>loaded`, or one name for both.
pub(crate) fn problems_for(test_case: &DeclaredProblemsTestCase) -> Result<String, String> {
    let project = python_project(test_case.settings)?;
    let overrides = &project.sources["s"].tables["t"];
    let planned: std::collections::BTreeMap<String, String> = (python_spec(test_case.settings)?)
        .names
        .columns
        .into_iter()
        .map(|column| (column.source, column.loaded))
        .collect();
    let fields: Vec<(&str, &str, bool)> = (test_case.columns.iter())
        .map(|column| column.split_once('>').unwrap_or((column, column)))
        .map(|(arrived, loaded)| (arrived, loaded, true))
        .collect();
    Ok(
        declared_fields(overrides, &fields, &planned, test_case.rows)
            .err()
            .unwrap_or_default()
            .join("; "),
    )
}

/// `specs` as plan items.
pub(crate) fn plan_items(specs: &[ItemSpec]) -> Vec<PlanItem> {
    specs
        .iter()
        .map(|(name, action, details)| PlanItem {
            name: (*name).to_owned(),
            action: (*action).to_owned(),
            details: details
                .iter()
                .map(|(label, text)| PlanDetail {
                    label: (*label).to_owned(),
                    text: (*text).to_owned(),
                })
                .collect(),
        })
        .collect()
}

/// A warehouse call that failed with `status` and service `code`.
pub(crate) fn status(status: u16, code: &str) -> LoaderError {
    LoaderError::Snowflake(ApiError::Status {
        status,
        code: code.to_owned(),
        message: "m".to_owned(),
    })
}

/// An object store failure.
pub(crate) fn store(source: object_store::Error) -> LoaderError {
    LoaderError::Store(StoreError::Object {
        action: "get",
        key: "k".to_owned(),
        source,
    })
}

/// An object store failure caused by a socket error of `kind`.
pub(crate) fn io_store(kind: std::io::ErrorKind) -> LoaderError {
    store(object_store::Error::Generic {
        store: "S3",
        source: Box::new(std::io::Error::new(kind, "socket")),
    })
}

/// An object store failure whose client reported an HTTP error of `kind`.
pub(crate) fn http_store(kind: object_store::client::HttpErrorKind) -> LoaderError {
    store(object_store::Error::Generic {
        store: "S3",
        source: Box::new(object_store::client::HttpError::new(
            kind,
            std::io::Error::other("http"),
        )),
    })
}

/// A warehouse call whose request could not be built: a header value with a line break, such as a password read with its trailing newline.
pub(crate) fn unbuildable_request() -> LoaderError {
    sqlload_auth::http::main::install_tls_provider::install_tls_provider();
    let built = reqwest::Client::new()
        .get("http://127.0.0.1:1/")
        .header("X-Key", "secret\n")
        .build();
    built.map_or_else(
        |error| LoaderError::Snowflake(ApiError::from(error)),
        |_| LoaderError::Invalid("the request was built".to_owned()),
    )
}

/// `file` (name, version) as the ledger reads it back from the record a merge commits with it.
pub(crate) fn merged_file_round_trip(
    spec: &TableSpec,
    (name, version): (&str, &str),
) -> Result<(String, String), String> {
    let record = crate::loader::_helpers::run_log::merged_record(
        spec,
        ("load-1", 1),
        (vec![format!("{name}|{version}")], 2),
    );
    let text = serde_json::to_string(&record).map_err(|error| error.to_string())?;
    let decoded = crate::run_log::main::decode_runs::decode_runs(&[text]);
    let file = decoded
        .records
        .into_iter()
        .flat_map(|record| record.files)
        .next()
        .ok_or_else(|| format!("no file read back: {:?}", decoded.unreadable))?;
    let loaded = crate::loader::_helpers::run_log::loaded_file(file, true);
    Ok((loaded.name, loaded.version))
}

/// The paths of `test_case`'s files in the order a merge `--reload` applies them.
pub(crate) fn reload_keys(test_case: &ReloadOrderTestCase) -> Vec<String> {
    use crate::file_store::models::StoredFile;
    use crate::files_source::models::{DataFile, LoadedFile};
    let files: Vec<DataFile> = test_case
        .files
        .iter()
        .map(|(folder, key, modified_ms)| DataFile {
            file: StoredFile {
                path: object_store::path::Path::from(format!("{folder}{key}")),
                relative_key: (*key).to_owned(),
                size: 1,
                etag: None,
                modified_ms: *modified_ms,
                member: None,
            },
            nulls: Vec::new(),
            partitions: Vec::new(),
        })
        .collect();
    let merged: Vec<LoadedFile> = test_case
        .merged
        .iter()
        .map(|(name, version)| LoadedFile {
            name: (*name).to_owned(),
            version: (*version).to_owned(),
        })
        .collect();
    let archive = crate::store_paths::models::Location {
        store: crate::store_paths::models::StoreKind::Filesystem {
            root: "/".to_owned(),
        },
        prefix: "done/".to_owned(),
    };
    crate::loader::_helpers::run_log::reload_order(
        files,
        "drop/",
        &merged,
        (
            Some(&archive),
            crate::files_source::models::FilesOrder::Modified,
        ),
    )
    .into_iter()
    .map(|data| data.file.path.to_string())
    .collect()
}

/// A two-row batch with an `id` column and schema metadata through `with_constants`: whether the result equals the batch given, and each of its columns as `name:Arrow type=value,value`; or the error.
pub(crate) fn constants_added(
    constants: &[(&str, crate::column_types::models::ColumnType, &str)],
) -> Result<(bool, String), String> {
    use crate::loader::_helpers::publish::with_constants;
    use arrow_array::{ArrayRef, Int64Array, RecordBatch};
    use std::sync::Arc;

    let schema = Schema::new_with_metadata(
        vec![Field::new("id", DataType::Int64, true)],
        HashMap::from([("origin".to_owned(), "test".to_owned())]),
    );
    let ids: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
    let batch =
        RecordBatch::try_new(Arc::new(schema), vec![ids]).map_err(|error| error.to_string())?;
    let owned: Vec<(String, crate::column_types::models::ColumnType, String)> = constants
        .iter()
        .map(|(name, column_type, value)| {
            ((*name).to_owned(), column_type.clone(), (*value).to_owned())
        })
        .collect();
    let borrowed: Vec<&(String, crate::column_types::models::ColumnType, String)> =
        owned.iter().collect();
    let added = with_constants(&batch, &borrowed)?;
    let options = FormatOptions::default();
    let columns: Result<Vec<String>, String> = added
        .schema()
        .fields()
        .iter()
        .zip(added.columns())
        .map(|(field, array)| {
            let formatter = ArrayFormatter::try_new(array.as_ref(), &options)
                .map_err(|error| error.to_string())?;
            let values: Vec<String> = (0..array.len())
                .map(|row| formatter.value(row).to_string())
                .collect();
            Ok(format!(
                "{}:{}={}",
                field.name(),
                field.data_type(),
                values.join(",")
            ))
        })
        .collect();
    Ok((added == batch, columns?.join(" ")))
}

/// The paths `child_paths` gives the case's live child tables of Python table `s__t`.
pub(crate) fn live_paths(test_case: &ChildPathsTestCase) -> Result<Vec<(String, String)>, String> {
    let mut spec = python_spec("{}")?;
    spec.warehouse = test_case.warehouse;
    spec.naming = test_case.naming;
    spec.child_pinned = test_case
        .pinned
        .iter()
        .map(|key| {
            (
                (*key).to_owned(),
                crate::column_types::models::ColumnType::Text,
            )
        })
        .collect();
    test_case.parent.clone_into(&mut spec.destination.table);
    let tables = test_case
        .tables
        .iter()
        .map(|table| (*table).to_owned())
        .collect();
    Ok(child_paths(&spec, tables))
}

/// What `plan`'s cursor-bounds check says of ODBC table `sales.items` (cursor `updated`) against a stub driver refusing what `test_case` says, and each query it ran, as its filter and bound values.
#[cfg(feature = "odbc")]
pub(crate) fn refused_bounds_runs(
    test_case: &crate::loader::tests::test_types::RefusedBoundsTestCase,
) -> Result<(Option<String>, Vec<String>), String> {
    use crate::adapters::contract::models::BoundParameter;
    use crate::loader::_helpers::table_plan::refused_bounds;
    use crate::loader::_helpers::table_plan::{blocked_table, read_columns};
    use crate::loader::models::ReadWindow;
    use crate::project::main::parse_project::parse_project;
    let project = parse_project(
        &format!(
            "[connections.erp]\nkind = \"odbc\"\nconnection_string = \"Driver=stub\"\n[connections.wh]\nkind = \"duckdb\"\ndatabase = \":memory:\"\n[targets.dev]\nconnection = \"wh\"\nloader_schema = \"raw\"\n[sources.erp]\nkind = \"odbc\"\nconnection = \"erp\"\ndescription = \"ERP.\"\ninclude = [\"sales.items\"]\nwrite_strategy = \"append\"\n{}\n[sources.erp.tables.\"sales.items\"]\ndescription = \"Items.\"\ncursor_column = \"updated\"\n",
            test_case.source_settings
        ),
        &|_| None,
    )
    .map_err(|error| error.to_string())?;
    let table = SourceTable {
        schema: "sales".to_owned(),
        name: "items".to_owned(),
        columns: vec![SourceColumn {
            name: "updated".to_owned(),
            postgres_type: test_case.cursor_type.to_string(),
            pg_type: PgType::Other,
            column_type: Ok(test_case.column_type.clone()),
            nullable: false,
            source_spelling: None,
            repeat_of: None,
        }],
        primary_key: Vec::new(),
        indexed_columns: Vec::new(),
        estimated_rows: -1,
        estimated_bytes: -1,
        split_pages: None,
        comment: None,
        listed_keys: Vec::new(),
        other_location: None,
    };
    let resolved = resolve_tables(&project, "erp", &[table]);
    let spec = resolved
        .specs
        .into_iter()
        .next()
        .ok_or_else(|| format!("no spec: {:?}", resolved.problems))?;
    let mut plan = blocked_table(&spec, Vec::new());
    plan.read_columns = read_columns(&spec).map_err(|problems| problems.join("; "))?;
    plan.window = test_case.from.map(|from| ReadWindow {
        column: "updated".to_owned(),
        from: Some(from.to_owned()),
        to: None,
        inclusive: false,
        maximum: Some(from.to_owned()),
    });
    let mut runs: Vec<String> = Vec::new();
    let stub = async |filter: String, parameters: Vec<BoundParameter>| {
        runs.push(format!("{filter} {parameters:?}"));
        test_case
            .responses
            .get(runs.len() - 1)
            .copied()
            .unwrap_or(Ok(()))
            .map_err(str::to_owned)
    };
    let problem = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| error.to_string())?
        .block_on(refused_bounds(&plan, "erp", stub));
    Ok((problem, runs))
}

/// The route of a table whose source streams rows into Arrow.
pub(crate) fn streamed_route() -> Route {
    Route {
        steps: vec![Step::ReadArrow, Step::DestinationTakesArrow],
        reason: "the source streams rows".to_owned(),
    }
}

/// The route of a table whose files the destination reads where they are, so no row passes through SQLLoad.
pub(crate) fn in_place_files_route() -> Route {
    let files = FileSet {
        store: Store::Local("drop/".to_owned()),
        format: FileFormat::Parquet,
    };
    Route {
        steps: vec![Step::UseFiles(files.clone()), Step::DestinationPulls(files)],
        reason: "the destination reads the files itself".to_owned(),
    }
}

/// The route of a table whose files SQLLoad must read itself, as a column is masked.
pub(crate) fn masked_files_route() -> Route {
    Route {
        steps: vec![
            Step::UseFiles(FileSet {
                store: Store::Local("drop/".to_owned()),
                format: FileFormat::Parquet,
            }),
            Step::FileReader(FileFormat::Parquet),
            Step::DestinationTakesArrow,
        ],
        reason: "SQLLoad reads the files because email is masked with hmac".to_owned(),
    }
}

/// The `unique_key` columns the spec of `test_case`'s table compares with `=` (`not_null_keys`, joined by `, `), or its problems joined by `; `.
pub(crate) fn not_null_keys(
    test_case: &crate::loader::tests::test_types::KeyNullsTestCase,
) -> Result<String, String> {
    use crate::project::main::parse_project::parse_project;
    let project = parse_project(
        &format!(
            "[connections.erp]\nkind = \"postgres\"\nhost = \"localhost\"\nuser = \"u\"\ndbname = \"erp\"\n[connections.wh]\nkind = \"duckdb\"\ndatabase = \":memory:\"\n[targets.dev]\nconnection = \"wh\"\nloader_schema = \"raw\"\n[sources.erp]\nkind = \"postgres\"\nconnection = \"erp\"\ndescription = \"ERP.\"\ninclude = [\"erp.stock\"]\n[sources.erp.tables.\"erp.stock\"]\ndescription = \"Stock.\"\n{}\n",
            test_case.settings
        ),
        &crate::project::tests::helpers::no_libpq_environment,
    )
    .map_err(|error| error.to_string())?;
    let table = SourceTable {
        schema: "erp".to_owned(),
        name: "stock".to_owned(),
        columns: test_case
            .columns
            .iter()
            .map(|(name, nullable)| SourceColumn {
                name: (*name).to_owned(),
                postgres_type: "text".to_owned(),
                pg_type: PgType::Other,
                column_type: Ok(crate::column_types::models::ColumnType::Text),
                nullable: *nullable,
                source_spelling: None,
                repeat_of: None,
            })
            .collect(),
        primary_key: test_case
            .primary_key
            .iter()
            .map(|key| (*key).to_owned())
            .collect(),
        indexed_columns: Vec::new(),
        estimated_rows: -1,
        estimated_bytes: -1,
        split_pages: None,
        comment: None,
        listed_keys: Vec::new(),
        other_location: None,
    };
    let resolved = resolve_tables(&project, "erp", &[table]);
    resolved
        .specs
        .first()
        .map(|spec| spec.not_null_keys.join(", "))
        .ok_or_else(|| resolved.problems.join("; "))
}

/// Why SQLLoad must read a Parquet files table's files itself, with the case's `transform` and `parse`.
pub(crate) fn transform_reader(
    test_case: &TransformReaderTestCase,
) -> Result<Option<String>, String> {
    let mut spec = files_spec(StoreKind::Filesystem {
        root: "/data".to_owned(),
    })?;
    spec.transform = test_case.transform.map(|function| TableTransform {
        function: function.to_owned(),
        version: format!("{function}@0"),
        older: 0,
        creates_log: false,
    });
    let parse = column_parse(&serde_json::json!({ "timestamp": ["iso"] }))?;
    spec.parses
        .extend(test_case.parse.map(|column| (column.to_owned(), parse)));
    Ok(reader_offer(&spec, None, None).needs_loader)
}

/// Whether BigQuery selects a BigQuery source's table itself through the source's own connection, with the case's mask and parse, and why SQLLoad reads it otherwise.
pub(crate) fn selected_reader(
    test_case: &SelectedReaderTestCase,
) -> Result<(bool, Option<String>), String> {
    let mut spec = python_spec("{}")?;
    spec.python = None;
    spec.warehouse = crate::column_types::models::Warehouse::BigQuery;
    spec.warehouse_source = Some(crate::loader::models::WarehouseSource {
        system: crate::bigquery_source::constants::BIGQUERY_SOURCE,
        sql: None,
        route: crate::loader::models::WarehouseRoute::Query {
            same_connection: true,
        },
        session: false,
    });
    spec.masked.columns.extend(
        test_case
            .mask
            .map(|(column, method)| (column.to_owned(), method)),
    );
    let parse = column_parse(&serde_json::json!({ "timestamp": ["iso"] }))?;
    spec.parses
        .extend(test_case.parse.map(|column| (column.to_owned(), parse)));
    let offer = reader_offer(&spec, None, None);
    Ok((offer.selected_by_destination, offer.direct_blocked))
}

/// Why DuckDB can't read a Parquet files table's files in GCS itself, with the case's HMAC key and endpoint on the connection.
pub(crate) fn gcs_reader(test_case: &GcsReaderTestCase) -> Result<Option<String>, String> {
    let spec = files_spec(StoreKind::Gcs {
        bucket: "lake".to_owned(),
        service_account_key: None,
        endpoint: test_case.endpoint.map(str::to_owned),
        hmac: test_case.hmac.then(|| HmacKey {
            key_id: "GOOG1EXAMPLE".to_owned(),
            secret: Secret("hm4c".to_owned()),
        }),
    })?;
    let read = FilesRead {
        files: Vec::new(),
        encoding: FilesEncoding::default(),
        checks: TextChecks::default(),
        columns: Vec::new(),
        nanos: Vec::new(),
        batch_rows: 1000,
        warnings: Vec::new(),
        changed: Vec::new(),
        missing: Vec::new(),
    };
    Ok(reader_offer(&spec, Some(&read), None).direct_blocked)
}

/// Why BigQuery can't load a Parquet files table's files in GCS itself, writing the case's columns, with the case's endpoint on the connection.
pub(crate) fn bigquery_reader(
    test_case: &BigQueryReaderTestCase,
) -> Result<Option<String>, String> {
    let mut spec = files_spec(StoreKind::Gcs {
        bucket: "lake".to_owned(),
        service_account_key: None,
        endpoint: test_case.endpoint.map(str::to_owned),
        hmac: None,
    })?;
    spec.warehouse = crate::column_types::models::Warehouse::BigQuery;
    spec.files.as_mut().ok_or("no files source")?.table.columns = test_case
        .columns
        .iter()
        .filter(|(name, _)| !name.starts_with("_sqlload_"))
        .map(
            |(name, column_type)| crate::files_source::models::FileColumn {
                name: (*name).to_owned(),
                column_type: Ok(column_type.clone()),
                direct_refusal: None,
                snowflake_refusal: None,
                stored_read: crate::files_source::models::StoredRead::Plain,
                lists: None,
                repeat_of: None,
                local_zone: false,
                only_nulls: false,
            },
        )
        .collect();
    let read = FilesRead {
        files: Vec::new(),
        encoding: FilesEncoding::default(),
        checks: TextChecks::default(),
        columns: test_case
            .columns
            .iter()
            .map(
                |(name, column_type)| crate::schema_plan::models::DesiredColumn {
                    name: (*name).to_owned(),
                    column_type: column_type.clone(),
                    origin: crate::schema_plan::models::ColumnOrigin::Source,
                },
            )
            .collect(),
        nanos: Vec::new(),
        batch_rows: 1000,
        warnings: Vec::new(),
        changed: Vec::new(),
        missing: Vec::new(),
    };
    Ok(reader_offer(&spec, Some(&read), None).direct_blocked)
}

/// The type Snowflake's direct `COPY` takes a files table's text column as, in files of the case's format holding only NULLs in it or not.
pub(crate) fn snowflake_file_type(
    test_case: &crate::loader::tests::test_types::SnowflakeFileTypeTestCase,
) -> Result<Option<crate::column_types::models::ColumnType>, String> {
    let mut spec = files_spec(StoreKind::Filesystem {
        root: "/data".to_owned(),
    })?;
    spec.files.as_mut().ok_or("no files source")?.table.columns =
        vec![crate::files_source::models::FileColumn {
            name: "note".to_owned(),
            column_type: Ok(crate::column_types::models::ColumnType::Text),
            direct_refusal: None,
            snowflake_refusal: None,
            stored_read: crate::files_source::models::StoredRead::Plain,
            lists: None,
            repeat_of: None,
            local_zone: false,
            only_nulls: test_case.only_nulls,
        }];
    spec.files
        .as_mut()
        .ok_or("no files source")?
        .encoding
        .format = test_case.format;
    Ok(crate::adapters::snowflake::_helpers::write::copy_columns::file_type(&spec, "note"))
}

/// A Parquet files source with partition column `order_date`, whose files hold `ORDER_ID` and `ORDER_DATE`, made into its table with the case's `numbered` as the names earlier loads gave: the table's column names, and the columns its reads keep with its notes.
pub(crate) fn case_replaced_parts(
    test_case: &crate::loader::tests::test_types::CaseReplacedTestCase,
) -> Result<(Vec<String>, crate::files_source::models::CaseColumns), String> {
    let numbered: Vec<crate::load_naming::models::NumberedName> = test_case
        .numbered
        .iter()
        .map(
            |(column, source)| crate::load_naming::models::NumberedName {
                column: (*column).to_owned(),
                source: (*source).to_owned(),
                repeat: 0,
            },
        )
        .collect();
    use crate::column_types::models::ColumnType;
    use crate::files_source::models::{FileColumn, StoredRead};
    use crate::loader::_helpers::sources::files_source_parts;
    let project = crate::project::main::parse_project::parse_project(
        "[connections.files]\nkind = \"filesystem\"\nroot = \"/data\"\n[connections.wh]\nkind = \"duckdb\"\ndatabase = \":memory:\"\n[targets.dev]\nconnection = \"wh\"\nloader_schema = \"raw\"\n[sources.orders]\nkind = \"files\"\nconnection = \"files\"\npath = \"orders/\"\nformat = \"parquet\"\nwrite_strategy = \"append\"\npartition_columns = { order_date = \"date\" }\n",
        &|_| None,
    )
    .map_err(|error| error.to_string())?;
    let column = |name: &str, column_type: ColumnType| FileColumn {
        name: name.to_owned(),
        column_type: Ok(column_type),
        direct_refusal: None,
        snowflake_refusal: None,
        stored_read: StoredRead::Plain,
        lists: None,
        repeat_of: None,
        local_zone: false,
        only_nulls: false,
    };
    let table = FilesTable {
        files: Vec::new(),
        columns: vec![column("ORDER_ID", ColumnType::Int)],
        problems: Vec::new(),
        skipped: 0,
        unmatched: 0,
        dropped: Vec::new(),
        replaced: vec![FileColumn {
            column_type: test_case
                .replaced_type
                .map(|()| ColumnType::Text)
                .map_err(str::to_owned),
            ..column("ORDER_DATE", ColumnType::Text)
        }],
        objects: Vec::new(),
    };
    let location = Location {
        store: StoreKind::Filesystem {
            root: "/data".to_owned(),
        },
        prefix: "orders/".to_owned(),
    };
    let (source_table, files) = files_source_parts(
        "orders",
        &project.sources["orders"],
        (
            crate::column_types::models::Warehouse::DuckDb,
            (
                crate::load_naming::models::Naming::default(),
                crate::load_naming::models::Compat::default(),
            ),
        ),
        (location, table, &numbered),
    )
    .map_err(|error| error.to_string())?;
    Ok((
        source_table
            .columns
            .into_iter()
            .map(|column| column.name)
            .filter(|name| !name.starts_with("_sqlload_"))
            .collect(),
        crate::files_source::models::CaseColumns {
            kept: files.checks.kept,
            notes: files.notes,
        },
    ))
}

/// A Parquet files table in `drop/` of `store`, loading into DuckDB.
fn files_spec(store: StoreKind) -> Result<TableSpec, String> {
    let mut spec = python_spec("{}")?;
    spec.python = None;
    spec.files = Some(FilesSource {
        location: Location {
            store,
            prefix: "drop/".to_owned(),
        },
        table: FilesTable {
            files: Vec::new(),
            columns: Vec::new(),
            problems: Vec::new(),
            skipped: 0,
            unmatched: 0,
            dropped: Vec::new(),
            replaced: Vec::new(),
            objects: Vec::new(),
        },
        partition_types: Vec::new(),
        constants: Vec::new(),
        paths: crate::files_source::models::PathValues::default(),
        encoding: FilesEncoding::default(),
        checks: TextChecks::default(),
        notes: Vec::new(),
        unsampled: Vec::new(),
        copy_to_internal_stage: false,
        in_place_only: false,
        transform: None,
        archive: None,
    });
    Ok(spec)
}

/// How many files `older_files` counts in the case's records, for table `t` of a Python source, whose `transform` is now at `f@2`.
pub(crate) fn older_count(test_case: &OlderFilesTestCase) -> Result<usize, String> {
    use crate::run_log::models::{RunRecord, StateEvent};
    let spec = python_spec("{}")?;
    let records: Vec<RunRecord> = test_case
        .records
        .iter()
        .enumerate()
        .map(|(index, (event, note, files, version))| {
            let record = crate::run_log::main::event_record::event_record(
                &crate::loader::_helpers::run_log::record_table(&spec),
                StateEvent {
                    event: *event,
                    cursor_before: None,
                    cursor_after: None,
                    state: None,
                    note: (*note).to_owned(),
                    recorded_at: format!("2026-11-15T00:00:{index:02}.000000Z"),
                },
            );
            RunRecord {
                files: files.iter().map(|file| (*file).to_owned()).collect(),
                transform: version.map(str::to_owned),
                ..record
            }
        })
        .collect();
    Ok(crate::loader::_helpers::run_log::older_files(
        &records, &spec, "f@2",
    ))
}

/// A plan's `replace` write.
pub(crate) fn replace_mode() -> WriteMode {
    WriteMode::Replace
}

/// A merge on two columns that refuses repeated keys.
pub(crate) fn merge_failing_repeats() -> WriteMode {
    WriteMode::Merge {
        unique_key: vec!["tenant_id".to_owned(), "id".to_owned()],
        dedupe: None,
        not_null_keys: Vec::new(),
    }
}

/// A merge on one column that keeps the newest row of a key by `updated_at`.
pub(crate) fn merge_newest() -> WriteMode {
    WriteMode::Merge {
        unique_key: vec!["id".to_owned()],
        dedupe: Some(MergeDedupe {
            ordinal: "_ord".to_owned(),
            newest_by: vec!["updated_at".to_owned()],
        }),
        not_null_keys: Vec::new(),
    }
}

/// The spec of table `current` of a `snowflake` source with stage `url`, loading into DuckDB.
pub(crate) fn unload_spec(url: &str) -> Result<TableSpec, String> {
    let text = format!(
        "[connections.wh]\nkind = \"duckdb\"\ndatabase = \":memory:\"\n[targets.dev]\nconnection = \"wh\"\nloader_schema = \"RAW\"\n[connections.sf]\nkind = \"snowflake\"\naccount = \"a\"\nuser = \"u\"\nauthenticator = \"programmatic_access_token\"\ntoken = \"t\"\ndatabase = \"D\"\n[sources.marts]\nkind = \"snowflake\"\nconnection = \"sf\"\nwrite_strategy = \"replace\"\nstage = {{ url = \"{url}\", storage_integration = \"I\" }}\n[sources.marts.tables.current]\ndescription = \"d\"\nsql = \"SELECT 1 AS id\"\n"
    );
    let project = crate::project::main::parse_project::parse_project(&text, &|_| None)
        .map_err(|error| error.to_string())?;
    let table = SourceTable {
        schema: String::new(),
        name: "current".to_owned(),
        columns: vec![SourceColumn {
            name: "id".to_owned(),
            postgres_type: "NUMBER".to_owned(),
            pg_type: crate::postgres_source::models::PgType::Other,
            column_type: Ok(crate::column_types::models::ColumnType::Int),
            nullable: true,
            source_spelling: None,
            repeat_of: None,
        }],
        primary_key: Vec::new(),
        indexed_columns: Vec::new(),
        estimated_rows: -1,
        estimated_bytes: -1,
        split_pages: None,
        comment: None,
        listed_keys: Vec::new(),
        other_location: None,
    };
    let resolved = resolve_tables(&project, "marts", &[table]);
    resolved
        .specs
        .into_iter()
        .next()
        .ok_or_else(|| format!("no spec: {:?}", resolved.problems))
}

/// The store a `snowflake` source with stage `url` unloads table `current` to, as Debug prints it (the whole route when it is no unload).
pub(crate) fn unload_store(url: &str) -> Result<String, String> {
    let spec = unload_spec(url)?;
    let route = spec
        .warehouse_source
        .as_ref()
        .map(|source| format!("{:?}", source.route))
        .ok_or("no warehouse source")?;
    Ok(route
        .split(", stage: ")
        .next()
        .unwrap_or_default()
        .replace("Unload { store: ", ""))
}

/// Two listed Postgres servers that took no session: one answered but was the wrong kind when `mismatched`, and every other one timed out opening, a failure SQLLoad doesn't retry.
pub(crate) fn no_postgres_server(mismatched: bool) -> LoaderError {
    let timed_out = || crate::postgres_source::errors::PostgresError::Open {
        address: "a:5432/app".to_owned(),
        reason: "no connection within 30 s (connect_timeout)".to_owned(),
    };
    let failures: Vec<crate::postgres_source::errors::PostgresError> =
        std::iter::repeat_with(timed_out)
            .take(2 - usize::from(mismatched))
            .collect();
    LoaderError::Postgres(crate::postgres_source::errors::PostgresError::NoServer {
        address: "a:5432/app, b:5432/app".to_owned(),
        reason: "no read-write server accepted a session".to_owned(),
        failures,
        mismatched,
    })
}

/// The source's `main.orders` table: two rows.
#[cfg(feature = "duckdb")]
const SOURCE_ORDERS: &str = "CREATE TABLE orders (id BIGINT, name VARCHAR, updated_at TIMESTAMP);
INSERT INTO orders VALUES (1, 'first', '2026-01-01 00:00:00'), (2, 'second', '2026-01-02 00:00:00');";

/// The settings of a merge by `id`.
#[cfg(feature = "duckdb")]
const MERGE_BY_ID: &str = "write_strategy = \"merge\"\nunique_key = \"id\"";

/// The loaded table's columns, in order.
#[cfg(feature = "duckdb")]
const TABLE_COLUMNS: &str = "SELECT column_name FROM information_schema.columns WHERE table_schema = 'raw' AND table_name = 'shop__orders' ORDER BY ordinal_position";

/// The loaded table's rows as `id:name:note`, by id and name.
#[cfg(feature = "duckdb")]
const TABLE_ROWS: &str = "SELECT CAST(id AS VARCHAR) || ':' || CAST(name AS VARCHAR) || ':' || COALESCE(CAST(note AS VARCHAR), 'NULL') FROM raw.shop__orders ORDER BY id, CAST(name AS VARCHAR)";

/// The loaded table's rows as `id:name:updated_at` (its date, or `NULL` when it has none or the table has no such column), by id and name.
#[cfg(feature = "duckdb")]
const CURSOR_ROWS: &str = "SELECT CAST(t.id AS VARCHAR) || ':' || CAST(t.name AS VARCHAR) || ':' || COALESCE(left(CAST(t.updated_at AS VARCHAR), 10), 'NULL') FROM (SELECT NULL AS updated_at WHERE false UNION ALL BY NAME SELECT * FROM raw.shop__orders) AS t ORDER BY t.id, CAST(t.name AS VARCHAR)";

/// The loaded table's comment.
#[cfg(feature = "duckdb")]
const TABLE_COMMENT: &str =
    "SELECT comment FROM duckdb_tables() WHERE schema_name = 'raw' AND table_name = 'shop__orders'";

/// `query`'s first column, one text per row, on the DuckDB database at `path`.
#[cfg(feature = "duckdb")]
fn duckdb_texts(path: &std::path::Path, query: &str) -> Result<Vec<Option<String>>, String> {
    let connection = duckdb::Connection::open(path).map_err(|error| error.to_string())?;
    let mut statement = connection
        .prepare(query)
        .map_err(|error| format!("{query}: {error}"))?;
    let rows = statement
        .query_map([], |row| row.get::<_, Option<String>>(0))
        .map_err(|error| format!("{query}: {error}"))?;
    rows.collect::<Result<_, _>>()
        .map_err(|error| format!("{query}: {error}"))
}

/// Make the table of `test_case`, then plan, apply and load the source's `main.orders` into it, on a DuckDB target: the plan as text and JSON, the problems, and the table before and after.
#[cfg(feature = "duckdb")]
pub(crate) fn existing_table_load(
    test_case: &ExistingTableTestCase,
) -> Result<ExistingTableLoad, String> {
    let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
    let (parsed, target) = existing_table_project(
        folder.path(),
        (SOURCE_ORDERS, test_case.table),
        (test_case.target, test_case.settings),
    )?;
    let texts = |query: &str| -> Result<Vec<String>, String> {
        Ok(duckdb_texts(&target, query)?
            .into_iter()
            .map(Option::unwrap_or_default)
            .collect())
    };
    let columns_before = texts(TABLE_COLUMNS)?;
    let (plan_text, plan_json, error) = on_large_stack(|| plan_and_load(&parsed, &[]))?;
    Ok(ExistingTableLoad {
        plan_text,
        plan_json,
        error,
        columns_before,
        columns: texts(TABLE_COLUMNS)?,
        rows: texts(TABLE_ROWS)?,
        comment: duckdb_texts(&target, TABLE_COMMENT)?
            .into_iter()
            .flatten()
            .next(),
    })
}

/// The project loading a DuckDB source's `main.orders` (in `folder`), which `orders` makes, into a DuckDB table `raw.shop__orders` there that `table` makes first, under target settings `target` and table settings `settings`, and the target's file.
#[cfg(feature = "duckdb")]
fn existing_table_project(
    folder: &std::path::Path,
    (orders, table): (&str, &str),
    (target_settings, settings): (&str, &str),
) -> Result<(crate::project::models::ProjectConfig, std::path::PathBuf), String> {
    let (source, target) = (folder.join("shop.duckdb"), folder.join("warehouse.duckdb"));
    for (path, setup) in [(&source, orders), (&target, table)] {
        duckdb::Connection::open(path)
            .and_then(|connection| connection.execute_batch(setup))
            .map_err(|error| format!("{setup}: {error}"))?;
    }
    let project = format!(
        "default_target = \"dev\"\n[connections.shop_file]\nkind = \"duckdb\"\ndatabase = {:?}\n[connections.wh]\nkind = \"duckdb\"\ndatabase = {:?}\n[targets.dev]\nconnection = \"wh\"\nloader_schema = \"raw\"\n{}\n[sources.shop]\nkind = \"duckdb\"\nconnection = \"shop_file\"\ninclude = [\"main.orders\"]\n[sources.shop.tables.\"main.orders\"]\n{}\n",
        source.display().to_string(),
        target.display().to_string(),
        target_settings,
        settings
    );
    let parsed = crate::project::main::parse_project::parse_project(&project, &|_| None)
        .map_err(|error| error.to_string())?;
    Ok((parsed, target))
}

/// What `run`'s future gives, run on a runtime of its own on a thread with an 8 MiB stack, as a load's deep futures need.
#[cfg(feature = "duckdb")]
fn on_large_stack<T, F, Fut>(run: F) -> Result<T, String>
where
    T: Send,
    F: FnOnce() -> Fut + Send,
    Fut: std::future::Future<Output = Result<T, String>>,
{
    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .stack_size(8 * 1024 * 1024)
            .spawn_scoped(scope, || {
                tokio::runtime::Builder::new_multi_thread()
                    .enable_all()
                    .thread_stack_size(8 * 1024 * 1024)
                    .build()
                    .map_err(|error| error.to_string())?
                    .block_on(run())
            })
            .map_err(|error| error.to_string())?
            .join()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
    })
}

/// Make `test_case`'s source and table, then plan, apply and load the source into the table `test_case.runs` times under its settings, running `test_case.between` on the table's database in the first load, between its plan and its rows: each load's problems (empty when it loaded) and the table's rows after it, as `id:name:updated_at`, by id.
#[cfg(feature = "duckdb")]
pub(crate) fn null_cursor_loads(
    test_case: &NullCursorTestCase,
) -> Result<Vec<(String, Vec<String>)>, String> {
    let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
    let (parsed, target) = existing_table_project(
        folder.path(),
        (test_case.source, test_case.table),
        (test_case.target, test_case.settings),
    )?;
    let later: &[&str] = &[];
    std::iter::once(test_case.between)
        .chain(std::iter::repeat_n(later, test_case.runs - 1))
        .map(|between| {
            let (_, _, error) = on_large_stack(|| plan_and_load(&parsed, between))?;
            let rows = duckdb_texts(&target, CURSOR_ROWS)?;
            Ok((
                error,
                rows.into_iter().map(Option::unwrap_or_default).collect(),
            ))
        })
        .collect()
}

/// The fix the stop of an `append` on cursor `updated_at` names for `test_case`'s table.
pub(crate) fn cursorless_fix_for(test_case: &CursorlessFixTestCase) -> Result<String, String> {
    let spec = TableSpec {
        warehouse: test_case.warehouse,
        keep_existing_tables: test_case.keep_existing_tables,
        ..python_spec(r#"{"write_strategy": "append", "cursor_column": "updated_at"}"#)?
    };
    let live: Vec<LiveColumn> = (test_case.live.iter())
        .map(|name| LiveColumn {
            name: (*name).to_owned(),
            column_type: crate::column_types::models::ColumnType::Text,
            fraction_digits: None,
            held_by: None,
        })
        .collect();
    Ok(crate::loader::_helpers::sources::cursorless_fix(
        &spec,
        Some(live.as_slice()),
    ))
}

/// Whether a merge of `test_case`'s table, planned and opened for its first batch, may rebuild the table beside itself (as DuckDB does when it can't update the rows in place within its memory share), its staged rows carrying every column.
#[cfg(feature = "duckdb")]
pub(crate) fn merge_rebuilds(test_case: &MergeRebuildTestCase) -> Result<bool, String> {
    use crate::loader::main::connect_targets::connect_targets;
    use crate::loader::main::plan_project::plan_project;
    use crate::loader::models::{PlanOptions, Publisher};
    let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
    let (parsed, _) = existing_table_project(
        folder.path(),
        (SOURCE_ORDERS, test_case.table),
        (test_case.target, MERGE_BY_ID),
    )?;
    on_large_stack(|| async {
        let destinations = connect_targets(&parsed)
            .await
            .map_err(|error| error.to_string())?;
        let options = PlanOptions::default();
        let plan = plan_project(&parsed, &destinations, &options)
            .await
            .map_err(|error| error.to_string())?;
        let table = plan.tables.into_iter().next().ok_or("no table planned")?;
        let publisher = Publisher::open(table, (&destinations["dev"], &options), None)
            .await
            .map_err(|error| error.to_string())?;
        Ok(publisher.rebuilds(true))
    })
}

/// Plan, apply and load `parsed` (a blocked table neither applies nor loads), running the `between` statements on the target after the plan is applied, before the load: the plan as text and as JSON, and the plan's and the load's problems, joined.
#[cfg(feature = "duckdb")]
async fn plan_and_load(
    parsed: &crate::project::models::ProjectConfig,
    between: &[&str],
) -> Result<(String, String, String), String> {
    use crate::loader::main::apply_project::apply_project;
    use crate::loader::main::connect_targets::connect_targets;
    use crate::loader::main::json_report::json_report;
    use crate::loader::main::load_tables::load_tables;
    use crate::loader::main::plan_project::plan_project;
    use crate::loader::main::render_plan::render_plan;
    use crate::loader::models::{LoadRun, PlanOptions};
    let destinations = connect_targets(parsed)
        .await
        .map_err(|error| error.to_string())?;
    let options = PlanOptions::default();
    let plan = plan_project(parsed, &destinations, &options)
        .await
        .map_err(|error| error.to_string())?;
    let plan_text = render_plan(&plan, true).0.join("\n");
    let plan_json = json_report(&plan, None).0;
    let mut problems: Vec<String> = plan.problems.clone();
    problems.extend(
        plan.tables
            .iter()
            .filter_map(|table| table.schema.blocked.as_ref())
            .flat_map(|blocked| blocked.reasons.iter().cloned()),
    );
    apply_project(&plan, &destinations)
        .await
        .map_err(|error| error.to_string())?;
    let between: Vec<String> = between
        .iter()
        .map(|statement| (*statement).to_owned())
        .collect();
    // One run of every statement in `between`, or none when it is empty, as a files target runs no SQL.
    for statements in between.chunks(between.len().max(1)) {
        crate::adapters::dispatch::main::session::execute::execute(
            &destinations["dev"],
            statements.to_vec(),
        )
        .await
        .map_err(|error| error.to_string())?;
    }
    let run = LoadRun {
        project: parsed,
        destinations: &destinations,
        host: None,
        options: &options,
    };
    let outcomes = load_tables(&run, &plan, None, (None, None)).await;
    problems.extend(
        outcomes
            .into_iter()
            .filter_map(|outcome| outcome.loaded.err().map(|error| error.to_string())),
    );
    Ok((plan_text, plan_json, problems.join("; ")))
}

/// The refusal of `test_case`'s write before its table is read, or an empty text.
pub(crate) fn write_refusal_for(test_case: &WriteRefusalTestCase) -> Result<String, String> {
    let spec = TableSpec {
        warehouse: test_case.warehouse,
        keep_existing_tables: test_case.keep_existing_tables,
        strategy: test_case.strategy,
        replace_key: test_case
            .replace_key
            .iter()
            .map(|key| (*key).to_owned())
            .collect(),
        deletes: test_case
            .deletes
            .map(|(apply, scan, from)| crate::loader::models::DeletesSpec {
                apply,
                max_drop: 5,
                scan,
                from: from.map(|source_table| crate::loader::models::TombstoneSpec {
                    source_table: source_table.to_owned(),
                    loaded: Some((
                        crate::adapters::contract::models::TableName {
                            database: None,
                            schema: "raw".to_owned(),
                            table: "shop__deleted_orders".to_owned(),
                        },
                        "deleted_at".to_owned(),
                    )),
                }),
            }),
        compat: test_case.compat,
        unnest: test_case.unnest.clone(),
        cdc: test_case.cdc.map(|apply| crate::loader::models::CdcSpec {
            apply,
            slot: "sqlload_shop".to_owned(),
            publication: "sqlload_shop".to_owned(),
            batch_interval: std::time::Duration::from_secs(1),
        }),
        ..python_spec("{}")?
    };
    let live: Vec<LiveColumn> = test_case
        .live
        .iter()
        .map(|name| LiveColumn {
            name: (*name).to_owned(),
            column_type: crate::column_types::models::ColumnType::Text,
            fraction_digits: None,
            held_by: None,
        })
        .collect();
    let options = crate::loader::models::PlanOptions {
        reload: test_case.reload,
        ..crate::loader::models::PlanOptions::default()
    };
    Ok(crate::kept_tables::main::write_refusal::write_refusal(
        &spec,
        Some(live.as_slice()),
        &options,
    )
    .unwrap_or_default())
}

/// The place `resolved_destinations` gives the query table of `test_case`'s project, the place a real plan and load of it into a DuckDB file or a folder writes, each as [`ResolvedDestinationTestCase::expected_place`] has it, and the load's problems.
#[cfg(feature = "duckdb")]
pub(crate) fn resolved_and_loaded(
    test_case: &ResolvedDestinationTestCase,
) -> Result<(String, String, String), String> {
    use crate::loader::main::resolved_destinations::resolved_destinations;
    let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
    let (parsed, warehouse, out) = query_project(
        folder.path(),
        (test_case.target, test_case.source, test_case.table),
    )?;
    let root = format!("{}/", out.display());
    let resolved: Vec<String> = resolved_destinations(&parsed)?
        .into_iter()
        .map(|found| {
            let place = found.place.to_string();
            place
                .trim_start_matches(&root)
                .trim_end_matches('/')
                .to_owned()
        })
        .collect();
    let (_, _, problems) = on_large_stack(|| plan_and_load(&parsed, &[]))?;
    let written: Vec<String> = duckdb_texts(&warehouse, LOADED_TABLES)?
        .into_iter()
        .flatten()
        .chain(parquet_folders(&out, &out)?)
        .collect();
    Ok((resolved.join(", "), written.join(", "), problems))
}

/// The places `resolved_destinations` and `connected_destinations` give the query table of `test_case`'s project once its DuckDB warehouse ran `test_case.existing`, the tables a real plan and load of it leave there, and the load's problems.
#[cfg(feature = "duckdb")]
pub(crate) fn connected_and_loaded(
    test_case: &ConnectedDestinationTestCase,
) -> Result<(String, String, String, String), String> {
    use crate::loader::main::connect_targets::connect_targets;
    use crate::loader::main::connected_destinations::connected_destinations;
    use crate::loader::main::resolved_destinations::resolved_destinations;
    let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
    let (parsed, warehouse, _) = query_project(
        folder.path(),
        (
            "connection = \"wh\"\nloader_schema = \"raw\"",
            "",
            test_case.table,
        ),
    )?;
    duckdb::Connection::open(&warehouse)
        .and_then(|connection| connection.execute_batch(test_case.existing))
        .map_err(|error| error.to_string())?;
    let shown = |found: Vec<crate::loader::models::ResolvedDestination>| -> String {
        let places: Vec<String> = found.iter().map(|found| found.place.to_string()).collect();
        places.join(", ")
    };
    let resolved = shown(resolved_destinations(&parsed)?);
    let connected = on_large_stack(|| async {
        let destinations = connect_targets(&parsed)
            .await
            .map_err(|error| error.to_string())?;
        connected_destinations(&parsed, &destinations).await
    })?;
    let (_, _, problems) = on_large_stack(|| plan_and_load(&parsed, &[]))?;
    let written: Vec<String> = duckdb_texts(&warehouse, LOADED_TABLES)?
        .into_iter()
        .flatten()
        .collect();
    Ok((resolved, shown(connected), written.join(", "), problems))
}

/// A project in `folder` whose source `shop` (a DuckDB file) has one query table, `Daily Orders`, loading through target `dev` into a DuckDB file or a folder, with `(target, source, table)`'s keys after each one's connection, kind or `sql`; the project, the DuckDB file, and the folder.
#[cfg(feature = "duckdb")]
fn query_project(
    folder: &std::path::Path,
    (target, source, table): (&str, &str, &str),
) -> Result<
    (
        crate::project::models::ProjectConfig,
        std::path::PathBuf,
        std::path::PathBuf,
    ),
    String,
> {
    let (warehouse, out) = (folder.join("wh.duckdb"), folder.join("out"));
    std::fs::create_dir_all(&out).map_err(|error| error.to_string())?;
    duckdb::Connection::open(folder.join("src.duckdb")).map_err(|error| error.to_string())?;
    let project = format!(
        "default_target = \"dev\"\n[connections.src]\nkind = \"duckdb\"\ndatabase = {:?}\n[connections.wh]\nkind = \"duckdb\"\ndatabase = {:?}\n[connections.out]\nkind = \"filesystem\"\nroot = {:?}\n[targets.dev]\n{target}\n[sources.shop]\nkind = \"duckdb\"\nconnection = \"src\"\n{source}\n[sources.shop.tables.\"Daily Orders\"]\nsql = \"SELECT 1 AS id\"\nwrite_strategy = \"replace\"\n{table}\n",
        folder.join("src.duckdb").display().to_string(),
        warehouse.display().to_string(),
        out.display().to_string(),
    );
    let parsed = crate::project::main::parse_project::parse_project(&project, &|_| None)
        .map_err(|error| error.to_string())?;
    Ok((parsed, warehouse, out))
}

/// A cancelled load's table outcomes, the totals it heard, and its destination tables' rows (see [`cancelled_load`]).
#[cfg(feature = "duckdb")]
pub(crate) type CancelledLoad = (Vec<String>, Vec<u64>, Vec<String>);

/// The project of two sources loading into the DuckDB file `wh.duckdb` in `folder`: `a` (`sales.events`, a day at a time, each day's rows replacing its own) and `b` (`sales.bulk`, replaced), loaded uncancelled with event 0 (on 31 December) and bulk rows 1 to 3; then event 6 joins event 0, events 1 to 5 arrive on later days, and `sales.bulk` holds `bulk_rows` rows. The project and the DuckDB file.
#[cfg(feature = "duckdb")]
fn cancel_project(
    folder: &std::path::Path,
    bulk_rows: u64,
) -> Result<(crate::project::models::ProjectConfig, std::path::PathBuf), String> {
    use crate::loader::models::PlanOptions;
    let (events, bulk, warehouse) = (
        folder.join("a.duckdb"),
        folder.join("b.duckdb"),
        folder.join("wh.duckdb"),
    );
    let run_sql = |path: &std::path::Path, sql: &str| {
        duckdb::Connection::open(path)
            .and_then(|connection| connection.execute_batch(sql))
            .map_err(|error| error.to_string())
    };
    run_sql(
        &events,
        "CREATE SCHEMA sales; CREATE TABLE sales.events (id BIGINT NOT NULL, happened_on DATE NOT NULL); INSERT INTO sales.events VALUES (0, '2025-12-31');",
    )?;
    run_sql(
        &bulk,
        "CREATE SCHEMA sales; CREATE TABLE sales.bulk AS SELECT range + 1 AS id FROM range(3);",
    )?;
    let project = format!(
        "default_target = \"dev\"\n[connections.a]\nkind = \"duckdb\"\ndatabase = {:?}\n[connections.b]\nkind = \"duckdb\"\ndatabase = {:?}\n[connections.wh]\nkind = \"duckdb\"\ndatabase = {:?}\n[targets.dev]\nconnection = \"wh\"\nloader_schema = \"raw\"\n[sources.a]\nkind = \"duckdb\"\nconnection = \"a\"\ndescription = \"Events.\"\ninclude = [\"sales.events\"]\n[sources.a.tables.\"sales.events\"]\ndescription = \"Events.\"\nwrite_strategy = \"delete_insert\"\ncursor_column = \"happened_on\"\ncursor_start = \"2025-12-31\"\nbatch_size = \"1d\"\n[sources.b]\nkind = \"duckdb\"\nconnection = \"b\"\ndescription = \"Bulk.\"\ninclude = [\"sales.bulk\"]\n[sources.b.tables.\"sales.bulk\"]\ndescription = \"Bulk.\"\nwrite_strategy = \"replace\"\n",
        events.display().to_string(),
        bulk.display().to_string(),
        warehouse.display().to_string(),
    );
    let parsed = crate::project::main::parse_project::parse_project(&project, &|_| None)
        .map_err(|error| error.to_string())?;
    let first = PlanOptions::default();
    let loaded = on_large_stack(|| load_cancellable(&parsed, &first, None))?;
    (loaded.iter())
        .all(|outcome| !outcome.contains(": failed: "))
        .then_some(())
        .ok_or_else(|| loaded.join("\n"))?;
    run_sql(
        &events,
        "INSERT INTO sales.events VALUES (6, '2025-12-31'), (1, '2026-01-01'), (2, '2026-01-01'), (3, '2026-01-02'), (4, '2026-01-03'), (5, '2026-01-03');",
    )?;
    run_sql(
        &bulk,
        &format!(
            "CREATE OR REPLACE TABLE sales.bulk AS SELECT range + 1 AS id FROM range({bulk_rows});"
        ),
    )?;
    Ok((parsed, warehouse))
}

/// Each destination table's rows in the DuckDB file `warehouse` as `count:min:max`: `raw.a__events`, then `raw.b__bulk`.
#[cfg(feature = "duckdb")]
fn cancel_rows(warehouse: &std::path::Path) -> Result<Vec<String>, String> {
    ["raw.a__events", "raw.b__bulk"]
        .iter()
        .map(|table| {
            duckdb_texts(
                warehouse,
                &format!("SELECT count(*) || ':' || coalesce(min(id), 0) || ':' || coalesce(max(id), 0) FROM {table}"),
            )
            .map(|texts| texts.into_iter().flatten().collect::<String>())
        })
        .collect()
}

/// Load [`cancel_project`]'s changed sources one table at a time, cancelling the load at its first commit: each table's outcome as `table: rows N` or `table: failed: why`, the totals the load heard, and each destination table's rows after it (see [`cancel_rows`]).
#[cfg(feature = "duckdb")]
pub(crate) fn cancelled_load(test_case: &CancelledLoadTestCase) -> Result<CancelledLoad, String> {
    use crate::committed_rows::types::CommittedRows;
    use crate::load_cancel::models::LoadCancel;
    use crate::loader::models::PlanOptions;
    let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
    let (parsed, warehouse) = cancel_project(folder.path(), test_case.bulk_rows)?;
    let cancel = LoadCancel::default();
    let options = PlanOptions {
        concurrency: Some(1),
        cancel: Some(cancel.clone()),
        ..PlanOptions::default()
    };
    let heard: std::sync::Arc<std::sync::Mutex<Vec<u64>>> = std::sync::Arc::default();
    let hearing = heard.clone();
    let committed: CommittedRows = std::sync::Arc::new(move |total| {
        hearing
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(total);
        cancel.cancel();
    });
    let outcomes = on_large_stack(|| load_cancellable(&parsed, &options, Some(committed)))?;
    let heard = heard
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    Ok((outcomes, heard, cancel_rows(&warehouse)?))
}

/// Start loading [`cancel_project`]'s `sales.bulk`, its `replace` reading `test_case.bulk_rows` rows, in a load already cancelled, past the queue that would keep it from starting: its outcome as `table: failed: why` (or `table: rows N`), and each destination table's rows after it (see [`cancel_rows`]).
#[cfg(feature = "duckdb")]
pub(crate) fn cancelled_replace(
    test_case: &CancelledReplaceTestCase,
) -> Result<(String, Vec<String>), String> {
    use crate::load_cancel::models::LoadCancel;
    use crate::loader::_helpers::table_queue::{load_task, shared_run};
    use crate::loader::main::apply_project::apply_project;
    use crate::loader::main::connect_targets::connect_targets;
    use crate::loader::main::plan_project::plan_project;
    use crate::loader::models::{LoadRun, PlanOptions};
    let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
    let (parsed, warehouse) = cancel_project(folder.path(), test_case.bulk_rows)?;
    let cancel = LoadCancel::default();
    cancel.cancel();
    let options = PlanOptions {
        cancel: Some(cancel),
        ..PlanOptions::default()
    };
    let outcome = on_large_stack(|| async {
        let destinations = connect_targets(&parsed)
            .await
            .map_err(|error| error.to_string())?;
        let plan = plan_project(&parsed, &destinations, &options)
            .await
            .map_err(|error| error.to_string())?;
        apply_project(&plan, &destinations)
            .await
            .map_err(|error| error.to_string())?;
        let table = (plan.tables.iter())
            .find(|table| table.spec.source_name == "b")
            .ok_or("no plan for sales.bulk")?
            .clone();
        let run = LoadRun {
            project: &parsed,
            destinations: &destinations,
            host: None,
            options: &options,
        };
        Ok(said(&load_task(shared_run(&run, None), table, None).await))
    })?;
    Ok((outcome, cancel_rows(&warehouse)?))
}

/// `outcome` as `table: rows N`, or `table: failed: why`.
#[cfg(feature = "duckdb")]
fn said(outcome: &crate::loader::models::TableOutcome) -> String {
    outcome.loaded.as_ref().map_or_else(
        |why| format!("{}: failed: {why}", outcome.table),
        |loaded| format!("{}: rows {}", outcome.table, loaded.rows),
    )
}

/// Plan, apply and load `parsed` with `options` and `committed`: each table's outcome (see [`said`]), or the plan's problems, a blocked table's among them.
#[cfg(feature = "duckdb")]
async fn load_cancellable(
    parsed: &crate::project::models::ProjectConfig,
    options: &crate::loader::models::PlanOptions,
    committed: Option<crate::committed_rows::types::CommittedRows>,
) -> Result<Vec<String>, String> {
    use crate::loader::main::apply_project::apply_project;
    use crate::loader::main::connect_targets::connect_targets;
    use crate::loader::main::load_tables::load_tables;
    use crate::loader::main::plan_project::plan_project;
    use crate::loader::models::LoadRun;
    let destinations = connect_targets(parsed)
        .await
        .map_err(|error| error.to_string())?;
    let plan = plan_project(parsed, &destinations, options)
        .await
        .map_err(|error| error.to_string())?;
    let problems: Vec<String> = (plan.problems.iter().cloned())
        .chain(
            (plan.tables.iter())
                .filter_map(|table| table.schema.blocked.as_ref())
                .flat_map(|blocked| blocked.reasons.iter().cloned()),
        )
        .collect();
    (problems.is_empty())
        .then_some(())
        .ok_or_else(|| problems.join("\n"))?;
    apply_project(&plan, &destinations)
        .await
        .map_err(|error| error.to_string())?;
    let run = LoadRun {
        project: parsed,
        destinations: &destinations,
        host: None,
        options,
    };
    Ok(load_tables(&run, &plan, None, (committed, None))
        .await
        .iter()
        .map(said)
        .collect())
}

/// The user tables a load made in a DuckDB file, as `schema.table`, leaving out SQLLoad's own.
#[cfg(feature = "duckdb")]
const LOADED_TABLES: &str = "SELECT table_schema || '.' || table_name FROM information_schema.tables WHERE table_name NOT LIKE '\\_sqlload%' ESCAPE '\\' ORDER BY 1";

/// Each folder at or below `folder` holding Parquet files, relative to `root` with `/` between its parts on every platform, leaving out hidden ones.
#[cfg(feature = "duckdb")]
fn parquet_folders(
    root: &std::path::Path,
    folder: &std::path::Path,
) -> Result<Vec<String>, String> {
    let mut entries: Vec<std::path::PathBuf> = std::fs::read_dir(folder)
        .map_err(|error| error.to_string())?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<Result<_, _>>()
        .map_err(|error| error.to_string())?;
    entries.sort();
    let here: Option<String> = (entries.iter())
        .any(|path| path.extension().is_some_and(|suffix| suffix == "parquet"))
        .then(|| {
            folder.strip_prefix(root).map(|path| {
                (path.components())
                    .map(|part| part.as_os_str().to_string_lossy())
                    .collect::<Vec<_>>()
                    .join("/")
            })
        })
        .transpose()
        .map_err(|error| error.to_string())?;
    let below: Vec<Vec<String>> = (entries.iter())
        .filter(|path| path.is_dir())
        .filter(|path| {
            !path
                .file_name()
                .is_some_and(|name| name.to_string_lossy().starts_with('.'))
        })
        .map(|path| parquet_folders(root, path))
        .collect::<Result<_, _>>()?;
    Ok(here
        .into_iter()
        .chain(below.into_iter().flatten())
        .collect())
}

/// Each query table's place `resolved_destinations` gives in `test_case`'s project, or why it gives none.
pub(crate) fn resolved_places(
    test_case: &ResolvedNameTestCase,
) -> Result<Vec<DestinationPlace>, String> {
    use crate::loader::main::resolved_destinations::resolved_destinations;
    let parsed = crate::project::main::parse_project::parse_project(test_case.project, &|_| None)
        .map_err(|error| error.to_string())?;
    Ok(resolved_destinations(&parsed)?
        .into_iter()
        .map(|found| found.place)
        .collect())
}

/// `places`, each `(database, schema, table)` on connection `pg`, as Postgres places.
pub(crate) fn postgres_places(places: &[(&str, &str, &str)]) -> Vec<DestinationPlace> {
    (places.iter())
        .map(|(database, schema, table)| DestinationPlace::Warehouse {
            connection: "pg".to_owned(),
            warehouse: crate::column_types::models::Warehouse::Postgres,
            table: crate::adapters::contract::models::TableName {
                database: Some((*database).to_owned()),
                schema: (*schema).to_owned(),
                table: (*table).to_owned(),
            },
        })
        .collect()
}

/// `column` widened in place from `from` to `to`, as `sql_type`.
pub(crate) fn widen(
    column: String,
    (from, to): (
        crate::column_types::models::ColumnType,
        crate::column_types::models::ColumnType,
    ),
    sql_type: String,
) -> crate::schema_plan::models::ColumnChange {
    crate::schema_plan::models::ColumnChange::Widen {
        column,
        from,
        to,
        sql_type,
    }
}

/// `column` changed from `from` to `to`, as `sql_type`, by rewriting its table.
pub(crate) fn rebuild(
    column: String,
    (from, to): (
        crate::column_types::models::ColumnType,
        crate::column_types::models::ColumnType,
    ),
    sql_type: String,
) -> crate::schema_plan::models::ColumnChange {
    crate::schema_plan::models::ColumnChange::Rebuild {
        column,
        from,
        to,
        sql_type,
    }
}

/// `column`, inferred as `column_type`, added as `sql_type`.
pub(crate) fn added(
    column: &str,
    column_type: crate::column_types::models::ColumnType,
    sql_type: &str,
) -> crate::schema_plan::models::ColumnChange {
    crate::schema_plan::models::ColumnChange::Add {
        column: crate::schema_plan::models::DesiredColumn {
            name: column.to_owned(),
            column_type,
            origin: crate::schema_plan::models::ColumnOrigin::Inferred,
        },
        sql_type: sql_type.to_owned(),
    }
}
