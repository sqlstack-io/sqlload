use crate::adapters::contract::models::TableName;
use crate::adapters::dispatch::main::route::unload_blocked::unload_blocked;
use crate::adapters::snowflake::_helpers::stage::create_stage::create_stage;
use crate::adapters::snowflake::_helpers::stage::probes::planned_stage;
use crate::adapters::snowflake::_helpers::stage::stale_folders::stale_folders;
use crate::adapters::snowflake::main::copy::_copy_staged::copy_staged;
use crate::adapters::snowflake::main::stage::_stage_lookup::stage_lookup;
use crate::adapters::snowflake::main::stage::_stage_reference::stage_reference;
use crate::adapters::snowflake::models::CopyStaged;
use crate::adapters::snowflake::models::StageRoute;
use crate::adapters::snowflake::models::{CopyColumn, CopyValue};
use crate::adapters::snowflake::models::{ExternalStage, StageObject};
use crate::adapters::snowflake::tests::test_types::{
    CopyFrom, UnloadBlockedTestCase, UnloadedRequestsTestCase,
};
use crate::column_types::models::ColumnType;
use crate::column_types::models::Warehouse;
use crate::file_store::models::StoredFile;
use crate::files_source::models::DataFile;
use crate::files_source::models::StoredRead;
use crate::loader::models::TableLayout;
use crate::loader::models::WarehouseRoute;
use crate::routing::models::Store;
use crate::schema_plan::models::{ColumnOrigin, DesiredColumn};
use crate::store_paths::models::{Location, StoreKind};
use chrono::{DateTime, Utc};
use sqlload_auth::http::errors::ApiError;

/// Files under the managed stage on `s3://lake/raw/`, read where they are.
pub(crate) const EXTERNAL: CopyFrom = CopyFrom {
    source: "raw/shop/orders/",
    stage: "@\"ANALYTICS\".\"RAW\".\"_SQLLOAD_STAGE\"",
    folder: "shop/orders/",
    filename_prefix: "raw/shop/orders/",
};

/// Files of `s3://lake/other/` no stage covers, copied unchanged to `@~` for batch 1 of load `L`.
pub(crate) const INTERNAL: CopyFrom = CopyFrom {
    source: "other/",
    stage: "@~",
    folder: "sqlload/L/00001/",
    filename_prefix: "@~/sqlload/L/00001/",
};

/// The `COPY` statements for `files` staged parts of batch 1 of load `load-1`: how many, and the first.
pub(crate) fn copies(files: usize) -> (usize, String) {
    let table = TableName {
        database: Some("analytics".to_owned()),
        schema: "raw".to_owned(),
        table: "shop__orders".to_owned(),
    };
    let names: Vec<String> = (1..=files)
        .map(|part| format!("part-{part:05}.parquet"))
        .collect();
    let statements = copy_staged(&CopyStaged {
        table: &table,
        stage: "@~",
        folder: "sqlload/load-1/00001/",
        names: &names,
        selected: None,
    });
    (
        statements.len(),
        statements.first().cloned().unwrap_or_default(),
    )
}

/// The load folders older than a day before 2026-11-05 10:00 UTC.
pub(crate) fn stale(listed: &[(&str, &str)]) -> Vec<String> {
    let listed: Vec<(String, String)> = listed
        .iter()
        .map(|(name, modified)| ((*name).to_owned(), (*modified).to_owned()))
        .collect();
    let before = DateTime::parse_from_rfc3339("2026-11-04T10:00:00Z")
        .map(|time| time.with_timezone(&Utc))
        .unwrap_or_default();
    stale_folders(&listed, before)
}

/// The `COPY` of one staged file into a table holding JSON, naming the table's columns.
pub(crate) fn selecting_copy(columns: &[(&str, ColumnType)]) -> String {
    let table = TableName {
        database: None,
        schema: "raw".to_owned(),
        table: "orders".to_owned(),
    };
    let selected: Vec<DesiredColumn> = columns
        .iter()
        .map(|(name, column_type)| DesiredColumn {
            name: (*name).to_owned(),
            column_type: column_type.clone(),
            origin: ColumnOrigin::Source,
        })
        .collect();
    copy_staged(&CopyStaged {
        table: &table,
        stage: "@\"RAW\".%\"ORDERS\"",
        folder: "sqlload/l/00001/",
        names: &["part-00001.parquet".to_owned()],
        selected: Some(&selected),
    })
    .concat()
}

/// `s3://lake/<prefix>`.
pub(crate) fn lake(prefix: &str) -> Location {
    Location {
        store: StoreKind::S3 {
            bucket: "lake".to_owned(),
            region: None,
            endpoint: None,
            profile: None,
            keys: None,
        },
        prefix: prefix.to_owned(),
    }
}

/// The stage on `s3://lake/raw/` SQLLoad creates with integration `lake_int`.
pub(crate) fn stage() -> ExternalStage {
    ExternalStage {
        location: lake("raw/"),
        object: StageObject::Managed {
            integration: "lake_int".to_owned(),
        },
        home: TableName {
            table: String::new(),
            ..orders()
        },
        keep_staged_files: false,
        connection_named: false,
        files_only: false,
    }
}

/// An existing stage on `s3://lake/raw/`.
pub(crate) fn existing_stage() -> ExternalStage {
    ExternalStage {
        location: lake("raw/"),
        object: StageObject::Existing {
            name: "ops.loading.lake_stage".to_owned(),
        },
        home: TableName {
            table: String::new(),
            ..orders()
        },
        keep_staged_files: false,
        connection_named: false,
        files_only: false,
    }
}

pub(crate) fn orders() -> TableName {
    TableName {
        database: Some("analytics".to_owned()),
        schema: "raw".to_owned(),
        table: "shop__orders".to_owned(),
    }
}

/// A listed file with an ETag.
pub(crate) fn data_file(key: &str, day: &str) -> DataFile {
    DataFile {
        file: StoredFile {
            path: object_store::path::Path::from(format!("raw/shop/orders/{key}")),
            relative_key: key.to_owned(),
            size: 10,
            etag: Some(format!("\"etag-{day}\"")),
            modified_ms: 0,
            member: None,
        },
        nulls: Vec::new(),
        partitions: vec![("day".to_owned(), day.to_owned())],
    }
}

pub(crate) fn column(name: &str, column_type: ColumnType, value: CopyValue) -> CopyColumn {
    CopyColumn {
        name: name.to_owned(),
        source: name.to_owned(),
        column_type,
        value,
    }
}

/// `id` (int) and `name` (text) from the files, `day` from the path, and the source file and version.
pub(crate) fn order_columns() -> Vec<CopyColumn> {
    vec![
        column(
            "id",
            ColumnType::Int,
            CopyValue::File {
                file_type: Some(ColumnType::Int),
                stored: StoredRead::Plain,
                short: false,
            },
        ),
        column(
            "name",
            ColumnType::Text,
            CopyValue::File {
                file_type: Some(ColumnType::Text),
                stored: StoredRead::Plain,
                short: false,
            },
        ),
        column("day", ColumnType::Date, CopyValue::Partition),
        column(
            "_sqlload_source_file",
            ColumnType::Text,
            CopyValue::SourceFile,
        ),
        column(
            "_sqlload_source_version",
            ColumnType::Text,
            CopyValue::SourceVersion,
        ),
    ]
}

pub(crate) fn managed_create() -> String {
    create_stage(&stage()).unwrap_or_default()
}

pub(crate) fn managed_apply() -> String {
    planned_stage(&stage())
        .map(|planned| planned.statements.join(";\n"))
        .unwrap_or_default()
}

pub(crate) fn existing_create() -> String {
    create_stage(&existing_stage()).unwrap_or_default()
}

pub(crate) fn managed_lookup() -> String {
    let lookup = stage_lookup(&stage());
    format!("{};\n{}", lookup.query, lookup.name)
}

pub(crate) fn existing_lookup() -> String {
    let lookup = stage_lookup(&existing_stage());
    format!("{};\n{}", lookup.query, lookup.name)
}

pub(crate) fn managed_reference() -> String {
    stage_reference(&stage())
}

/// The direct copies of the case's files from `from` into `shop__orders`: how many statements, and the first.
pub(crate) fn direct_sql(
    files: &[(String, &str)],
    columns: &[crate::adapters::snowflake::models::CopyColumn],
    from: &CopyFrom,
    (encoding, header): (&crate::files_source::models::FilesEncoding, &[&str]),
) -> Result<(usize, String), String> {
    let files: Vec<DataFile> = files.iter().map(|(key, day)| data_file(key, day)).collect();
    let headers: std::collections::BTreeMap<String, Vec<String>> = files
        .iter()
        .map(|data| {
            (
                data.file.store_key(),
                header.iter().map(|name| (*name).to_owned()).collect(),
            )
        })
        .collect();
    let source = lake(from.source);
    let batches = crate::adapters::snowflake::main::copy::_direct_copies::direct_copies(
        &crate::adapters::snowflake::models::DirectCopy {
            target: &orders(),
            stage: from.stage,
            folder: from.folder,
            filename_prefix: from.filename_prefix,
            source: &source,
            files: &files,
            columns,
            encoding,
            inferred: &[],
            headers: &headers,
        },
    )?;
    Ok((
        batches.len(),
        batches
            .first()
            .map(|batch| batch.sql.clone())
            .unwrap_or_default(),
    ))
}

/// `count` files named `day=2026-11-04/part-<n>.parquet`, with `padding` extra characters in each name.
pub(crate) fn many_files(count: usize, padding: usize) -> Vec<(String, &'static str)> {
    (0..count)
        .map(|index| {
            (
                format!(
                    "day=2026-11-04/part-{index:05}{}.parquet",
                    "x".repeat(padding)
                ),
                "2026-11-04",
            )
        })
        .collect()
}

/// `value` masked with `hash` by SQLLoad's own reader, the route the direct COPY must match.
pub(crate) fn rust_hash(value: &str) -> Result<String, String> {
    use arrow_array::cast::AsArray;
    let batch = arrow_array::RecordBatch::try_from_iter([(
        "name",
        std::sync::Arc::new(arrow_array::StringArray::from(vec![value])) as arrow_array::ArrayRef,
    )])
    .map_err(|error| error.to_string())?;
    let rules = crate::masking::models::MaskRules {
        columns: [("name".to_owned(), crate::project::models::MaskMethod::Hash)].into(),
        key: None,
    };
    let masked = crate::masking::main::mask_batch::mask_batch(batch, &rules)?;
    Ok(masked.column(0).as_string::<i32>().value(0).to_owned())
}

/// The expression the write applies to a hashed staging column on Snowflake.
pub(crate) fn snowflake_hash_sql() -> String {
    use crate::adapters::contract::models::{WriteMode, WriteStatementsRequest};
    use crate::adapters::contract::types::SqlAdapter;
    use crate::adapters::snowflake::models::SnowflakeSql;
    use crate::schema_plan::models::{ColumnOrigin, DesiredColumn};
    let columns = vec![DesiredColumn {
        name: "name".to_owned(),
        column_type: ColumnType::Text,
        origin: ColumnOrigin::Source,
    }];
    let staging = TableName {
        table: "staging".to_owned(),
        ..orders()
    };
    let statements = SnowflakeSql.render_commit(
        &WriteStatementsRequest {
            table: &orders(),
            columns: &columns,
            mode: &WriteMode::Append,
            hashed: &["name".to_owned()],
            carried: None,
            replaces: None,
            layout: &TableLayout::default(),
            built: None,
            spared_load: None,
        },
        &staging,
        (None, true),
    );
    statements.join(";")
}

/// A status error with this HTTP status and service code.
pub(crate) fn api_status(status: u16, code: &str) -> ApiError {
    ApiError::Status {
        status,
        code: code.to_owned(),
        message: "m".to_owned(),
    }
}

/// Float lists as `lists_as_json` stages them for Snowflake, as 32-bit floats when `float32`: each row's JSON text joined by `|` (`null` for NULL), or the error.
pub(crate) fn staged_float_lists(
    rows: Vec<Option<Vec<Option<f64>>>>,
    float32: bool,
) -> Result<String, String> {
    let lists: arrow_array::ArrayRef =
        std::sync::Arc::new(arrow_array::ListArray::from_iter_primitive::<
            arrow_array::types::Float64Type,
            _,
            _,
        >(rows));
    let lists = match float32 {
        true => arrow_cast::cast(
            &lists,
            &arrow_schema::DataType::List(std::sync::Arc::new(arrow_schema::Field::new(
                "item",
                arrow_schema::DataType::Float32,
                true,
            ))),
        )
        .map_err(|error| error.to_string())?,
        false => lists,
    };
    let batch = arrow_array::RecordBatch::try_from_iter([("ratios", lists)])
        .map_err(|error| error.to_string())?;
    let staged = crate::adapters::snowflake::_helpers::write::table_writer::lists_as_json(batch)?;
    let options = arrow_cast::display::FormatOptions::default().with_null("null");
    let formatter = arrow_cast::display::ArrayFormatter::try_new(staged.column(0), &options)
        .map_err(|error| error.to_string())?;
    Ok((0..staged.num_rows())
        .map(|row| formatter.value(row).to_string())
        .collect::<Vec<_>>()
        .join("|"))
}

/// CSV files in `encoding`, with or without a header, and `skip_rows` lines before it, read whole into the record column.
pub(crate) fn csv_in(
    encoding: &str,
    header: bool,
    skip_rows: u64,
) -> crate::files_source::models::FilesEncoding {
    use crate::files_source::models::{CsvOptions, FilesEncoding, SourceFormat};
    FilesEncoding {
        format: SourceFormat::Csv,
        csv: CsvOptions {
            header,
            encoding: encoding.to_owned(),
            skip_rows,
            ..CsvOptions::default()
        },
        record: Some(crate::files_source::constants::RECORD_COLUMN.to_owned()),
        ..FilesEncoding::default()
    }
}

/// The statements loading a Snowflake source's rows into `RAW.ORDERS`, batch 3 of load L1, with constant `region` = `'EU'` and the source's columns read as typed: from `files` unloaded files (`data_<n>.parquet` under `lake/unload/run-1/`, on the stage's `unload/` folder), or with none, from the query `SELECT ...`.
pub(crate) fn unloaded_sql(
    columns: &[(&str, ColumnType, Option<ColumnType>)],
    files: Option<usize>,
) -> Vec<String> {
    use crate::adapters::snowflake::main::copy::_unloaded_sql::unloaded_statements;
    use crate::adapters::snowflake::models::{UnloadedFrom, UnloadedLoad};
    use crate::postgres_source::models::{ReadColumn, WireType};
    use crate::schema_plan::models::{ColumnOrigin, DesiredColumn};

    let desired: Vec<DesiredColumn> = columns
        .iter()
        .map(|(name, column_type, _)| DesiredColumn {
            name: (*name).to_owned(),
            column_type: column_type.clone(),
            origin: ColumnOrigin::Source,
        })
        .collect();
    let read: Vec<ReadColumn> = columns
        .iter()
        .filter_map(|(name, _, read)| {
            Some(ReadColumn {
                name: (*name).to_owned(),
                expression: format!("\"{name}\""),
                wire: WireType::Text,
                output: read.clone()?,
            })
        })
        .collect();
    let keys: Vec<String> = (0..files.unwrap_or_default())
        .map(|file| format!("data_{file}.parquet"))
        .collect();
    let table = TableName {
        database: None,
        schema: "raw".to_owned(),
        table: "orders".to_owned(),
    };
    unloaded_statements(&UnloadedLoad {
        into: &table,
        columns: &desired,
        read: &read,
        constants: &[("region".to_owned(), ColumnType::Text, "EU".to_owned())],
        compat: crate::load_naming::models::Compat::Sqlload,
        batch: 3,
        load_id: "L1",
        loaded_at: "2026-11-18T00:00:00Z",
        from: files.map_or(UnloadedFrom::Query("SELECT ..."), |_| UnloadedFrom::Files {
            stage: "@\"DB\".\"RAW\".\"LAKE\"",
            folder: "unload/run-1/",
            keys: &keys,
            filename_prefix: "lake/unload/run-1/",
        }),
    })
}

/// Why Snowflake does not load the case's unloaded files itself, or `None` when it does.
pub(crate) fn unload_blocked_for(test_case: &UnloadBlockedTestCase) -> Option<String> {
    let route = WarehouseRoute::Unload {
        store: test_case.unload_to.map_or_else(
            || Store::InternalStage("sqlload_unload".to_owned()),
            |folder| Store::ObjectStore(folder.to_owned()),
        ),
        stage: String::new(),
        same_connection: false,
    };
    let stage = Some(StageRoute::External(Box::new(stage())))
        .filter(|_| test_case.external)
        .unwrap_or(StageRoute::User);
    unload_blocked(
        Warehouse::Snowflake,
        (test_case.masks, &[]),
        Some(&route),
        Some(&stage),
    )
}

/// Why the case's target does not read a Snowflake unload to `s3://lake/raw/unload/` itself, or `None` when it does.
pub(crate) fn unload_readers_for(
    test_case: &crate::adapters::snowflake::tests::test_types::UnloadReadersTestCase,
) -> Option<String> {
    let route = WarehouseRoute::Unload {
        store: Store::ObjectStore("s3://lake/raw/unload/".to_owned()),
        stage: String::new(),
        same_connection: false,
    };
    use crate::snowflake_source::_helpers::catalog::source_column;
    let column = source_column("c", test_case.column_type, true);
    unload_blocked(
        test_case.warehouse,
        (test_case.masks, &[column]),
        Some(&route),
        None,
    )
}

/// How many requests the case's statements are sent as, each checked to fit `MAX_COPY_SQL_BYTES`, and whether the first commits only when every unloaded row loads; or the error up to its first comma.
pub(crate) fn unloaded_requests_for(
    test_case: &UnloadedRequestsTestCase,
) -> Result<(usize, bool), String> {
    use crate::adapters::snowflake::_helpers::write::unloaded_load::unloaded_requests;
    use crate::adapters::snowflake::constants::MAX_COPY_SQL_BYTES;

    let (statements, unloaded) = test_case.copies.map_or_else(
        || (vec!["INSERT INTO t SELECT 1".to_owned()], None),
        |(count, length)| {
            (
                (0..count)
                    .map(|index| format!("COPY INTO t /* {index} */ {}", "x".repeat(length)))
                    .collect::<Vec<String>>(),
                Some((10, count * 1_000)),
            )
        },
    );
    let requests = unloaded_requests(&statements, unloaded, test_case.direct)
        .map_err(|error| error.split(',').next().unwrap_or_default().to_owned())?;
    assert!(
        requests
            .iter()
            .all(|request| request.len() <= MAX_COPY_SQL_BYTES),
        "{}: a request is longer than the limit",
        test_case.description
    );
    let sent: usize = requests
        .iter()
        .map(|request| request.matches("COPY INTO t /*").count())
        .sum();
    assert_eq!(
        sent,
        test_case.copies.map_or(0, |(count, _)| count),
        "{}: every COPY is sent once",
        test_case.description
    );
    Ok((requests.len(), requests[0].contains("IF (loaded = ")))
}

/// An S3 store in bucket `lake` with `region`, `endpoint` and the connection's own key `key_id`.
pub(crate) fn lake_store(
    region: Option<&str>,
    endpoint: Option<&str>,
    key_id: Option<&str>,
) -> crate::store_paths::models::StoreKind {
    crate::store_paths::models::StoreKind::S3 {
        bucket: "lake".to_owned(),
        region: region.map(str::to_owned),
        endpoint: endpoint.map(str::to_owned),
        profile: None,
        keys: key_id.map(|key_id| {
            Box::new(crate::stage_api::models::AwsCredentials {
                key_id: key_id.to_owned(),
                secret: sqlload_auth::auth::models::Secret("s".to_owned()),
                session_token: None,
            })
        }),
    }
}

/// The functions `sql` calls, by name in capitals: each word outside a string literal directly before `(` that follows no `AS` (which names a type, as `AS NUMBER(38,0)`).
pub(crate) fn called_functions(sql: &str) -> Result<Vec<String>, String> {
    let literal = regex::Regex::new("'[^']*'").map_err(|error| error.to_string())?;
    let call = regex::Regex::new(r"(\bAS\s+)?\b([A-Za-z_$][A-Za-z0-9_$]*)\(")
        .map_err(|error| error.to_string())?;
    let unquoted = literal.replace_all(sql, "''");
    let mut called: Vec<String> = call
        .captures_iter(&unquoted)
        .filter(|captures| captures.get(1).is_none())
        .filter_map(|captures| captures.get(2))
        .map(|name| name.as_str().to_ascii_uppercase())
        .collect();
    called.sort();
    called.dedup();
    Ok(called)
}
