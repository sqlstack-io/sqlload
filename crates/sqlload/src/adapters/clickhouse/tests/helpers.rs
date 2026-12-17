//! What the ClickHouse tests build their cases from.

use arrow_array::{ArrayRef, RecordBatch};

use crate::adapters::clickhouse::_helpers::write::arrow_batch::clickhouse_batch;
use crate::column_types::models::ColumnType;
use crate::schema_plan::models::{ColumnOrigin, DesiredColumn};

/// A planned column `name` of `column_type`, mapped from the source.
pub(crate) fn desired(name: &str, column_type: ColumnType) -> DesiredColumn {
    DesiredColumn {
        name: name.to_owned(),
        column_type,
        origin: ColumnOrigin::Source,
    }
}

/// A batch of `columns`.
pub(crate) fn batch_of(columns: Vec<(&str, ArrayRef)>) -> Result<RecordBatch, String> {
    RecordBatch::try_from_iter(columns).map_err(|error| error.to_string())
}

/// Each column of `batch` as `name: type = value|value`, NULLs as `null`, columns joined by `; `.
fn shown(batch: &RecordBatch) -> Result<String, String> {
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

/// `batch` prepared for ClickHouse with `columns` (into a build table when `builds`), shown as [`shown`], or its error up to the first `: `.
pub(crate) fn converted(
    batch: &RecordBatch,
    (columns, builds): (&[DesiredColumn], bool),
) -> Result<Result<String, String>, String> {
    clickhouse_batch(batch, (columns, builds))
        .map_err(|error| error.split(": ").next().unwrap_or_default().to_owned())
        .map(|batch| shown(&batch))
        .map_or_else(|error| Ok(Err(error)), |shown| shown.map(Ok))
}

/// The query parameters a statement sent through connection `ch` of `connection` carries before SQLLoad's own settings, as `name=value` joined with `&`, or the problem reading or reaching it reports; `PORT` in `connection` becomes a local server's port.
pub(crate) fn connection_request(connection: &str) -> String {
    let seen: std::sync::Arc<std::sync::Mutex<Vec<String>>> = std::sync::Arc::default();
    let recorded = seen.clone();
    let outcome = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
        .block_on(async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("port");
            let port = listener.local_addr().expect("address").port().to_string();
            let router = axum::Router::new().fallback(move |uri: axum::http::Uri| {
                let recorded = recorded.clone();
                async move {
                    recorded
                        .lock()
                        .expect("recorded")
                        .push(uri.query().unwrap_or_default().to_owned());
                    "1\n"
                }
            });
            tokio::spawn(async move { axum::serve(listener, router).await });
            let project = crate::project::main::parse_project::parse_project(
                &connection.replace("PORT", &port),
                &|_| None,
            )
            .map_err(|error| error.to_string())?;
            let connection = project
                .connections
                .get("ch")
                .ok_or_else(|| "no connection ch".to_owned())?;
            let destination =
                crate::adapters::clickhouse::main::session::_connect_clickhouse::connect_clickhouse(
                    connection,
                )
                .map_err(|error| error.to_string())?;
            let crate::adapters::clickhouse::models::ClickHouseLink::Http(http) = &destination.link
            else {
                return Err("not an HTTP link".to_owned());
            };
            crate::adapters::clickhouse::_helpers::session::http::send(
                http,
                None,
                b"SELECT 1".to_vec(),
            )
            .await
            .map(|_| ())
            .map_err(|error| error.to_string())
        });
    let query = seen.lock().expect("seen").concat();
    let first_own = format!(
        "{}=",
        crate::adapters::clickhouse::constants::SESSION_SETTINGS[0].0
    );
    outcome
        .map(|()| {
            query
                .split('&')
                .take_while(|pair| !pair.starts_with(&first_own))
                .collect::<Vec<&str>>()
                .join("&")
        })
        .unwrap_or_else(|problem| problem)
}

/// What a statement sent through connection `ch` of `connection` gets from a local server, given its listener by `serve`: empty when it succeeds, else the problem; `PORT` in `connection` becomes the server's port. Gives up after 20 seconds, so a timeout the connection doesn't apply shows as one.
fn stub_outcome<F>(connection: &str, serve: impl FnOnce(tokio::net::TcpListener) -> F) -> String
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
        .block_on(async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("port");
            let port = listener.local_addr().expect("address").port().to_string();
            tokio::spawn(serve(listener));
            let project = crate::project::main::parse_project::parse_project(
                &connection.replace("PORT", &port),
                &|_| None,
            )
            .map_err(|error| error.to_string())?;
            let connection = project
                .connections
                .get("ch")
                .ok_or_else(|| "no connection ch".to_owned())?;
            let destination =
                crate::adapters::clickhouse::main::session::_connect_clickhouse::connect_clickhouse(
                    connection,
                )
                .map_err(|error| error.to_string())?;
            let crate::adapters::clickhouse::models::ClickHouseLink::Http(http) = &destination.link
            else {
                return Err("not an HTTP link".to_owned());
            };
            let sent = crate::adapters::clickhouse::_helpers::session::http::send(
                http,
                None,
                b"SELECT 1".to_vec(),
            );
            tokio::time::timeout(std::time::Duration::from_secs(20), sent)
                .await
                .map_err(|_| "no answer within 20 s".to_owned())?
                .map(|_| ())
                .map_err(|error| format!("{error} {error:?}"))
        })
        .map_or_else(|problem| problem, |()| String::new())
}

/// [`stub_outcome`] against an HTTPS server with a self-signed certificate for `localhost`, which answers its one request with `1`.
pub(crate) fn self_signed_outcome(connection: &str) -> String {
    sqlload_auth::http::main::install_tls_provider::install_tls_provider();
    let signed =
        rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).expect("certificate");
    let key = rustls::pki_types::PrivateKeyDer::try_from(signed.signing_key.serialize_der())
        .expect("key");
    let config = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(vec![signed.cert.der().clone()], key)
        .expect("server config");
    let acceptor = tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(config));
    stub_outcome(connection, move |listener| async move {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let Ok((stream, _)) = listener.accept().await else {
            return;
        };
        let Ok(mut stream) = acceptor.accept(stream).await else {
            return;
        };
        let mut request = [0_u8; 65536];
        let _ = stream.read(&mut request).await;
        let _ = stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n1\n")
            .await;
        let _ = stream.shutdown().await;
    })
}

/// [`stub_outcome`] against a server that accepts the connection and never answers.
pub(crate) fn silent_outcome(connection: &str) -> String {
    stub_outcome(connection, |listener| async move {
        let held = listener.accept().await;
        std::future::pending::<()>().await;
        drop(held);
    })
}
