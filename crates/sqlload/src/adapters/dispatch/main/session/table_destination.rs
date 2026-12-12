//! The destination one table loads through.

use crate::adapters::bigquery::models::BigQueryLink;
use crate::adapters::clickhouse::models::{ClickHouseDestination, ClickHouseLink};
use crate::adapters::databricks::models::DatabricksLink;
use crate::adapters::dispatch::models::Destination;
use crate::adapters::duckdb::main::_own_connection::own_connection;
use crate::adapters::duckdb::models::DuckDbConnection;
use crate::adapters::postgres::models::PostgresLink;
use crate::adapters::session::main::_table_session::table_session;
use crate::adapters::snowflake::models::SnowflakeLink;
use crate::loader::errors::LoaderError;

/// The destination for one table's load: a caller's session gets a session of its own, for the same reasons as the warehouse's own destination; DuckDB gets a connection of its own, so the table's transactions never mix with another table loading at the same time; BigQuery a Storage Write API connection of its own, so a table's open streams never wait on another table's for the connection's stream limit; Postgres a session of its own, which holds the table's temporary staging table and its transactions.
pub fn table_destination(destination: &Destination) -> Result<Destination, LoaderError> {
    match destination {
        Destination::DuckDb(duckdb) => match &duckdb.connection {
            DuckDbConnection::Caller(session) => {
                let mut own = duckdb.clone();
                own.connection = DuckDbConnection::Caller(Box::new(table_session(session)));
                own.secrets = std::sync::Arc::default();
                Ok(Destination::DuckDb(own))
            }
            _ => Ok(Destination::DuckDb(own_connection(duckdb)?)),
        },
        Destination::BigQuery(bigquery) => {
            let mut own = (**bigquery).clone();
            own.link = match &bigquery.link {
                BigQueryLink::Api(api) => {
                    let mut api = api.clone();
                    api.channel = std::sync::Arc::default();
                    BigQueryLink::Api(api)
                }
                BigQueryLink::Caller(session) => {
                    BigQueryLink::Caller(Box::new(table_session(session)))
                }
            };
            Ok(Destination::BigQuery(Box::new(own)))
        }
        Destination::Postgres(postgres) => {
            let mut own = (**postgres).clone();
            own.link = match &postgres.link {
                PostgresLink::Own(link) => {
                    let mut link = link.clone();
                    link.session = std::sync::Arc::default();
                    link.reconnects = false;
                    PostgresLink::Own(link)
                }
                PostgresLink::Caller(session) => {
                    PostgresLink::Caller(Box::new(table_session(session)))
                }
            };
            Ok(Destination::Postgres(Box::new(own)))
        }
        Destination::Snowflake(snowflake) => match &snowflake.link {
            SnowflakeLink::Caller(session) => {
                let mut own = (**snowflake).clone();
                own.link = SnowflakeLink::Caller(Box::new(table_session(session)));
                Ok(Destination::Snowflake(Box::new(own)))
            }
            SnowflakeLink::Api(_) => Ok(destination.clone()),
        },
        Destination::Databricks(databricks) => match &databricks.link {
            DatabricksLink::Caller(session) => {
                let mut own = (**databricks).clone();
                own.link = DatabricksLink::Caller(Box::new(table_session(session)));
                Ok(Destination::Databricks(Box::new(own)))
            }
            DatabricksLink::Api(_) => Ok(destination.clone()),
        },
        Destination::ClickHouse(clickhouse) => match &clickhouse.link {
            ClickHouseLink::Caller(session) => {
                Ok(Destination::ClickHouse(Box::new(ClickHouseDestination {
                    link: ClickHouseLink::Caller(Box::new(table_session(session))),
                    ddl: clickhouse.ddl.clone(),
                })))
            }
            ClickHouseLink::Http(_) => Ok(destination.clone()),
        },
        other => Ok(other.clone()),
    }
}
