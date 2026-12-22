use crate::connection_keys::models::ConnectionKey;
use crate::connection_keys::models::KeyOwner::{
    Connection, NotYetInSqlBuild, NotYetInSqlLoad, SqlBuild,
};

/// Every key of the warehouse connections both tools take, by kind: SQLBuild's own keys include those that read a connection from a dbt profile (`source = "dbt_profile"`), and a driver's keys SQLLoad can't use yet are those of the Snowflake connector and libpq.
pub(crate) const CONNECTION_KEYS: &[ConnectionKey] = &[
    ConnectionKey {
        kind: "snowflake",
        key: "account",
        owner: Connection,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "user",
        owner: Connection,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "password",
        owner: Connection,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "database",
        owner: Connection,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "warehouse",
        owner: Connection,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "role",
        owner: Connection,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "authenticator",
        owner: Connection,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "passcode",
        owner: Connection,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "passcode_in_password",
        owner: Connection,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "private_key",
        owner: Connection,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "private_key_file",
        owner: Connection,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "private_key_file_pwd",
        owner: Connection,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "private_key_passphrase",
        owner: Connection,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "token",
        owner: Connection,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "oauth_client_id",
        owner: Connection,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "oauth_client_secret",
        owner: Connection,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "oauth_redirect_uri",
        owner: Connection,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "oauth_token_request_url",
        owner: Connection,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "oauth_scope",
        owner: Connection,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "client_request_mfa_token",
        owner: Connection,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "load_method",
        owner: Connection,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "file_stage",
        owner: Connection,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "session_parameters",
        owner: Connection,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "login_timeout",
        owner: Connection,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "network_timeout",
        owner: Connection,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "secondary_roles",
        owner: SqlBuild,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "configured_warehouse",
        owner: SqlBuild,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "source",
        owner: SqlBuild,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "profile",
        owner: SqlBuild,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "target",
        owner: SqlBuild,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "project_dir",
        owner: SqlBuild,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "profiles_dir",
        owner: SqlBuild,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "base_url",
        owner: NotYetInSqlBuild,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "dsn",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "host",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "port",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "proxy_host",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "proxy_port",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "proxy_user",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "proxy_password",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "no_proxy",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "protocol",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "region",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "schema",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "session_id",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "socket_timeout",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "external_browser_timeout",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "platform_detection_timeout_seconds",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "token_file_path",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "workload_identity_provider",
        owner: Connection,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "workload_identity_entra_resource",
        owner: Connection,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "workload_identity_impersonation_path",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "workload_identity_aws_use_outbound_token",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "workload_identity_host",
        owner: Connection,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "application",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "internal_application_name",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "internal_application_version",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "disable_ocsp_checks",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "ocsp_fail_open",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "ocsp_root_certs_dict_lock_timeout",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "inject_client_pause",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "autocommit",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "client_session_keep_alive",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "client_session_keep_alive_heartbeat_frequency",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "client_prefetch_threads",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "client_fetch_threads",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "client_fetch_use_mp",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "numpy",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "ocsp_response_cache_filename",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "validate_default_parameters",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "probe_connection",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "paramstyle",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "timezone",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "consent_cache_id_token",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "service_name",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "support_negative_year",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "log_max_query_length",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "disable_request_pooling",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "client_store_temporary_credential",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "use_openssl_only",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "arrow_number_to_decimal",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "enable_stage_s3_privatelink_for_us_east_1",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "reuse_results",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "interpolate_empty_sequences",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "enable_connection_diag",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "connection_diag_log_path",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "connection_diag_whitelist_path",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "connection_diag_allowlist_path",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "log_imported_packages_in_telemetry",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "disable_query_context_cache",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "json_result_force_utf8_decoding",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "server_session_keep_alive",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "enable_retry_reason_in_query_response",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "session_token",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "master_token",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "master_validity_in_seconds",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "disable_console_login",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "debug_arrow_chunk",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "disable_saml_url_check",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "iobound_tpe_limit",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "oauth_credentials_in_body",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "oauth_authorization_url",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "oauth_socket_uri",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "oauth_disable_pkce",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "oauth_enable_refresh_tokens",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "oauth_enable_single_use_refresh_tokens",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "check_arrow_conversion_error_on_every_column",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "external_session_id",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "unsafe_file_write",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "unsafe_skip_file_permissions_check",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "reraise_error_in_file_transfer_work_function",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "cert_revocation_check_mode",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "allow_certificates_without_crl_url",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "crl_connection_timeout_ms",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "crl_read_timeout_ms",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "crl_cache_validity_hours",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "enable_crl_cache",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "enable_crl_file_cache",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "crl_cache_dir",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "crl_cache_removal_delay_days",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "crl_cache_cleanup_interval_hours",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "crl_cache_start_cleanup",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "snowflake",
        key: "crl_download_max_size",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "databricks",
        key: "server_hostname",
        owner: Connection,
    },
    ConnectionKey {
        kind: "databricks",
        key: "http_path",
        owner: Connection,
    },
    ConnectionKey {
        kind: "databricks",
        key: "catalog",
        owner: Connection,
    },
    ConnectionKey {
        kind: "databricks",
        key: "volume",
        owner: Connection,
    },
    ConnectionKey {
        kind: "databricks",
        key: "token",
        owner: Connection,
    },
    ConnectionKey {
        kind: "databricks",
        key: "schema",
        owner: SqlBuild,
    },
    ConnectionKey {
        kind: "databricks",
        key: "staging_allowed_local_path",
        owner: SqlBuild,
    },
    ConnectionKey {
        kind: "databricks",
        key: "source",
        owner: SqlBuild,
    },
    ConnectionKey {
        kind: "databricks",
        key: "profile",
        owner: SqlBuild,
    },
    ConnectionKey {
        kind: "databricks",
        key: "target",
        owner: SqlBuild,
    },
    ConnectionKey {
        kind: "databricks",
        key: "project_dir",
        owner: SqlBuild,
    },
    ConnectionKey {
        kind: "databricks",
        key: "profiles_dir",
        owner: SqlBuild,
    },
    ConnectionKey {
        kind: "databricks",
        key: "client_id",
        owner: Connection,
    },
    ConnectionKey {
        kind: "databricks",
        key: "client_secret",
        owner: Connection,
    },
    ConnectionKey {
        kind: "bigquery",
        key: "project",
        owner: Connection,
    },
    ConnectionKey {
        kind: "bigquery",
        key: "location",
        owner: Connection,
    },
    ConnectionKey {
        kind: "bigquery",
        key: "credentials_path",
        owner: Connection,
    },
    ConnectionKey {
        kind: "bigquery",
        key: "source",
        owner: SqlBuild,
    },
    ConnectionKey {
        kind: "bigquery",
        key: "profile",
        owner: SqlBuild,
    },
    ConnectionKey {
        kind: "bigquery",
        key: "target",
        owner: SqlBuild,
    },
    ConnectionKey {
        kind: "bigquery",
        key: "project_dir",
        owner: SqlBuild,
    },
    ConnectionKey {
        kind: "bigquery",
        key: "profiles_dir",
        owner: SqlBuild,
    },
    ConnectionKey {
        kind: "bigquery",
        key: "service_account_key",
        owner: Connection,
    },
    ConnectionKey {
        kind: "bigquery",
        key: "impersonate_service_account",
        owner: Connection,
    },
    ConnectionKey {
        kind: "bigquery",
        key: "base_url",
        owner: NotYetInSqlBuild,
    },
    ConnectionKey {
        kind: "bigquery",
        key: "storage_url",
        owner: NotYetInSqlBuild,
    },
    ConnectionKey {
        kind: "clickhouse",
        key: "host",
        owner: Connection,
    },
    ConnectionKey {
        kind: "clickhouse",
        key: "port",
        owner: Connection,
    },
    ConnectionKey {
        kind: "clickhouse",
        key: "user",
        owner: Connection,
    },
    ConnectionKey {
        kind: "clickhouse",
        key: "username",
        owner: Connection,
    },
    ConnectionKey {
        kind: "clickhouse",
        key: "password",
        owner: Connection,
    },
    ConnectionKey {
        kind: "clickhouse",
        key: "secure",
        owner: Connection,
    },
    ConnectionKey {
        kind: "clickhouse",
        key: "database",
        owner: Connection,
    },
    ConnectionKey {
        kind: "clickhouse",
        key: "settings",
        owner: Connection,
    },
    ConnectionKey {
        kind: "clickhouse",
        key: "connect_timeout",
        owner: Connection,
    },
    ConnectionKey {
        kind: "clickhouse",
        key: "send_receive_timeout",
        owner: Connection,
    },
    ConnectionKey {
        kind: "clickhouse",
        key: "verify",
        owner: Connection,
    },
    ConnectionKey {
        kind: "clickhouse",
        key: "dsn",
        owner: Connection,
    },
    ConnectionKey {
        kind: "postgres",
        key: "host",
        owner: Connection,
    },
    ConnectionKey {
        kind: "postgres",
        key: "port",
        owner: Connection,
    },
    ConnectionKey {
        kind: "postgres",
        key: "user",
        owner: Connection,
    },
    ConnectionKey {
        kind: "postgres",
        key: "password",
        owner: Connection,
    },
    ConnectionKey {
        kind: "postgres",
        key: "dbname",
        owner: Connection,
    },
    ConnectionKey {
        kind: "postgres",
        key: "sslmode",
        owner: Connection,
    },
    ConnectionKey {
        kind: "postgres",
        key: "sslrootcert",
        owner: Connection,
    },
    ConnectionKey {
        kind: "postgres",
        key: "sslcert",
        owner: Connection,
    },
    ConnectionKey {
        kind: "postgres",
        key: "sslkey",
        owner: Connection,
    },
    ConnectionKey {
        kind: "postgres",
        key: "connect_timeout",
        owner: Connection,
    },
    ConnectionKey {
        kind: "postgres",
        key: "application_name",
        owner: Connection,
    },
    ConnectionKey {
        kind: "postgres",
        key: "options",
        owner: Connection,
    },
    ConnectionKey {
        kind: "postgres",
        key: "role",
        owner: Connection,
    },
    ConnectionKey {
        kind: "postgres",
        key: "keepalives",
        owner: Connection,
    },
    ConnectionKey {
        kind: "postgres",
        key: "keepalives_idle",
        owner: Connection,
    },
    ConnectionKey {
        kind: "postgres",
        key: "keepalives_interval",
        owner: Connection,
    },
    ConnectionKey {
        kind: "postgres",
        key: "keepalives_count",
        owner: Connection,
    },
    ConnectionKey {
        kind: "postgres",
        key: "tcp_user_timeout",
        owner: Connection,
    },
    ConnectionKey {
        kind: "postgres",
        key: "service",
        owner: Connection,
    },
    ConnectionKey {
        kind: "postgres",
        key: "passfile",
        owner: Connection,
    },
    ConnectionKey {
        kind: "postgres",
        key: "temporary_test_functions",
        owner: SqlBuild,
    },
    ConnectionKey {
        kind: "postgres",
        key: "prepare_threshold",
        owner: SqlBuild,
    },
    ConnectionKey {
        kind: "postgres",
        key: "source",
        owner: SqlBuild,
    },
    ConnectionKey {
        kind: "postgres",
        key: "profile",
        owner: SqlBuild,
    },
    ConnectionKey {
        kind: "postgres",
        key: "target",
        owner: SqlBuild,
    },
    ConnectionKey {
        kind: "postgres",
        key: "project_dir",
        owner: SqlBuild,
    },
    ConnectionKey {
        kind: "postgres",
        key: "profiles_dir",
        owner: SqlBuild,
    },
    ConnectionKey {
        kind: "postgres",
        key: "ssh",
        owner: NotYetInSqlBuild,
    },
    ConnectionKey {
        kind: "postgres",
        key: "hostaddr",
        owner: Connection,
    },
    ConnectionKey {
        kind: "postgres",
        key: "require_auth",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "postgres",
        key: "channel_binding",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "postgres",
        key: "client_encoding",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "postgres",
        key: "fallback_application_name",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "postgres",
        key: "replication",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "postgres",
        key: "gssencmode",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "postgres",
        key: "requiressl",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "postgres",
        key: "sslnegotiation",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "postgres",
        key: "sslcompression",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "postgres",
        key: "sslkeylogfile",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "postgres",
        key: "sslpassword",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "postgres",
        key: "sslcertmode",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "postgres",
        key: "sslcrl",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "postgres",
        key: "sslcrldir",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "postgres",
        key: "sslsni",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "postgres",
        key: "requirepeer",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "postgres",
        key: "ssl_min_protocol_version",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "postgres",
        key: "ssl_max_protocol_version",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "postgres",
        key: "min_protocol_version",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "postgres",
        key: "max_protocol_version",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "postgres",
        key: "krbsrvname",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "postgres",
        key: "gsslib",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "postgres",
        key: "gssdelegation",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "postgres",
        key: "scram_client_key",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "postgres",
        key: "scram_server_key",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "postgres",
        key: "target_session_attrs",
        owner: Connection,
    },
    ConnectionKey {
        kind: "postgres",
        key: "load_balance_hosts",
        owner: Connection,
    },
    ConnectionKey {
        kind: "postgres",
        key: "oauth_issuer",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "postgres",
        key: "oauth_client_id",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "postgres",
        key: "oauth_client_secret",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "postgres",
        key: "oauth_scope",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "postgres",
        key: "oauth_ca_file",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "postgres",
        key: "conninfo",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "sqlserver",
        key: "host",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "sqlserver",
        key: "server",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "sqlserver",
        key: "port",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "sqlserver",
        key: "user",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "sqlserver",
        key: "username",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "sqlserver",
        key: "password",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "sqlserver",
        key: "database",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "sqlserver",
        key: "dbname",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "sqlserver",
        key: "login_timeout",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "odbc",
        key: "connection_string",
        owner: NotYetInSqlBuild,
    },
    ConnectionKey {
        kind: "odbc",
        key: "dsn",
        owner: NotYetInSqlBuild,
    },
    ConnectionKey {
        kind: "odbc",
        key: "user",
        owner: NotYetInSqlBuild,
    },
    ConnectionKey {
        kind: "odbc",
        key: "password",
        owner: NotYetInSqlBuild,
    },
    ConnectionKey {
        kind: "duckdb",
        key: "database",
        owner: Connection,
    },
    ConnectionKey {
        kind: "duckdb",
        key: "read_only",
        owner: SqlBuild,
    },
    ConnectionKey {
        kind: "duckdb",
        key: "source",
        owner: SqlBuild,
    },
    ConnectionKey {
        kind: "duckdb",
        key: "profile",
        owner: SqlBuild,
    },
    ConnectionKey {
        kind: "duckdb",
        key: "target",
        owner: SqlBuild,
    },
    ConnectionKey {
        kind: "duckdb",
        key: "project_dir",
        owner: SqlBuild,
    },
    ConnectionKey {
        kind: "duckdb",
        key: "profiles_dir",
        owner: SqlBuild,
    },
    ConnectionKey {
        kind: "duckdb",
        key: "extensions",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "duckdb",
        key: "settings",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "duckdb",
        key: "attach",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "motherduck",
        key: "database",
        owner: Connection,
    },
    ConnectionKey {
        kind: "motherduck",
        key: "token",
        owner: Connection,
    },
    ConnectionKey {
        kind: "motherduck",
        key: "load_method",
        owner: Connection,
    },
    ConnectionKey {
        kind: "motherduck",
        key: "read_only",
        owner: SqlBuild,
    },
    ConnectionKey {
        kind: "motherduck",
        key: "extensions",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "motherduck",
        key: "settings",
        owner: NotYetInSqlLoad,
    },
    ConnectionKey {
        kind: "motherduck",
        key: "attach",
        owner: NotYetInSqlLoad,
    },
];
