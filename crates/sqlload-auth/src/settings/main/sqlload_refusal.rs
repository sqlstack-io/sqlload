use crate::settings::models::WarehouseSettings;

/// Why SQLLoad can't open a connection with these settings, naming every key it can't use yet; `None` when it can.
pub fn sqlload_refusal(settings: &WarehouseSettings) -> Option<String> {
    let (warehouse, keys): (&str, Vec<(&str, bool)>) = match settings {
        WarehouseSettings::ClickHouse(clickhouse) => (
            "ClickHouse",
            vec![
                ("database", clickhouse.database.is_some()),
                ("verify", clickhouse.verify.is_some()),
                ("settings", clickhouse.settings.is_some()),
                ("dsn", clickhouse.dsn.is_some()),
                ("connect_timeout", clickhouse.connect_timeout.is_some()),
                (
                    "send_receive_timeout",
                    clickhouse.send_receive_timeout.is_some(),
                ),
            ],
        ),
        WarehouseSettings::DuckDb(duckdb) => (
            "DuckDB",
            vec![
                ("read_only", duckdb.read_only.is_some()),
                ("extensions", duckdb.extensions.is_some()),
                ("settings", duckdb.settings.is_some()),
                ("attach", duckdb.attach.is_some()),
            ],
        ),
        WarehouseSettings::MotherDuck(motherduck) => (
            "MotherDuck",
            vec![
                ("extensions", motherduck.extensions.is_some()),
                ("settings", motherduck.settings.is_some()),
                ("attach", motherduck.attach.is_some()),
            ],
        ),
    };
    let unsupported: Vec<String> = keys
        .into_iter()
        .filter(|(_, set)| *set)
        .map(|(key, _)| format!("`{key}`"))
        .collect();
    (!unsupported.is_empty()).then(|| {
        format!(
            "SQLLoad doesn't support these {warehouse} settings yet: {}",
            unsupported.join(", ")
        )
    })
}
