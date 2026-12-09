use crate::settings::main::sqlload_refusal::sqlload_refusal;
use crate::settings::models::WarehouseSettings;

/// The crate's refusal of a warehouse's settings: a parse error, else the keys SQLLoad can't use yet.
pub(crate) fn crate_refusal(warehouse: &str, settings: &str) -> Option<String> {
    let text: String = format!("kind = \"{warehouse}\"\n{settings}");
    toml::from_str::<WarehouseSettings>(&text)
        .map_err(|error| error.to_string())
        .map_or_else(Some, |parsed| sqlload_refusal(&parsed))
}
