//! The part of a configuration an offline test needs, read without any credential.

use std::path::Path;

use figment::{
    Figment,
    providers::{Format, Toml},
};
use serde::{Deserialize, Serialize};

use super::loader::{reject_unknown_config_keys, stand_in_for_secrets};
use super::pipeline::PipelineConfig;
use super::schema::AppConfig;
use super::sink::{NamedSinkConfig, SinkConfig};
use crate::error::ConfigError;

/// Rules, routes and destinations. The source, the state store and the admin API play no part
/// in where an event goes.
#[derive(Debug, Deserialize, Serialize)]
pub(crate) struct OfflineConfig {
    #[serde(default)]
    pub(crate) pipeline: PipelineConfig,
    pub(crate) sink: SinkConfig,
    #[serde(default)]
    pub(crate) sinks: Vec<NamedSinkConfig>,
}

/// Read the file alone: no `{ env }` or `{ file }` reference is followed, and no `RUSTCDC_`
/// variable overlays it. Every reference becomes the same fixed text, so a keyed mask is
/// computed with a key that is not the production one, and two runs agree.
pub(crate) fn load(config_path: &Path) -> Result<OfflineConfig, ConfigError> {
    let raw: serde_json::Value = Figment::new()
        .merge(Toml::file_exact(config_path))
        .extract()
        .map_err(|error| ConfigError::Load(Box::new(error)))?;
    let mut raw = super::migrations::load_and_migrate_value(raw, AppConfig::SUPPORTED_API_VERSION)?;
    if let Some(document) = raw.as_object_mut() {
        document.retain(|key, _| ["pipeline", "sink", "sinks"].contains(&key.as_str()));
    }
    stand_in_for_secrets(&mut raw);

    let config: OfflineConfig = serde_path_to_error::deserialize(raw.clone()).map_err(|error| {
        let path = error.path().to_string();
        ConfigError::Invalid(format!("{path}: {}", error.into_inner()))
    })?;
    let round_tripped = serde_json::to_value(&config)
        .map_err(|e| ConfigError::Invalid(format!("failed to re-serialise configuration: {e}")))?;
    reject_unknown_config_keys(&raw, &round_tripped)?;
    Ok(config)
}
