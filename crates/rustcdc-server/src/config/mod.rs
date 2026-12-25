pub mod codec;
pub mod dlq;
pub mod lineage;
mod loader;
mod migrations;
pub(crate) mod net;
pub(crate) mod offline;
pub mod oidc;
pub mod pipeline;
pub mod registry;
pub mod schema;
mod shape;
pub mod sink;
pub mod source;
mod source_profile;
pub mod state;

pub(crate) use self::loader::validate_http_sink_url_policy;
#[cfg(test)]
pub(crate) use loader::lineage_tests::lineage_fixture as loader_lineage_fixture;
pub use loader::{apply_run_overrides, load, load_and_migrate};
pub use schema::AppConfig;
pub use source_profile::{resolve_runtime_source_config, validate_source_config};

/// How the schema describes a value that is a credential only sometimes: the loader decides
/// by its content or key, so an editor accepts both spellings.
#[cfg(test)]
#[allow(dead_code)] // Only its schema is used.
#[derive(schemars::JsonSchema)]
#[schemars(untagged)]
pub(crate) enum TextOrReference {
    Text(String),
    Reference(rustcdc::SecretString),
}

/// The reviewed schema editors validate against, covering every connector whatever this
/// binary was built with.
pub(crate) const CONFIG_SCHEMA: &[u8] = include_bytes!("../../schema/config.json");

#[cfg(all(test, feature = "postgres", feature = "mysql", feature = "sqlserver"))]
mod editor_tests;
