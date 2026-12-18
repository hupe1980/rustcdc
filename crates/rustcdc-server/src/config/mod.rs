pub mod codec;
pub mod dlq;
pub mod lineage;
mod loader;
mod migrations;
pub(crate) mod net;
pub mod oidc;
pub mod pipeline;
pub mod registry;
pub mod schema;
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

#[cfg(all(test, feature = "postgres", feature = "mysql", feature = "sqlserver"))]
mod editor_tests;
