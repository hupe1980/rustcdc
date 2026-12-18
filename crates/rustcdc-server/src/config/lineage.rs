//! `[lineage]`: report what flows where as OpenLineage run events.

use std::collections::BTreeMap;

use rustcdc::SecretString;
use serde::{Deserialize, Serialize};

/// OpenLineage reporting. Declaring the section turns it on.
///
/// ```toml
/// [lineage]
/// job = "orders-cdc"
/// url = "https://lineage.example.com"
/// api_key = { env = "OPENLINEAGE_API_KEY" }
/// ```
///
/// Without `url` the transport is configured the way every OpenLineage client reads it:
/// `openlineage.yml` and the `OPENLINEAGE_*` variables, or standard error when neither is set.
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct LineageConfig {
    /// The job's name in the lineage backend. Required: two pipelines with one name are one
    /// job there, so the name is the operator's choice rather than a default.
    pub job: String,

    /// The job's namespace (default `rustcdc`).
    #[serde(default = "default_namespace")]
    pub namespace: String,

    /// The OpenLineage HTTP endpoint's base URL; `/api/v1/lineage` is appended.
    #[serde(default)]
    pub url: Option<String>,

    /// Bearer token for `url`, as a deferred reference (`{ env = "…" }`).
    #[serde(default)]
    pub api_key: Option<SecretString>,

    /// Permit sending without TLS to a non-loopback host: `http://` in `url`, or a transport
    /// from `openlineage.yml` or `OPENLINEAGE_*` that does so (checked at startup). Lineage
    /// events name every captured table, its columns and types, and the database host; in the
    /// clear that is an inventory of the estate for anyone on the path.
    #[serde(default)]
    pub allow_insecure: bool,

    /// The captured database's namespace as the rest of the lineage graph names it, when the
    /// configured host is not that name — a proxy, a sidecar, `localhost`. For example
    /// `postgres://db.prod.internal:5432`.
    #[serde(default)]
    pub source_namespace: Option<String>,

    /// At most one RUNNING event per this many seconds (1–3600, default 10). A change waits
    /// at most this long to be reported.
    #[serde(default = "default_interval_secs")]
    pub interval_secs: u64,

    /// The job's description in the lineage backend.
    #[serde(default)]
    pub description: Option<String>,

    /// The job's owners, by name.
    #[serde(default)]
    pub owners: Vec<String>,

    /// Tags on the job.
    #[serde(default)]
    pub tags: BTreeMap<String, String>,
}

fn default_namespace() -> String {
    "rustcdc".to_string()
}

fn default_interval_secs() -> u64 {
    10
}

impl LineageConfig {
    /// The coalescing interval's bounds, in seconds.
    pub const INTERVAL_SECS: std::ops::RangeInclusive<u64> = 1..=3600;

    pub fn validate(&self) -> Result<(), String> {
        if self.job.trim().is_empty() {
            return Err("lineage.job must name the job".to_string());
        }
        if self.namespace.trim().is_empty() {
            return Err("lineage.namespace must not be empty".to_string());
        }
        if !Self::INTERVAL_SECS.contains(&self.interval_secs) {
            return Err(format!(
                "lineage.interval_secs is {}; it must be between {} and {} seconds",
                self.interval_secs,
                Self::INTERVAL_SECS.start(),
                Self::INTERVAL_SECS.end()
            ));
        }
        if let Some(namespace) = &self.source_namespace
            && !namespace.contains("://")
        {
            return Err(format!(
                "lineage.source_namespace '{namespace}' must be a namespace such as \
                 postgres://db.example.com:5432"
            ));
        }
        match &self.url {
            Some(url) => validate_url(url, self.allow_insecure),
            None if self.api_key.is_some() => Err(
                "lineage.api_key is set without lineage.url, so it would be used for nothing; \
                 set lineage.url, or configure the transport through openlineage.yml instead"
                    .to_string(),
            ),
            None => Ok(()),
        }
    }
}

fn validate_url(url: &str, allow_insecure: bool) -> Result<(), String> {
    let parsed =
        url::Url::parse(url).map_err(|e| format!("lineage.url must be an absolute URL: {e}"))?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        // Never echo the URL: the userinfo is the thing being refused.
        return Err(
            "lineage.url must not carry credentials; use lineage.api_key = { env = \"…\" }"
                .to_string(),
        );
    }
    match parsed.scheme() {
        "https" => Ok(()),
        "http" if allow_insecure || crate::config::net::is_loopback(&parsed) => Ok(()),
        "http" => Err(format!(
            "lineage.url '{url}' is plaintext to a non-loopback host: lineage events name every \
             captured table, column and the database host. Use https://, or set \
             lineage.allow_insecure = true"
        )),
        other => Err(format!(
            "lineage.url scheme must be https (or http); found '{other}'"
        )),
    }
}
