use rustcdc::SecretString;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

use super::oidc::OidcClientConfig;

// ─────────────────────────────────────────────────────────────────────────────
// Subject naming strategy
// ─────────────────────────────────────────────────────────────────────────────

/// Determines how the schema subject name is constructed for a given event.
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[derive(Debug, Deserialize, Serialize, Clone, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum SubjectNameStrategy {
    /// `<topic>-value` / `<topic>-key` — the Confluent default.
    #[default]
    TopicName,

    /// The fully-qualified record (table) name, e.g. `public.orders`.
    RecordName,

    /// `<topic>-<fully_qualified_record_name>`.
    TopicRecordName,
}

// ─────────────────────────────────────────────────────────────────────────────
// Registry flavour
// ─────────────────────────────────────────────────────────────────────────────

/// Which registry API the client speaks.
///
/// Both flavours emit the **same Confluent 5-byte wire framing**; they differ only in
/// the HTTP API used to register and resolve schemas.
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[derive(Debug, Deserialize, Serialize, Clone, Copy, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum RegistryFlavor {
    /// Confluent Schema Registry, or any endpoint that serves its API — Confluent
    /// Platform/Cloud, Karapace, Redpanda, or Apicurio's `/apis/ccompat/v7` path.
    #[default]
    Confluent,

    /// Apicurio Registry's **native v3 API**.
    ///
    /// `url` is the server root; the client appends `/apis/registry/v3` itself. Passing
    /// the full path produces a doubled URL and a 404 — use `flavor = "confluent"` with
    /// `http://apicurio:8080/apis/ccompat/v7` if you want the compatibility API instead.
    Apicurio,
}

// ─────────────────────────────────────────────────────────────────────────────
// Registry config
// ─────────────────────────────────────────────────────────────────────────────

/// Schema registry configuration shared by every registry-backed codec.
///
/// At most one credential: `username` + `password`, a static `token`, or an `[oidc]`
/// client whose token is renewed before it expires. Secrets are references
/// (`{ env = "…" }`, `{ file = "…" }`); the loader refuses a literal.
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[derive(Debug, Deserialize, Serialize, Clone, PartialEq, Eq)]
pub struct ConfluentRegistryConfig {
    /// Schema registry URL.
    ///
    /// For `flavor = "confluent"` this is the API root that serves `/subjects`
    /// (`https://sr.example.com`). For `flavor = "apicurio"` it is the server root.
    pub url: String,

    /// Which registry API to speak (default: `confluent`).
    #[serde(default)]
    pub flavor: RegistryFlavor,

    /// Basic-auth username, or a Confluent Cloud API key. Requires `password`.
    #[serde(default)]
    pub username: Option<String>,

    /// Basic-auth password, or a Confluent Cloud API secret.
    #[serde(default)]
    pub password: Option<SecretString>,

    /// A static bearer token. It is never renewed; for a token that expires, use `[oidc]`.
    #[serde(default)]
    pub token: Option<SecretString>,

    /// An OAuth 2 `client_credentials` client: the token is fetched from the identity
    /// provider and renewed before it expires. The same block as Kafka's SASL `[oidc]`.
    #[serde(default)]
    pub oidc: Option<Box<OidcClientConfig>>,

    /// Confluent Cloud: the logical Schema Registry cluster id (`lsrc-…`). `[oidc]` only.
    #[serde(default)]
    pub logical_cluster: Option<String>,

    /// Confluent Cloud: the identity pool id (`pool-…`). `[oidc]` only.
    #[serde(default)]
    pub identity_pool: Option<String>,

    /// A PEM file of CA certificates trusted in addition to the system roots, for a
    /// registry behind a private CA. A relative path counts from the working directory.
    #[serde(default)]
    pub ca_cert_file: Option<PathBuf>,

    /// How schema subjects are named for registered schemas
    /// (default: `topic_name`).
    #[serde(default)]
    pub subject_name_strategy: SubjectNameStrategy,

    /// Allow plaintext (non-TLS) connections to the schema registry.
    ///
    /// **Security warning**: set `true` only for local development.
    /// Production deployments must use `https://`.
    #[serde(default)]
    pub allow_insecure: bool,

    /// HTTP request timeout for schema registry API calls, in milliseconds
    /// (default: 30 000).  Set to 0 to use the client's built-in default.
    #[serde(default = "default_registry_request_timeout_ms")]
    pub request_timeout_ms: u64,

    /// TCP connect timeout in milliseconds. `0` uses the client default.
    #[serde(default)]
    pub connect_timeout_ms: u64,

    /// Register the schema on first use (default: `true`).
    ///
    /// Setting `false` requires the subject to already carry **rustcdc's** schema.
    /// The encoder compares the registered schema against the one it will write and
    /// refuses to start if they differ — an id that resolves to a different schema
    /// yields plausible-looking wrong field values downstream rather than an error,
    /// because Avro binary is positional and untagged.
    #[serde(default = "default_true")]
    pub auto_register: bool,

    /// Ask the registry to normalise schemas on registration (default: `false`).
    ///
    /// Prevents schema-id churn when equivalent schemas differ only in field ordering
    /// or formatting.
    #[serde(default)]
    pub normalize_schemas: bool,

    /// Maximum schema entries retained in the in-memory cache. `0` uses the client
    /// default (1 000).
    #[serde(default)]
    pub max_cache_entries: usize,

    /// Maximum idle keep-alive connections per host. `0` uses the `reqwest` default.
    #[serde(default)]
    pub pool_max_idle_per_host: usize,

    /// Retry policy for **transient** registry failures (transport errors, HTTP 429,
    /// HTTP 5xx). Not-found, auth and invalid-schema fail immediately.
    ///
    /// Schema resolution sits on the encode path, so without retries a single 503 fails
    /// the event and takes the pipeline down for something that clears itself in seconds.
    #[serde(default)]
    pub retry: RegistryRetryConfig,

    /// Verify the registry at startup instead of on the first event.
    ///
    /// Checks reachability, then either that the subjects carry rustcdc's schema
    /// (`auto_register = false`) or that rustcdc's schema is compatible with what is
    /// already registered (`auto_register = true`). Endpoints a registry does not
    /// implement are skipped rather than treated as failures.
    ///
    /// Confluent flavour only — the Apicurio native client is built lazily and makes no
    /// connection until first use.
    #[serde(default = "default_true")]
    pub preflight: bool,

    /// Schemas this one depends on, registered as Confluent **schema references**.
    ///
    /// rustcdc's envelope has no dependencies, so this is empty by default. It exists
    /// for deployments that register the envelope in a subject namespace where types
    /// are shared rather than inlined; without them, registration fails to resolve.
    #[serde(default)]
    pub references: Vec<SchemaReferenceConfig>,

    /// Which Apicurio identifier the schema id in each record names: `content_id` (the
    /// default, as Apicurio 3's serializers write it) or `global_id` (Apicurio 2's
    /// serializers). Consumers must read the same kind, or they resolve a different schema.
    ///
    /// `flavor = "apicurio"` only; through the Confluent-compatible API the registry decides.
    #[serde(default)]
    pub apicurio_id_kind: Option<ApicurioIdKindConfig>,
}

/// `registry.apicurio_id_kind`.
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[derive(Debug, Deserialize, Serialize, Clone, Copy, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum ApicurioIdKindConfig {
    #[default]
    ContentId,
    GlobalId,
}

/// One Confluent schema reference.
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[derive(Debug, Deserialize, Serialize, Clone, PartialEq, Eq)]
pub struct SchemaReferenceConfig {
    /// The name used inside the schema to refer to the dependency
    /// (e.g. `com.example.Address`).
    pub name: String,
    /// The subject the referenced schema is registered under.
    pub subject: String,
    /// The version of that subject to bind to.
    pub version: i32,
}

/// Jittered exponential back-off for transient registry failures.
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[derive(Debug, Deserialize, Serialize, Clone, PartialEq, Eq)]
pub struct RegistryRetryConfig {
    /// Set `false` to disable retries entirely — use this when an outer layer already
    /// retries and you do not want the two to multiply.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Maximum retry attempts after the initial try.
    #[serde(default = "default_retry_max_retries")]
    pub max_retries: u32,
    /// First back-off delay, in milliseconds.
    #[serde(default = "default_retry_base_backoff_ms")]
    pub base_backoff_ms: u64,
    /// Ceiling for the back-off delay, in milliseconds.
    #[serde(default = "default_retry_max_backoff_ms")]
    pub max_backoff_ms: u64,
}

impl Default for RegistryRetryConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_retries: default_retry_max_retries(),
            base_backoff_ms: default_retry_base_backoff_ms(),
            max_backoff_ms: default_retry_max_backoff_ms(),
        }
    }
}

fn default_true() -> bool {
    true
}

fn default_registry_request_timeout_ms() -> u64 {
    30_000
}

fn default_retry_max_retries() -> u32 {
    3
}

fn default_retry_base_backoff_ms() -> u64 {
    100
}

fn default_retry_max_backoff_ms() -> u64 {
    5_000
}

impl ConfluentRegistryConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.url.trim().is_empty() {
            return Err("registry.url must not be empty".to_string());
        }
        if !self.allow_insecure && self.url.starts_with("http://") {
            return Err(format!(
                "registry.url '{}' uses plaintext HTTP; \
                 set allow_insecure = true for local/dev use only",
                self.url
            ));
        }
        self.validate_credentials()?;
        if self.apicurio_id_kind.is_some() && self.flavor != RegistryFlavor::Apicurio {
            return Err(
                "registry.apicurio_id_kind is set but flavor is not \"apicurio\"; through the \
                 Confluent-compatible API the registry chooses the id kind itself"
                    .to_string(),
            );
        }
        if self.flavor == RegistryFlavor::Apicurio {
            // The Apicurio client appends `/apis/registry/v3` itself. A URL that already
            // carries it produces a doubled path and a 404 that reads like the registry
            // is down, so reject it here where the remedy is obvious.
            let trimmed = self.url.trim_end_matches('/');
            if trimmed.ends_with("/apis/registry/v3") || trimmed.contains("/apis/ccompat/") {
                return Err(format!(
                    "registry.url '{}' already carries an API path, but flavor = \"apicurio\" \
                     expects the server root and appends /apis/registry/v3 itself. Use the \
                     server root, or set flavor = \"confluent\" to drive Apicurio through its \
                     Confluent-compatible API at /apis/ccompat/v7.",
                    self.url
                ));
            }
        }
        if self.retry.enabled && self.retry.max_backoff_ms < self.retry.base_backoff_ms {
            return Err(format!(
                "registry.retry.max_backoff_ms ({}) must be >= base_backoff_ms ({})",
                self.retry.max_backoff_ms, self.retry.base_backoff_ms
            ));
        }
        for (i, reference) in self.references.iter().enumerate() {
            if reference.name.trim().is_empty() || reference.subject.trim().is_empty() {
                return Err(format!(
                    "registry.references[{i}]: both `name` and `subject` are required"
                ));
            }
        }
        Ok(())
    }

    fn validate_credentials(&self) -> Result<(), String> {
        if self.username.is_some() != self.password.is_some() {
            return Err(
                "registry.username and registry.password are set together or not at all"
                    .to_string(),
            );
        }
        let declared: Vec<&str> = [
            (self.username.is_some(), "username/password"),
            (self.token.is_some(), "token"),
            (self.oidc.is_some(), "[oidc]"),
        ]
        .into_iter()
        .filter_map(|(set, name)| set.then_some(name))
        .collect();
        if declared.len() > 1 {
            return Err(format!(
                "registry declares more than one credential ({}); pick one",
                declared.join(", ")
            ));
        }
        if let Some(oidc) = &self.oidc {
            oidc.validate("registry.oidc")?;
            // The registry client sends a renewable token only over TLS, loopback included.
            if !self.url.trim().starts_with("https://") {
                return Err(format!(
                    "registry.url '{}' must use https:// with [oidc]: the bearer token would \
                     otherwise cross the wire unencrypted",
                    self.url
                ));
            }
        }
        for (key, value) in [
            ("logical_cluster", &self.logical_cluster),
            ("identity_pool", &self.identity_pool),
        ] {
            let Some(id) = value else { continue };
            if self.oidc.is_none() {
                return Err(format!(
                    "registry.{key} routes an [oidc] token in Confluent Cloud; it has no \
                     effect without an [oidc] block"
                ));
            }
            // These become HTTP header values on every request.
            if id.is_empty()
                || id.len() > 256
                || !id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
            {
                return Err(format!(
                    "registry.{key} must be 1-256 characters of [A-Za-z0-9._-]"
                ));
            }
        }
        if let Some(path) = &self.ca_cert_file
            && !path.is_file()
        {
            return Err(format!(
                "registry.ca_cert_file '{}' does not exist or is not a file",
                path.display()
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base() -> ConfluentRegistryConfig {
        ConfluentRegistryConfig {
            url: "https://sr.example.com".to_string(),
            flavor: RegistryFlavor::Confluent,
            username: None,
            password: None,
            token: None,
            oidc: None,
            logical_cluster: None,
            identity_pool: None,
            ca_cert_file: None,
            subject_name_strategy: SubjectNameStrategy::TopicName,
            allow_insecure: false,
            request_timeout_ms: 30_000,
            connect_timeout_ms: 0,
            auto_register: true,
            normalize_schemas: false,
            max_cache_entries: 0,
            pool_max_idle_per_host: 0,
            retry: RegistryRetryConfig::default(),
            preflight: true,
            apicurio_id_kind: None,
            references: Vec::new(),
        }
    }

    fn oidc() -> Box<OidcClientConfig> {
        Box::new(OidcClientConfig {
            token_endpoint: "https://idp.example.com/token".to_string(),
            client_id: "rustcdc".to_string(),
            client_secret: SecretString::new("s"),
            scope: None,
            form_parameters: Default::default(),
            request_timeout_ms: 10_000,
            client_auth: Default::default(),
        })
    }

    #[test]
    fn two_credentials_on_one_registry_are_refused() {
        let mut cfg = base();
        cfg.token = Some(SecretString::new("t"));
        cfg.oidc = Some(oidc());
        let err = cfg.validate().expect_err("must reject");
        assert!(
            err.contains("more than one credential (token, [oidc])"),
            "{err}"
        );

        let mut cfg = base();
        cfg.username = Some("u".to_string());
        let err = cfg.validate().expect_err("username without password");
        assert!(err.contains("set together"), "{err}");
    }

    #[test]
    fn an_oidc_registry_requires_https() {
        let mut cfg = base();
        cfg.oidc = Some(oidc());
        cfg.validate().expect("https");
        cfg.url = "http://localhost:8081".to_string();
        cfg.allow_insecure = true;
        let err = cfg.validate().expect_err("http, even on loopback");
        assert!(err.contains("must use https:// with [oidc]"), "{err}");
    }

    #[test]
    fn an_http_token_endpoint_is_refused_on_any_host() {
        for endpoint in [
            "http://idp.example.com/token",
            "http://127.0.0.1:8080/token",
        ] {
            let mut cfg = base();
            let mut client = oidc();
            client.token_endpoint = endpoint.to_string();
            cfg.oidc = Some(client);
            let err = cfg.validate().expect_err(endpoint);
            assert!(err.contains("registry.oidc.token_endpoint"), "{err}");
        }
    }

    #[test]
    fn a_routing_identifier_outside_the_allowlist_is_refused() {
        let mut cfg = base();
        cfg.oidc = Some(oidc());
        cfg.identity_pool = Some("pool-abc".to_string());
        cfg.logical_cluster = Some("lsrc-123".to_string());
        cfg.validate().expect("valid ids");
        cfg.identity_pool = Some("pool\r\nX-Injected: 1".to_string());
        let err = cfg.validate().expect_err("CR LF");
        assert!(err.contains("registry.identity_pool must be"), "{err}");

        let mut cfg = base();
        cfg.logical_cluster = Some("lsrc-123".to_string());
        let err = cfg.validate().expect_err("without oidc");
        assert!(err.contains("without an [oidc] block"), "{err}");
    }

    /// Through the Confluent-compatible API the registry picks the id kind; a setting that
    /// cannot take effect is refused rather than ignored.
    #[test]
    fn apicurio_id_kind_only_with_the_apicurio_flavor() {
        let mut cfg = base();
        cfg.apicurio_id_kind = Some(ApicurioIdKindConfig::GlobalId);
        let err = cfg.validate().expect_err("confluent flavor");
        assert!(
            err.contains("registry.apicurio_id_kind"),
            "unexpected: {err}"
        );
        cfg.flavor = RegistryFlavor::Apicurio;
        cfg.validate().expect("apicurio flavor");
    }

    /// The Apicurio native client appends its own API path; a URL that already
    /// carries one produces a 404 that looks like an outage.
    #[test]
    fn rejects_apicurio_url_with_api_path() {
        let mut cfg = base();
        cfg.flavor = RegistryFlavor::Apicurio;
        cfg.url = "https://apicurio.example.com/apis/registry/v3".to_string();
        let err = cfg.validate().expect_err("must reject");
        assert!(err.contains("server root"), "unexpected: {err}");
    }

    #[test]
    fn accepts_ccompat_path_for_confluent_flavor() {
        let mut cfg = base();
        cfg.url = "https://apicurio.example.com/apis/ccompat/v7".to_string();
        cfg.validate().expect("ccompat is a valid confluent URL");
    }

    #[test]
    fn rejects_inverted_backoff_bounds() {
        let mut cfg = base();
        cfg.retry.base_backoff_ms = 5_000;
        cfg.retry.max_backoff_ms = 100;
        let err = cfg.validate().expect_err("must reject");
        assert!(err.contains("max_backoff_ms"), "unexpected: {err}");
    }
}
