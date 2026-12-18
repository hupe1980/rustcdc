//! The OIDC `client_credentials` client, one configuration type wherever the server takes
//! one: Kafka's SASL/OAUTHBEARER (`sink.kafka.security.sasl.oidc`) and a schema registry
//! (`registries.<name>.oidc`). [`crate::oauth::token_provider`] turns it into the client.

use rustcdc::SecretString;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// An OAuth 2 `client_credentials` client of an identity provider.
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[derive(Debug, Deserialize, Serialize, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct OidcClientConfig {
    /// The provider's token endpoint, e.g. `https://idp.example.com/oauth2/v1/token`.
    pub token_endpoint: String,

    /// OAuth client id.
    pub client_id: String,

    /// OAuth client secret. A secret reference: `{ env = "…" }` or `{ file = "…" }`.
    pub client_secret: SecretString,

    /// Requested scope, if the provider requires one.
    #[serde(default)]
    pub scope: Option<String>,

    /// Extra form parameters sent with the token request (e.g. `audience`).
    #[serde(default)]
    pub form_parameters: BTreeMap<String, String>,

    /// Request timeout for the token endpoint, in milliseconds.
    #[serde(default = "default_oidc_timeout_ms")]
    pub request_timeout_ms: u64,

    /// How the client authenticates to the token endpoint: `basic` (HTTP Basic, which every
    /// provider must accept) or `post` (`client_id` and `client_secret` in the form, the
    /// default of some providers, Auth0 among them).
    #[serde(default)]
    pub client_auth: OidcClientAuth,
}

/// `client_secret_basic` or `client_secret_post` (RFC 6749 §2.3.1).
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[derive(Debug, Deserialize, Serialize, Clone, Copy, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum OidcClientAuth {
    #[default]
    Basic,
    Post,
}

fn default_oidc_timeout_ms() -> u64 {
    10_000
}

impl OidcClientConfig {
    /// `path` is where the block sits in the file, for the messages.
    pub fn validate(&self, path: &str) -> Result<(), String> {
        let endpoint = self.token_endpoint.trim();
        if endpoint.is_empty() {
            return Err(format!("{path}.token_endpoint must not be empty"));
        }
        // No loopback exception: the token endpoint is a real identity provider, and both
        // the client secret and the issued token cross it.
        if !endpoint.starts_with("https://") {
            return Err(format!(
                "{path}.token_endpoint '{endpoint}' must use https://; the client secret and \
                 the issued token would otherwise cross the wire unencrypted"
            ));
        }
        if self.client_id.trim().is_empty() {
            return Err(format!("{path}.client_id must not be empty"));
        }
        if self.request_timeout_ms == 0 {
            return Err(format!("{path}.request_timeout_ms must be > 0"));
        }
        if let Some(key) = self.form_parameters.keys().find(|key| reserved(key)) {
            return Err(format!(
                "{path}.form_parameters.{key} is set by the client itself: use client_id, \
                 client_secret or scope"
            ));
        }
        Ok(())
    }
}

/// Whether krafka's client sets this form field itself and refuses it as a parameter. Asked
/// of krafka rather than listed here, so the load-time check cannot drift from the client.
fn reserved(key: &str) -> bool {
    use krafka::auth::oidc::{ClientCredentials, OidcTokenProvider};
    OidcTokenProvider::builder("https://localhost/token")
        .credentials(ClientCredentials::secret("client", "secret".to_string()))
        .form_parameter(key, "value")
        .build()
        .is_err()
}
