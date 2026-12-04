//! OAuth2 client credentials for the REST catalog, renewed before the token expires.
//!
//! `iceberg-catalog-rest` 0.11 exchanges the credential once and keeps the token for the
//! catalog's lifetime, so a sink outlives its token and every commit after that fails. Remove
//! this module once the crate renews tokens itself (apache/iceberg-rust#3768).

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use base64::Engine as _;
use iceberg::{Error, ErrorKind, Result};
use iceberg_catalog_rest::{
    AuthManager, AuthSession, HttpClient, HttpRequest, REST_CATALOG_PROP_URI,
};
use rustcdc::SecretString;
use tokio::sync::Mutex;

/// Renew once this fraction of a token's lifetime is left, so a request in flight never
/// carries a token that expires on the way.
const RENEW_WHEN_LEFT: u32 = 5;

pub(super) struct RenewingAuthManager {
    client_id: Option<String>,
    secret: SecretString,
    /// `None`: derived from the catalog URI, which the `/v1/config` handshake may change.
    endpoint_override: Option<String>,
    oauth_scope: String,
    token: Arc<Mutex<Option<Token>>>,
}

impl RenewingAuthManager {
    /// `credential` is `<client_id>:<client_secret>`, or a bare secret.
    pub(super) fn new(
        credential: &str,
        endpoint_override: Option<String>,
        oauth_scope: Option<String>,
    ) -> Self {
        let (client_id, secret) = match credential.split_once(':') {
            Some((id, secret)) => (Some(id.to_string()), secret.to_string()),
            None => (None, credential.to_string()),
        };
        Self {
            client_id,
            secret: SecretString::new(secret),
            endpoint_override,
            oauth_scope: oauth_scope.unwrap_or_else(|| "catalog".to_string()),
            token: Arc::new(Mutex::new(None)),
        }
    }

    fn session(&self, client: &HttpClient, props: &HashMap<String, String>) -> Session {
        let endpoint = self.endpoint_override.clone().unwrap_or_else(|| {
            let uri = props
                .get(REST_CATALOG_PROP_URI)
                .map(String::as_str)
                .unwrap_or_default();
            format!("{}/v1/oauth/tokens", uri.trim_end_matches('/'))
        });
        Session {
            // The exchange must not authenticate with the session it is renewing.
            client: client.without_auth_session(),
            endpoint,
            client_id: self.client_id.clone(),
            secret: self.secret.clone(),
            oauth_scope: self.oauth_scope.clone(),
            token: Arc::clone(&self.token),
        }
    }
}

impl fmt::Debug for RenewingAuthManager {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RenewingAuthManager")
            .field("token_endpoint", &self.endpoint_override)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl AuthManager for RenewingAuthManager {
    async fn init_session(
        &self,
        client: &HttpClient,
        props: &HashMap<String, String>,
    ) -> Result<Box<dyn AuthSession>> {
        Ok(Box::new(self.session(client, props)))
    }

    async fn catalog_session(
        &self,
        client: &HttpClient,
        props: &HashMap<String, String>,
    ) -> Result<Arc<dyn AuthSession>> {
        Ok(Arc::new(self.session(client, props)))
    }
}

struct Token {
    value: String,
    /// `None`: the endpoint gave no lifetime, so the token is kept until the process ends.
    renew_at: Option<Instant>,
    expires_at: Option<Instant>,
}

struct Session {
    client: HttpClient,
    endpoint: String,
    client_id: Option<String>,
    secret: SecretString,
    oauth_scope: String,
    token: Arc<Mutex<Option<Token>>>,
}

impl fmt::Debug for Session {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Session")
            .field("token_endpoint", &self.endpoint)
            .finish_non_exhaustive()
    }
}

impl Session {
    async fn exchange(&self) -> Result<Token> {
        // Resolved per exchange, so a secret rotated in its provider is picked up at renewal.
        let secret = self.secret.resolve().map_err(|e| {
            Error::new(
                ErrorKind::DataInvalid,
                format!("catalog credential could not be resolved: {e}"),
            )
        })?;
        let mut form = HashMap::from([
            ("grant_type", "client_credentials"),
            ("client_secret", secret.as_str()),
            ("scope", self.oauth_scope.as_str()),
        ]);
        if let Some(id) = &self.client_id {
            form.insert("client_id", id);
        }
        let issued = Instant::now();
        let response = self
            .client
            .post_form(&self.endpoint, &Default::default(), &form)
            .await?;
        let body: serde_json::Value =
            serde_json::from_slice(response.body()).unwrap_or(serde_json::Value::Null);
        if !response.status().is_success() {
            // The OAuth error code and description only: the body may echo the request.
            let code = body["error"].as_str().unwrap_or("unknown");
            let description = body["error_description"].as_str().unwrap_or("");
            return Err(Error::new(
                ErrorKind::Unexpected,
                format!(
                    "token endpoint {} refused the catalog credential: {} {code} {description}",
                    self.endpoint,
                    response.status()
                ),
            ));
        }
        let value = body["access_token"]
            .as_str()
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::Unexpected,
                    format!(
                        "token endpoint {} answered without an access_token",
                        self.endpoint
                    ),
                )
            })?
            .to_string();
        let lifetime = body["expires_in"]
            .as_u64()
            .map(Duration::from_secs)
            .or_else(|| jwt_lifetime(&value, std::time::SystemTime::now()));
        Ok(Token {
            renew_at: lifetime.map(|l| issued + l - l / RENEW_WHEN_LEFT),
            expires_at: lifetime.map(|l| issued + l),
            value,
        })
    }
}

#[async_trait]
impl AuthSession for Session {
    async fn authenticate(&self, request: &mut HttpRequest) -> Result<()> {
        // Held across the exchange, so concurrent requests wait for one renewal.
        let mut cell = self.token.lock().await;
        let now = Instant::now();
        let due = match &*cell {
            None => true,
            Some(token) => token.renew_at.is_some_and(|at| now >= at),
        };
        if due {
            match self.exchange().await {
                Ok(token) => {
                    tracing::debug!(
                        metric = "rustcdc_iceberg_token_renewal",
                        outcome = "success",
                        catalog_token_endpoint = %self.endpoint,
                        "iceberg catalog token obtained"
                    );
                    *cell = Some(token);
                }
                // A token still inside its lifetime keeps working while the endpoint is down.
                Err(e)
                    if cell
                        .as_ref()
                        .is_some_and(|t| t.expires_at.is_some_and(|at| now < at)) =>
                {
                    tracing::warn!(
                        metric = "rustcdc_iceberg_token_renewal",
                        outcome = "failure",
                        catalog_token_endpoint = %self.endpoint,
                        error = %e,
                        "iceberg catalog token renewal failed; using the current token until it expires"
                    );
                }
                Err(e) => return Err(e),
            }
        }
        let token = cell.as_ref().map(|t| t.value.as_str()).unwrap_or_default();
        let mut value: reqwest::header::HeaderValue =
            format!("Bearer {token}").parse().map_err(|_| {
                Error::new(
                    ErrorKind::DataInvalid,
                    "catalog token is not a header value",
                )
            })?;
        value.set_sensitive(true);
        request
            .headers_mut()
            .insert(reqwest::header::AUTHORIZATION, value);
        Ok(())
    }
}

/// The time left before a JWT's `exp`, for a token endpoint that sends no `expires_in`.
/// Read only for scheduling: the catalog, not this, decides whether the token is valid.
fn jwt_lifetime(token: &str, now: std::time::SystemTime) -> Option<Duration> {
    let payload = token.split('.').nth(1)?;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload.trim_end_matches('='))
        .ok()?;
    let exp = serde_json::from_slice::<serde_json::Value>(&bytes).ok()?["exp"].as_u64()?;
    let now = now.duration_since(std::time::UNIX_EPOCH).ok()?.as_secs();
    Some(Duration::from_secs(exp.saturating_sub(now)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_jwt_without_expires_in_is_renewed_by_its_exp() {
        let now = std::time::UNIX_EPOCH + Duration::from_secs(1_000);
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(r#"{"exp":4600}"#);
        let token = format!("eyJhbGciOiJub25lIn0.{payload}.sig");
        assert_eq!(jwt_lifetime(&token, now), Some(Duration::from_secs(3_600)));
        assert_eq!(jwt_lifetime("opaque-token", now), None);
    }

    #[test]
    fn debug_shows_neither_the_secret_nor_a_token() {
        let manager = RenewingAuthManager::new("client:s3cr3t", None, None);
        let rendered = format!("{manager:?}");
        assert!(!rendered.contains("s3cr3t"), "{rendered}");
    }
}
