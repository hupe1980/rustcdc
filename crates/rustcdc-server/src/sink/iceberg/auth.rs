//! OAuth2 client credentials for the REST catalog, renewed before the token expires.
//! The exchange itself is [`crate::oauth`], shared with the schema registry; this module
//! owns the catalog's transport and renewal schedule.
//!
//! `iceberg-catalog-rest` 0.11 exchanges the credential once and keeps the token for the
//! catalog's lifetime, so a sink outlives its token and every commit after that fails. Remove
//! this module once the crate renews tokens itself (apache/iceberg-rust#3768).

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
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
    value: SecretString,
    renew_at: Instant,
    expires_at: Instant,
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
        let credentials = crate::oauth::ClientCredentials {
            token_endpoint: self.endpoint.clone(),
            client_id: self.client_id.clone(),
            client_secret: self.secret.clone(),
            scope: Some(self.oauth_scope.clone()),
            form_parameters: Default::default(),
        };
        let unavailable = |e: crate::oauth::ExchangeError| {
            Error::new(ErrorKind::Unexpected, format!("iceberg catalog: {e}"))
        };
        let form = credentials.form().map_err(unavailable)?;
        let form: HashMap<&str, &str> =
            form.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        let issued = Instant::now();
        let now = std::time::SystemTime::now();
        let response = self
            .client
            .post_form(&self.endpoint, &Default::default(), &form)
            .await?;
        let lease = crate::oauth::read_response(
            &self.endpoint,
            response.status().as_u16(),
            response.body(),
            now,
        )
        .map_err(unavailable)?;
        let lifetime = lease.lifetime;
        Ok(Token {
            value: lease.value,
            renew_at: issued + lifetime - lifetime / RENEW_WHEN_LEFT,
            expires_at: issued + lifetime,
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
            Some(token) => now >= token.renew_at,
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
                Err(e) if cell.as_ref().is_some_and(|t| now < t.expires_at) => {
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
        let token = cell
            .as_ref()
            .map(|t| t.value.resolve())
            .transpose()
            .map_err(|e| Error::new(ErrorKind::DataInvalid, format!("catalog token: {e}")))?
            .unwrap_or_default();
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_shows_neither_the_secret_nor_a_token() {
        let manager = RenewingAuthManager::new("client:s3cr3t", None, None);
        let rendered = format!("{manager:?}");
        assert!(!rendered.contains("s3cr3t"), "{rendered}");
    }
}
