//! The OAuth 2 `client_credentials` exchange (RFC 6749 §4.4).
//!
//! Kafka and a schema registry share one `[oidc]` block and one client,
//! [`token_provider`], which krafka implements. The Iceberg REST catalog's exchange is its
//! own spec's (form post, scope `catalog`, often to the catalog itself) and runs over the
//! catalog's HTTP client; this module owns its request form and how its response is read.

use std::collections::BTreeMap;
use std::fmt;
use std::time::{Duration, SystemTime};

use base64::Engine as _;
use rustcdc::SecretString;

/// A token with no `expires_in` and no readable JWT `exp` is used this long, then fetched
/// again. Keeping it for the life of the process is how a sink outlives its token.
pub(crate) const UNKNOWN_LIFETIME_LEASE: Duration = Duration::from_secs(300);

/// What a `client_credentials` request sends.
#[derive(Clone)]
pub(crate) struct ClientCredentials {
    pub(crate) token_endpoint: String,
    /// `None` sends no `client_id`: the Iceberg catalog accepts a bare secret.
    pub(crate) client_id: Option<String>,
    pub(crate) client_secret: SecretString,
    pub(crate) scope: Option<String>,
    pub(crate) form_parameters: BTreeMap<String, String>,
}

impl fmt::Debug for ClientCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientCredentials")
            .field("token_endpoint", &self.token_endpoint)
            .field("client_id", &self.client_id)
            .finish_non_exhaustive()
    }
}

impl ClientCredentials {
    /// The form body. The secret is resolved per call, so a callback-backed secret is read
    /// again at each renewal.
    pub(crate) fn form(&self) -> Result<Vec<(String, String)>, ExchangeError> {
        let secret = self
            .client_secret
            .resolve()
            .map_err(|e| ExchangeError::Secret {
                endpoint: self.token_endpoint.clone(),
                reason: e.to_string(),
            })?;
        let mut form = vec![
            ("grant_type".to_string(), "client_credentials".to_string()),
            ("client_secret".to_string(), secret),
        ];
        if let Some(id) = &self.client_id {
            form.push(("client_id".to_string(), id.clone()));
        }
        if let Some(scope) = &self.scope {
            form.push(("scope".to_string(), scope.clone()));
        }
        form.extend(
            self.form_parameters
                .iter()
                .map(|(k, v)| (k.clone(), v.clone())),
        );
        Ok(form)
    }
}

/// An access token and how long it is good for, counted from when the request was sent.
pub(crate) struct Lease {
    pub(crate) value: SecretString,
    pub(crate) lifetime: Duration,
}

impl fmt::Debug for Lease {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Lease")
            .field("lifetime", &self.lifetime)
            .finish_non_exhaustive()
    }
}

/// Why an exchange failed. `Display` names the endpoint and, for a refusal, only the OAuth
/// `error` and `error_description` fields: a response body may echo the request, and the
/// request carries the secret.
#[derive(Debug)]
pub(crate) enum ExchangeError {
    Secret {
        endpoint: String,
        reason: String,
    },
    Refused {
        endpoint: String,
        status: u16,
        code: String,
        description: String,
    },
    Malformed {
        endpoint: String,
        what: &'static str,
    },
}

impl fmt::Display for ExchangeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Secret { endpoint, reason } => write!(
                f,
                "client secret for token endpoint {endpoint} could not be resolved: {reason}"
            ),
            Self::Refused {
                endpoint,
                status,
                code,
                description,
            } => {
                write!(
                    f,
                    "token endpoint {endpoint} refused the credential: HTTP {status} {code}"
                )?;
                if !description.is_empty() {
                    write!(f, ": {description}")?;
                }
                Ok(())
            }
            Self::Malformed { endpoint, what } => {
                write!(f, "token endpoint {endpoint} answered {what}")
            }
        }
    }
}

impl std::error::Error for ExchangeError {}

/// Read a token endpoint's answer. Lifetime: `expires_in` (a number, or a number in a
/// string, which some providers send), else the JWT's `exp`, else [`UNKNOWN_LIFETIME_LEASE`].
pub(crate) fn read_response(
    endpoint: &str,
    status: u16,
    body: &[u8],
    now: SystemTime,
) -> Result<Lease, ExchangeError> {
    let json: serde_json::Value = serde_json::from_slice(body).unwrap_or(serde_json::Value::Null);
    if !(200..300).contains(&status) {
        // Bounded and free-text only by the provider's own fields; never the raw body.
        let field = |name: &str| {
            json[name]
                .as_str()
                .map(|s| crate::text::truncate_utf8(s, 200, "…").into_owned())
                .unwrap_or_default()
        };
        return Err(ExchangeError::Refused {
            endpoint: endpoint.to_string(),
            status,
            code: Some(field("error"))
                .filter(|c| !c.is_empty())
                .unwrap_or_else(|| "unknown".to_string()),
            description: field("error_description"),
        });
    }
    let malformed = |what| ExchangeError::Malformed {
        endpoint: endpoint.to_string(),
        what,
    };
    let value = json["access_token"]
        .as_str()
        .filter(|t| !t.is_empty())
        .ok_or_else(|| malformed("without an access_token"))?
        .to_string();
    let expires_in = match &json["expires_in"] {
        serde_json::Value::Null => None,
        serde_json::Value::Number(n) => Some(
            n.as_i64()
                .ok_or_else(|| malformed("a non-integer expires_in"))?,
        ),
        serde_json::Value::String(s) => Some(
            s.trim()
                .parse::<i64>()
                .map_err(|_| malformed("a non-integer expires_in"))?,
        ),
        _ => return Err(malformed("a non-integer expires_in")),
    };
    let lifetime = match expires_in {
        // Zero or negative is a broken answer, not "no expiry": treating it as unknown
        // would keep an already-expired token for a whole lease.
        Some(seconds) if seconds <= 0 => return Err(malformed("a non-positive expires_in")),
        Some(seconds) => Duration::from_secs(seconds.unsigned_abs()),
        None => jwt_lifetime(&value, now).unwrap_or(UNKNOWN_LIFETIME_LEASE),
    };
    Ok(Lease {
        value: SecretString::new(value),
        lifetime,
    })
}

/// The time left before a JWT's `exp`. Read only to schedule renewal: the resource server,
/// not this, decides whether the token is valid, so the signature is not checked.
fn jwt_lifetime(token: &str, now: SystemTime) -> Option<Duration> {
    let payload = token.split('.').nth(1)?;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload.trim_end_matches('='))
        .ok()?;
    let exp = serde_json::from_slice::<serde_json::Value>(&bytes).ok()?["exp"].as_u64()?;
    let now = now.duration_since(SystemTime::UNIX_EPOCH).ok()?.as_secs();
    let left = exp.checked_sub(now).filter(|s| *s > 0)?;
    Some(Duration::from_secs(left))
}

/// The identity-provider client for Kafka's SASL/OAUTHBEARER and a schema registry, so one
/// `[oidc]` block behaves the same wherever it sits. krafka performs the exchange.
///
/// `ca_pem` is trusted together with the platform's roots; without it, the bundled WebPKI
/// roots are. `sasl_extensions` are Kafka's and never reach the identity provider.
pub(crate) fn token_provider(
    oidc: &crate::config::oidc::OidcClientConfig,
    path: &str,
    ca_pem: Option<&[u8]>,
    sasl_extensions: &BTreeMap<String, String>,
) -> Result<krafka::auth::oidc::OidcTokenProvider, String> {
    use crate::config::oidc::OidcClientAuth;
    use krafka::auth::oidc::{ClientCredentials, OidcTokenProvider};

    let secret = oidc
        .client_secret
        .resolve()
        .map_err(|e| format!("{path}.client_secret: {e}"))?;
    let mut builder = OidcTokenProvider::builder(oidc.token_endpoint.trim())
        .request_timeout(Duration::from_millis(oidc.request_timeout_ms));
    builder = match oidc.client_auth {
        OidcClientAuth::Basic => {
            builder.credentials(ClientCredentials::secret(oidc.client_id.clone(), secret))
        }
        OidcClientAuth::Post => builder
            .credentials(ClientCredentials::secret_post(secret))
            .client_id(oidc.client_id.clone()),
    };
    if let Some(scope) = &oidc.scope {
        builder = builder.scope(scope.clone());
    }
    for (key, value) in &oidc.form_parameters {
        builder = builder.form_parameter(key.clone(), value.clone());
    }
    for (key, value) in sasl_extensions {
        builder = builder.sasl_extension(key.clone(), value.clone());
    }
    if let Some(pem) = ca_pem {
        builder = builder.ca_cert_pem(pem.to_vec()).native_roots();
    }
    builder.build().map_err(|e| format!("{path}: {e}"))
}

/// The lifetime krafka's token carries, counted from now; a token without one gets the
/// [`UNKNOWN_LIFETIME_LEASE`].
pub(crate) fn remaining_lifetime(token: &krafka::auth::OAuthBearerToken) -> Duration {
    let Some(expires_ms) = token.lifetime_ms() else {
        return UNKNOWN_LIFETIME_LEASE;
    };
    let now_ms = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
    Duration::from_millis(u64::try_from(expires_ms.saturating_sub(now_ms)).unwrap_or(0))
}

#[cfg(test)]
mod tests {
    use super::*;

    const ENDPOINT: &str = "https://idp.example.com/token";
    const NOW: Duration = Duration::from_secs(1_000);

    fn read(status: u16, body: &str) -> Result<Lease, ExchangeError> {
        read_response(
            ENDPOINT,
            status,
            body.as_bytes(),
            SystemTime::UNIX_EPOCH + NOW,
        )
    }

    fn jwt(claims: &str) -> String {
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(claims);
        format!("eyJhbGciOiJub25lIn0.{payload}.sig")
    }

    #[test]
    fn expires_in_sets_the_lifetime() {
        let lease = read(200, r#"{"access_token":"t","expires_in":60}"#).expect("lease");
        assert_eq!(lease.lifetime, Duration::from_secs(60));
        assert_eq!(lease.value.resolve().expect("value"), "t");
    }

    #[test]
    fn a_string_expires_in_is_read() {
        let lease = read(200, r#"{"access_token":"t","expires_in":"3600"}"#).expect("lease");
        assert_eq!(lease.lifetime, Duration::from_secs(3600));
    }

    #[test]
    fn a_jwt_exp_is_the_fallback() {
        let token = jwt(r#"{"exp":4600}"#);
        let lease = read(200, &format!(r#"{{"access_token":"{token}"}}"#)).expect("lease");
        assert_eq!(lease.lifetime, Duration::from_secs(3600));
    }

    #[test]
    fn no_lifetime_is_a_five_minute_lease() {
        let lease = read(200, r#"{"access_token":"opaque"}"#).expect("lease");
        assert_eq!(lease.lifetime, UNKNOWN_LIFETIME_LEASE);
        // An expired JWT is no better than an unreadable one.
        let token = jwt(r#"{"exp":10}"#);
        let lease = read(200, &format!(r#"{{"access_token":"{token}"}}"#)).expect("lease");
        assert_eq!(lease.lifetime, UNKNOWN_LIFETIME_LEASE);
    }

    #[test]
    fn a_non_positive_expires_in_is_refused() {
        for body in [
            r#"{"access_token":"t","expires_in":0}"#,
            r#"{"access_token":"t","expires_in":-5}"#,
            r#"{"access_token":"t","expires_in":"0"}"#,
        ] {
            let error = read(200, body).expect_err(body).to_string();
            assert!(error.contains("non-positive expires_in"), "{body}: {error}");
        }
    }

    #[test]
    fn a_refusal_carries_only_the_oauth_error_fields() {
        let body = r#"{"error":"invalid_client","error_description":"bad secret",
                       "echo":"client_secret=hunter2&grant_type=client_credentials"}"#;
        let error = read(401, body).expect_err("refused").to_string();
        assert!(error.contains(ENDPOINT), "{error}");
        assert!(error.contains("401 invalid_client: bad secret"), "{error}");
        assert!(!error.contains("hunter2"), "the body leaked: {error}");
        let error = read(503, "<html>hunter2</html>")
            .expect_err("refused")
            .to_string();
        assert!(
            error.contains("503 unknown") && !error.contains("hunter2"),
            "{error}"
        );
    }

    #[test]
    fn a_success_without_a_token_is_malformed() {
        let error = read(200, r#"{"token_type":"bearer"}"#).expect_err("no token");
        assert!(
            error.to_string().contains("without an access_token"),
            "{error}"
        );
    }

    #[test]
    fn the_form_carries_the_grant_and_every_parameter() {
        let credentials = ClientCredentials {
            token_endpoint: ENDPOINT.to_string(),
            client_id: Some("rustcdc".to_string()),
            client_secret: SecretString::new("s3cret"),
            scope: Some("registry".to_string()),
            form_parameters: BTreeMap::from([("audience".to_string(), "sr".to_string())]),
        };
        let form = credentials.form().expect("form");
        for pair in [
            ("grant_type", "client_credentials"),
            ("client_secret", "s3cret"),
            ("client_id", "rustcdc"),
            ("scope", "registry"),
            ("audience", "sr"),
        ] {
            assert!(
                form.iter().any(|(k, v)| (k.as_str(), v.as_str()) == pair),
                "missing {pair:?}"
            );
        }
        assert!(!format!("{credentials:?}").contains("s3cret"));
    }
}
