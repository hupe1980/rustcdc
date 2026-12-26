//! Admin API authentication: one read token and one write token.
//!
//! Everything that answers "is this caller permitted?" is in this file. The tokens are read
//! once, at startup; changing one takes a restart.

use axum::http::{HeaderMap, StatusCode, header::AUTHORIZATION, header::RETRY_AFTER};
use axum::response::{IntoResponse, Response};
use sha2::{Digest, Sha256};

use crate::config::schema::AdminConfig;
use crate::error::AppError;
use rustcdc::SecretString;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AdminScope {
    Read,
    Write,
}

#[derive(Debug)]
struct AuthToken {
    /// What the audit trail calls the holder.
    id: &'static str,
    sha256: [u8; 32],
}

#[derive(Debug)]
pub(super) struct AuthState {
    read: Option<AuthToken>,
    write: Option<AuthToken>,
}

/// A configured token. The loader has already refused an empty one.
fn load_token(
    token: Option<&SecretString>,
    id: &'static str,
    key: &str,
) -> Result<Option<AuthToken>, AppError> {
    token
        .map(|token| {
            let value = token
                .resolve()
                .map_err(|error| AppError::Other(format!("{key}: {error}")))?;
            Ok(AuthToken {
                id,
                sha256: Sha256::digest(value.as_bytes()).into(),
            })
        })
        .transpose()
}

impl AuthState {
    pub(super) fn from_config(config: &AdminConfig) -> Result<Self, AppError> {
        Ok(Self {
            read: load_token(
                config.read_token.as_ref(),
                "read-config",
                "admin.read_token",
            )?,
            write: load_token(
                config.write_token.as_ref(),
                "write-config",
                "admin.write_token",
            )?,
        })
    }

    /// The id of the token that permits `scope`, or `None`. Without a configured token nobody
    /// is permitted.
    pub(super) fn authorize(&self, headers: &HeaderMap, scope: AdminScope) -> Option<&'static str> {
        let required = match scope {
            AdminScope::Read => &self.read,
            AdminScope::Write => &self.write,
        };
        let reason = match (required, bearer_token(headers)) {
            (None, _) => "no token is configured for this scope",
            (_, None) => "no bearer token in the request",
            (Some(required), Some(presented)) => {
                if constant_time_eq(
                    &required.sha256,
                    &Sha256::digest(presented.as_bytes()).into(),
                ) {
                    return Some(required.id);
                }
                "unknown token"
            }
        };
        tracing::warn!(
            target: "rustcdc_audit",
            action = "admin_auth_denied",
            ?scope,
            reason,
            "admin auth denied"
        );
        None
    }
}

fn constant_time_eq(left: &[u8; 32], right: &[u8; 32]) -> bool {
    left.iter()
        .zip(right)
        .fold(0, |diff, (a, b)| diff | (a ^ b))
        == 0
}

fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(AUTHORIZATION)?
        .to_str()
        .ok()?
        .strip_prefix("Bearer ")
}

pub(super) fn unauthorized_response() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        [(axum::http::header::WWW_AUTHENTICATE, "Bearer")],
        "unauthorized",
    )
        .into_response()
}

pub(super) fn rate_limited_response(endpoint: &str) -> Response {
    tracing::warn!(endpoint, "admin API request rate limited");
    (
        StatusCode::TOO_MANY_REQUESTS,
        [(RETRY_AFTER, "1")],
        "too many requests",
    )
        .into_response()
}
