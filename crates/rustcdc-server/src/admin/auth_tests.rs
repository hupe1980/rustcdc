//! Admin API authentication: which token permits what.

use axum::http::{HeaderMap, HeaderValue, header::AUTHORIZATION};

use super::auth::{AdminScope, AuthState};
use super::tests::sample_config;
use super::{AdminProbeAuthMode, AdminState};
use crate::config::schema::AdminConfig;

fn bearer(token: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(
        AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {token}")).expect("header"),
    );
    headers
}

/// Each token opens its own scope and no other, and the audit trail gets the id of the one
/// that was used.
#[test]
fn a_token_permits_its_own_scope_only() {
    let config = sample_config();
    let auth = AuthState::from_config(&config.admin).expect("auth state");
    for (scope, own, id, other) in [
        (
            AdminScope::Read,
            "read-secret",
            "read-config",
            "write-secret",
        ),
        (
            AdminScope::Write,
            "write-secret",
            "write-config",
            "read-secret",
        ),
    ] {
        assert_eq!(auth.authorize(&bearer(own), scope), Some(id));
        assert_eq!(auth.authorize(&bearer(other), scope), None);
        assert_eq!(auth.authorize(&bearer(""), scope), None);
        assert_eq!(auth.authorize(&HeaderMap::new(), scope), None);
    }
}

/// A scope without a configured token is closed, not open.
#[test]
fn a_scope_without_a_token_permits_nobody() {
    let auth = AuthState::from_config(&AdminConfig::default()).expect("auth state");
    for scope in [AdminScope::Read, AdminScope::Write] {
        for headers in [HeaderMap::new(), bearer(""), bearer("anything")] {
            assert_eq!(auth.authorize(&headers, scope), None, "{scope:?}");
        }
    }
}

#[tokio::test]
async fn readyz_needs_the_read_token_unless_the_probe_mode_allows_loopback() {
    let mut config = sample_config();
    for (mode, allowed) in [
        (AdminProbeAuthMode::RequireReadToken, false),
        (AdminProbeAuthMode::AllowUnauthenticatedLoopback, true),
    ] {
        config.admin.probe_auth_mode = mode;
        let admin = AdminState::new(&config).await.expect("admin state");
        assert_eq!(admin.authorize_readyz(&HeaderMap::new()), allowed);
        assert!(admin.authorize_readyz(&bearer("read-secret")));
    }
}
