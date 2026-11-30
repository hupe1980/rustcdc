//! The admin API's timestamps, pinned as strings through the handlers that emit them.
//!
//! `super::` resolves to `admin`, as in the sibling test files.

use std::net::SocketAddr;

use axum::{
    body::to_bytes,
    extract::{ConnectInfo, State},
    http::{HeaderMap, HeaderValue, StatusCode, header::AUTHORIZATION},
};
use jiff::{SignedDuration, Timestamp};

use super::tests::{configure_test_read_write_tokens, sample_config};
use super::{
    AdminState, AuditTrailEntry, notifications_authed, notifications_cloudevents_authed,
    status_authed,
};

/// The admin API's timestamps are wire format: dashboards and the audit-log verifier parse
/// them. Fraction digits come in groups of three (`.120`, never `.12`), the JSON fields end
/// in `Z`, and CloudEvents `time` carries `+00:00`. Pinned against fixed instants, through
/// the handlers an operator calls.
#[tokio::test]
async fn admin_timestamps_keep_their_wire_format() {
    let cfg = sample_config();
    let admin = AdminState::new(&cfg).await.expect("admin state");
    configure_test_read_write_tokens(&admin);

    let started_at: Timestamp = "2026-11-30T12:24:56.12Z".parse().expect("started_at");
    {
        let mut data = admin.data.write().await;
        data.started_at = started_at;
        data.first_ready_at = Some(started_at + SignedDuration::from_millis(880));
        data.last_batch_at = None;
        data.audit_entries_total = 1;
        data.audit_recent_entries = vec![AuditTrailEntry {
            sequence: 1,
            at: "2026-11-30T12:25:00.1234Z".parse().expect("at"),
            action: "signal_log_marker_started".to_string(),
            result: "accepted".to_string(),
            detail: serde_json::json!({
                "signal_id": "sig-wire-1",
                "correlation_id": "corr-wire-1",
                "action_type": "log_marker",
                "state": "STARTED"
            })
            .to_string(),
            actor_source_ip: None,
            actor_token_id: None,
            prev_hash_hex: "genesis".to_string(),
            entry_hash_hex: "hash-1".to_string(),
            ed25519_signature_hex: None,
        }];
    }

    let read_headers = || {
        let mut headers = HeaderMap::new();
        headers.insert(
            AUTHORIZATION,
            HeaderValue::from_static("Bearer read-secret"),
        );
        headers
    };
    let peer = || ConnectInfo(SocketAddr::from(([127, 0, 0, 1], 8090)));
    let body_json = |response: axum::response::Response| async move {
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body");
        serde_json::from_slice::<serde_json::Value>(&body).expect("json body")
    };

    let status = body_json(status_authed(State(admin.clone()), peer(), read_headers()).await).await;
    assert_eq!(status["started_at"], "2026-11-30T12:24:56.120Z");
    assert_eq!(status["first_ready_at"], "2026-11-30T12:24:57Z");
    assert_eq!(status["last_batch_at"], serde_json::Value::Null);
    assert_eq!(
        status["audit"]["recent_entries"][0]["at"],
        "2026-11-30T12:25:00.123400Z"
    );

    let notifications =
        body_json(notifications_authed(State(admin.clone()), peer(), read_headers()).await).await;
    assert_eq!(
        notifications["notifications"][0]["at"],
        "2026-11-30T12:25:00.123400Z"
    );

    let cloudevents =
        body_json(notifications_cloudevents_authed(State(admin), peer(), read_headers()).await)
            .await;
    assert_eq!(
        cloudevents["events"][0]["time"],
        "2026-11-30T12:25:00.123400+00:00"
    );
}
