//! What the signal channels guarantee about the record they leave, whatever the caller sent.

use std::net::SocketAddr;

use axum::http::{HeaderMap, HeaderValue, StatusCode, header::AUTHORIZATION};
use axum::{
    Json,
    extract::{ConnectInfo, State},
};

use super::AdminState;
use super::signals::{
    SignalActionRequest, SignalActionType, collect_control_notifications,
    notification_to_cloudevent, signal_action,
};
use super::tests::{configure_test_read_write_tokens, sample_config};

async fn log_marker(admin: &AdminState, id: &str, data: serde_json::Value, message: &str) {
    let mut headers = HeaderMap::new();
    headers.insert(
        AUTHORIZATION,
        HeaderValue::from_static("Bearer write-secret"),
    );
    let response = signal_action(
        State(admin.clone()),
        ConnectInfo(SocketAddr::from(([127, 0, 0, 1], 9010))),
        headers,
        Json(SignalActionRequest {
            signal_id: Some(id.to_string()),
            correlation_id: None,
            action_type: SignalActionType::LogMarker,
            tables: None,
            conditions: None,
            message: Some(message.to_string()),
            additional_data: Some(data),
        }),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
}

/// The lifecycle is read back from the audit detail, so cutting that JSON to its byte budget
/// must not make the signal vanish from `/notifications`.
#[tokio::test]
async fn an_oversized_signal_keeps_its_notifications() {
    let admin = AdminState::new(&sample_config())
        .await
        .expect("admin state");
    configure_test_read_write_tokens(&admin);
    log_marker(
        &admin,
        "big-data",
        serde_json::json!({ "note": "\"".repeat(5_000) }),
        "marker",
    )
    .await;
    log_marker(
        &admin,
        "big-message",
        serde_json::Value::Null,
        &"\"世".repeat(3_000),
    )
    .await;

    let data = admin.data.read().await;
    let seen: Vec<_> = collect_control_notifications(&data)
        .into_iter()
        .map(|n| (n.signal_id, n.state))
        .collect();
    for id in ["big-data", "big-message"] {
        for state in ["STARTED", "COMPLETED"] {
            assert!(
                seen.contains(&(id.to_string(), state.to_string())),
                "{id} {state} missing: {seen:?}"
            );
        }
    }
}

/// CloudEvents consumers deduplicate on `source` + `id`, so a restart must not reuse ids.
#[tokio::test]
async fn cloudevent_ids_are_not_reused_after_a_restart() {
    let mut ids = std::collections::BTreeSet::new();
    let mut total = 0;
    for _ in 0..2 {
        let admin = AdminState::new(&sample_config())
            .await
            .expect("admin state");
        configure_test_read_write_tokens(&admin);
        log_marker(&admin, "marker", serde_json::Value::Null, "deploy").await;
        let data = admin.data.read().await;
        for notification in collect_control_notifications(&data) {
            total += 1;
            ids.insert(notification_to_cloudevent(&notification)["id"].to_string());
        }
    }
    assert_eq!(total, 4);
    assert_eq!(ids.len(), total, "{ids:?}");
}

/// The sequence starts at 1 in every process. A client resuming with an id from before a
/// restart must still get what the new process raised.
#[tokio::test]
async fn a_stream_resumed_across_a_restart_gets_the_new_notifications() {
    use super::tests::{open_notification_stream, read_sse_frames};

    let admin = AdminState::new(&sample_config())
        .await
        .expect("admin state");
    configure_test_read_write_tokens(&admin);
    log_marker(&admin, "after-restart", serde_json::Value::Null, "deploy").await;
    for id in ["1700000000000000-417", "417"] {
        let stream = open_notification_stream(&admin, Some(id)).await;
        let body = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            read_sse_frames(stream, 1),
        )
        .await
        .expect("the backlog is delivered");
        assert!(body.contains("after-restart"), "{id}: {body}");
    }
}

/// One size limit for a signal, whichever channel carries it.
#[tokio::test]
async fn an_http_signal_over_the_ingress_limit_is_refused() {
    use tower::ServiceExt as _;

    let admin = AdminState::new(&sample_config())
        .await
        .expect("admin state");
    configure_test_read_write_tokens(&admin);
    let post = |message_bytes: usize| {
        let mut request = axum::http::Request::post("/signals")
            .header("authorization", "Bearer write-secret")
            .header("content-type", "application/json")
            .body(axum::body::Body::from(format!(
                r#"{{"action_type":"log_marker","message":"{}"}}"#,
                "x".repeat(message_bytes)
            )))
            .expect("request");
        request
            .extensions_mut()
            .insert(ConnectInfo(SocketAddr::from(([127, 0, 0, 1], 9010))));
        super::router(admin.clone(), false).oneshot(request)
    };
    assert_eq!(post(1_000).await.unwrap().status(), StatusCode::OK);
    assert_eq!(
        post(super::SIGNAL_INGRESS_MAX_LINE_BYTES)
            .await
            .unwrap()
            .status(),
        StatusCode::PAYLOAD_TOO_LARGE
    );
}

/// Ids are echoed into every record of the signal, so one that cannot fit is refused.
#[test]
fn an_unusable_signal_id_is_refused() {
    for id in ["x".repeat(257), "a\nb".to_string()] {
        let error = super::signals::validate_signal_ids(Some(&id), None).expect_err("refused");
        assert!(error.contains("signal_id"), "{error}");
        assert!(super::signals::validate_signal_ids(None, Some(&id)).is_err());
        assert_eq!(super::signals::normalize_traceparent(Some(&id)), None);
    }
    // The longest ids that are accepted still leave a readable record.
    let id = "\"".repeat(256);
    let detail = super::signals::bounded_lifecycle_detail(serde_json::json!({
        "signal_id": id, "correlation_id": id, "traceparent": id,
        "action_type": "execute_snapshot", "state": "ABORTED",
        "message": "\u{1}".repeat(5_000),
        "additional_data": { "tables": vec!["public.orders"; 500], "error": "\u{1}".repeat(900) },
    }));
    assert!(
        detail.len() <= super::AUDIT_DETAIL_MAX_BYTES,
        "{}",
        detail.len()
    );
    let detail: serde_json::Value = serde_json::from_str(&detail).expect("still JSON");
    assert_eq!(detail["state"], "ABORTED");
    assert_eq!(detail["additional_data"]["truncated"], true);
}
