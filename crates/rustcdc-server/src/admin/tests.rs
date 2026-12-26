//! Tests for the admin API.
//!
//! In their own file because they were the larger half of `admin/mod.rs` — roughly 3 700
//! lines against 3 800 of implementation — and the mixture made the module hard to
//! navigate for either purpose. `super::` still resolves to `admin`, so nothing about how
//! they reach the code under test changed.

use std::net::SocketAddr;
use std::time::Duration;

use axum::{
    Json,
    body::to_bytes,
    extract::{ConnectInfo, State},
    http::{HeaderMap, HeaderValue, StatusCode, header::AUTHORIZATION, header::RETRY_AFTER},
    response::Response,
};
use jiff::{SignedDuration, Timestamp};
use tempfile::tempdir;
use tokio::time::sleep;

use super::{
    AdminAbuseGuard, AdminState, AuditTrailEntry, InstanceState, SignalActionEnvelope,
    SignalActionRequest, SignalActionType, SignalOutcome, collect_control_notifications, healthz,
    notification_to_cloudevent, notifications_authed, notifications_stream_authed, readyz,
    runtime_metrics_prometheus, signal_action, slo_json, slo_prometheus,
};
use crate::admin::rate_limit::EndpointRateLimiter;
use crate::config;
use crate::config::schema::AdminProbeAuthMode;

/// `admin.audit_signing_key` must actually be read, and a value that is not a key is an
/// error rather than unsigned exports.
#[test]
pub(super) fn the_configured_audit_signing_key_is_the_one_that_is_read() {
    let mut admin = crate::config::schema::AdminConfig::default();
    assert!(
        super::load_audit_signing_key(&admin)
            .expect("no key configured")
            .is_none()
    );

    admin.audit_signing_key = Some(rustcdc::SecretString::new(env!(
        "CDC_TEST_AUDIT_SIGNING_KEY_HEX"
    )));
    assert!(
        super::load_audit_signing_key(&admin)
            .expect("a valid key")
            .is_some()
    );

    admin.audit_signing_key = Some(rustcdc::SecretString::new(env!("CDC_TEST_SOURCE_PASSWORD")));
    assert!(super::load_audit_signing_key(&admin).is_err());
}

pub(super) fn sample_config() -> crate::config::AppConfig {
    let dir = tempdir().expect("tempdir");
    let state_dir = dir.path().join("state");
    let notification_log =
        std::env::temp_dir().join(format!("cdc-admin-notifications-{}.jsonl", test_suffix()));
    let config_path = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        format!(
            r#"
api_version = "v1"

[source.postgres]
host = "localhost"
port = 5432
user = "rustcdc_user"
password = {{ env = "CDC_TEST_SOURCE_PASSWORD" }}
database = "mydb"
replication_slot_name = "rustcdc_slot"
publication_name = "rustcdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "stdout"

[state]
dir = "{}"

[admin]
notification_log_file = "{}"
"#,
            state_dir.display(),
            notification_log.display()
        ),
    )
    .expect("write config");

    let mut config = config::load(&config_path).expect("config should load");
    config.admin.read_token = Some(rustcdc::SecretString::new("read-secret"));
    config.admin.write_token = Some(rustcdc::SecretString::new("write-secret"));
    config
}

/// Send a signal the way `POST /signals` does.
pub(super) async fn post_signal(
    admin: &AdminState,
    headers: HeaderMap,
    request: SignalActionRequest,
) -> Response {
    signal_action(
        State(admin.clone()),
        ConnectInfo(SocketAddr::from(([127, 0, 0, 1], 9000))),
        headers,
        Ok(Json(request)),
    )
    .await
}

pub(super) async fn wait_for_signal_state(
    admin: &AdminState,
    signal_id: &str,
    action_type: &str,
    expected_state: &str,
) {
    for _ in 0..100 {
        let data = admin.data.read().await;
        let notifications = collect_control_notifications(&data);
        let observed = notifications
            .iter()
            .filter(|n| n.signal_id == signal_id && n.action_type == action_type)
            .any(|n| n.state == expected_state);
        if observed {
            return;
        }
        drop(data);
        sleep(Duration::from_millis(20)).await;
    }

    panic!("timed out waiting for {signal_id}/{action_type} state {expected_state}");
}

/// Poll a file until it contains at least `expected_lines` non-empty lines,
/// returning them.  Needed because the AuditLogWriter is async (mpsc channel
/// to a tokio task), so writes may lag a few milliseconds behind the API call.
pub(super) async fn wait_for_file_lines(
    path: &std::path::Path,
    expected_lines: usize,
) -> Vec<String> {
    for _ in 0..100 {
        if let Ok(text) = std::fs::read_to_string(path) {
            let lines: Vec<String> = text
                .lines()
                .filter(|l| !l.trim().is_empty())
                .map(String::from)
                .collect();
            if lines.len() >= expected_lines {
                return lines;
            }
        }
        sleep(Duration::from_millis(20)).await;
    }
    panic!(
        "timed out waiting for {expected_lines} lines in {}",
        path.display()
    );
}

pub(super) fn test_suffix() -> String {
    format!(
        "{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    )
}

/// Asserts the property rather than the mechanism: after `shutdown_workers` returns,
/// every worker task has finished. `JoinHandle::is_finished` is the direct observation; a
/// test that merely asserted the method returned would pass against detached workers too.
#[tokio::test]
pub(super) async fn admin_workers_stop_when_asked() {
    let cfg = sample_config();
    let admin = AdminState::new(&cfg).await.expect("admin state");

    let tracked = {
        let handles = admin.workers.handles.lock().expect("worker handles");
        assert!(
            !handles.is_empty(),
            "the admin state must have spawned supervised workers to shut down"
        );
        handles.len()
    };

    // The whole call must complete well inside the per-worker budget; a worker that
    // ignored the watch would sit here for `ADMIN_WORKER_SHUTDOWN_TIMEOUT` each.
    tokio::time::timeout(Duration::from_secs(5), admin.shutdown_workers())
        .await
        .expect("shutdown_workers must not hang");

    assert!(
        admin
            .workers
            .handles
            .lock()
            .expect("worker handles")
            .is_empty(),
        "shutdown must consume the handles it joined ({tracked} were tracked)"
    );

    // Idempotent: shutdown runs on the pipeline's exit path, which is also reached
    // from error paths that may already have run it.
    tokio::time::timeout(Duration::from_secs(1), admin.shutdown_workers())
        .await
        .expect("a second shutdown must be a no-op, not a hang");
}

#[tokio::test]
pub(super) async fn audit_entries_are_persisted_when_admin_audit_log_file_is_configured() {
    let mut cfg = sample_config();
    let dir = tempdir().expect("tempdir");
    let audit_log_path = dir.path().join("admin-audit.jsonl");
    cfg.admin.audit_log_file = Some(audit_log_path.clone());

    let admin = AdminState::new(&cfg).await.expect("admin state");

    admin.set_state(InstanceState::Running).await;
    admin.record_shutdown_request_os_signal().await;

    // AuditLogWriter is async (mpsc → tokio task); poll until both writes land.
    let lines = wait_for_file_lines(&audit_log_path, 2).await;
    assert_eq!(lines.len(), 2, "expected two persisted audit entries");

    let persisted_entries: Vec<AuditTrailEntry> = lines
        .iter()
        .map(|line| serde_json::from_str::<AuditTrailEntry>(line).expect("valid audit entry"))
        .collect();

    assert_eq!(persisted_entries[0].sequence, 1);
    assert_eq!(persisted_entries[1].sequence, 2);
    assert_eq!(persisted_entries[0].action, "admin_state_transition");
    assert_eq!(persisted_entries[1].action, "shutdown_requested");
    assert_eq!(persisted_entries[0].actor_source_ip.as_deref(), None);
    assert_eq!(persisted_entries[0].actor_token_id.as_deref(), None);
    assert_eq!(persisted_entries[1].actor_source_ip.as_deref(), None);
    assert_eq!(persisted_entries[1].actor_token_id.as_deref(), None);
    assert_eq!(
        persisted_entries[1].prev_hash_hex,
        persisted_entries[0].entry_hash_hex
    );
}

#[tokio::test]
pub(super) async fn shutdown_audit_entry_persists_actor_metadata() {
    let mut cfg = sample_config();
    let dir = tempdir().expect("tempdir");
    let audit_log_path = dir.path().join("admin-audit-actor.jsonl");
    cfg.admin.audit_log_file = Some(audit_log_path.clone());

    let admin = AdminState::new(&cfg).await.expect("admin state");
    admin.record_shutdown_request_os_signal().await;

    // AuditLogWriter is async; poll until the write lands.
    let lines = wait_for_file_lines(&audit_log_path, 1).await;
    let entry = serde_json::from_str::<AuditTrailEntry>(&lines[0]).expect("valid audit entry");

    assert_eq!(entry.action, "shutdown_requested");
    assert_eq!(entry.actor_source_ip.as_deref(), None);
    assert_eq!(entry.actor_token_id.as_deref(), None);
}

#[tokio::test]
pub(super) async fn admin_state_new_rejects_audit_log_file_that_points_to_directory() {
    let mut cfg = sample_config();
    let dir = tempdir().expect("tempdir");
    cfg.admin.audit_log_file = Some(dir.path().to_path_buf());

    let err = match AdminState::new(&cfg).await {
        Ok(_) => panic!("directory path must fail as audit log file"),
        Err(err) => err,
    };
    assert!(
        err.to_string()
            .contains("failed to open admin.audit_log_file"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
pub(super) async fn healthz_is_unauthenticated_liveness() {
    let cfg = sample_config();
    let admin = AdminState::new(&cfg).await.expect("admin state");

    let response = healthz(State(admin), HeaderMap::new()).await;
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
pub(super) async fn readyz_returns_ok_while_stopping_when_probe_auth_allows_loopback() {
    let mut cfg = sample_config();
    cfg.admin.probe_auth_mode = AdminProbeAuthMode::AllowUnauthenticatedLoopback;
    let admin = AdminState::new(&cfg).await.expect("admin state");

    admin.set_state(InstanceState::Stopping).await;

    let response = readyz(
        State(admin.clone()),
        ConnectInfo(SocketAddr::from(([127, 0, 0, 1], 8080))),
        HeaderMap::new(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);

    let data = admin.data.read().await;
    assert_eq!(data.readiness_checks_total, 1);
    assert_eq!(data.readiness_ready_total, 1);
}

/// Drive a signal action through the write API so a real notification is produced by
/// the same path production uses, rather than hand-inserting an audit entry.
pub(super) async fn raise_test_signal(admin: &AdminState, signal_id: &str, correlation_id: &str) {
    let mut write_headers = HeaderMap::new();
    write_headers.insert(
        AUTHORIZATION,
        HeaderValue::from_static("Bearer write-secret"),
    );

    let response = post_signal(
        &admin,
        write_headers,
        SignalActionRequest {
            signal_id: Some(signal_id.to_string()),
            correlation_id: Some(correlation_id.to_string()),
            action_type: SignalActionType::LogMarker,
            tables: None,
            conditions: None,
            message: Some("checkpoint marker".to_string()),
            additional_data: Some(serde_json::json!({"operator": "unit-test"})),
            traceparent: None,
        },
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
}

pub(super) async fn open_notification_stream(
    admin: &AdminState,
    last_event_id: Option<&str>,
) -> axum::response::Response {
    let mut read_headers = HeaderMap::new();
    read_headers.insert(
        AUTHORIZATION,
        HeaderValue::from_static("Bearer read-secret"),
    );
    if let Some(id) = last_event_id {
        read_headers.insert(
            "last-event-id",
            HeaderValue::from_str(id).expect("valid header"),
        );
    }
    notifications_stream_authed(
        State(admin.clone()),
        ConnectInfo(SocketAddr::from(([127, 0, 0, 1], 8083))),
        read_headers,
    )
    .await
}

/// Read from an open SSE response until `min_events` `event:` lines have arrived.
///
/// Necessarily bounded: the endpoint no longer terminates, so `to_bytes` would block
/// forever. Keep-alive comments are counted as data but not as events, so a quiet
/// stream still times out rather than passing on heartbeats alone.
pub(super) async fn read_sse_frames(
    response: axum::response::Response,
    min_events: usize,
) -> String {
    use futures::StreamExt as _;

    let mut stream = response.into_body().into_data_stream();
    let mut body = String::new();

    let collected = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(Ok(chunk)) = stream.next().await {
            body.push_str(&String::from_utf8_lossy(chunk.as_ref()));
            if body.matches("event: ").count() >= min_events {
                break;
            }
        }
        body
    })
    .await;

    collected.unwrap_or_else(|_| {
        panic!("timed out waiting for {min_events} SSE event(s) on an open stream")
    })
}

/// `/config` requires a read token, exactly like `/status`.
///
/// The endpoint serves a configuration document: hosts, topics, table lists, file paths.
/// Redaction removes the credentials, not the topology.
#[tokio::test]
pub(super) async fn the_config_endpoint_requires_a_read_token() {
    let cfg = sample_config();
    let admin = AdminState::new(&cfg).await.expect("admin state");

    let unauthenticated = super::config_authed(
        State(admin.clone()),
        ConnectInfo(SocketAddr::from(([127, 0, 0, 1], 9012))),
        HeaderMap::new(),
    )
    .await;
    assert_eq!(unauthenticated.status(), StatusCode::UNAUTHORIZED);

    let mut read_headers = HeaderMap::new();
    read_headers.insert(
        AUTHORIZATION,
        HeaderValue::from_static("Bearer read-secret"),
    );
    let authorized = super::config_authed(
        State(admin.clone()),
        ConnectInfo(SocketAddr::from(([127, 0, 0, 1], 9013))),
        read_headers,
    )
    .await;
    assert_eq!(authorized.status(), StatusCode::OK);

    let body = to_bytes(authorized.into_body(), usize::MAX)
        .await
        .expect("read body");
    let rendered: serde_json::Value =
        serde_json::from_slice(&body).expect("the endpoint must serve parseable JSON");
    assert!(
        rendered.get("source").is_some(),
        "the snapshot must be the actual configuration: {rendered}"
    );
}

/// A panicking handler answers `500`, and does not leak the panic payload.
///
/// Without the guard the client gets a connection reset and nothing reaches the log, which reads as
/// a network fault. Exercised through `panic_guard()`, the constructor `router()` applies, because
/// no route in production should ever panic.
#[tokio::test]
pub(super) async fn a_panicking_admin_handler_answers_500_without_leaking_the_payload() {
    use axum::routing::get;
    use tower::ServiceExt as _;

    let app = axum::Router::new()
        .route(
            "/boom",
            get(|| async {
                panic!("secret-bearing panic detail: /etc/rustcdc/key.pem");
                #[allow(unreachable_code)]
                StatusCode::OK
            }),
        )
        .layer(super::panic_guard());

    let response = app
        .oneshot(
            axum::http::Request::builder()
                .uri("/boom")
                .body(axum::body::Body::empty())
                .expect("request"),
        )
        .await
        .expect("the guard must answer rather than propagate the panic");

    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);

    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read body");
    let rendered = String::from_utf8_lossy(&body);
    assert!(
        !rendered.contains("key.pem"),
        "a panic payload can carry paths and internal state; it must not reach the \
         caller: {rendered}"
    );
    assert!(
        rendered.contains("internal server error"),
        "the caller still needs a usable error body: {rendered}"
    );
}

/// A signal whose message straddles the audit-detail byte budget must not panic.
///
/// `append_audit_entry` capped the detail with `detail[..AUDIT_DETAIL_MAX_BYTES]`, a byte
/// slice. The detail embeds the caller's `message` verbatim and `serde_json` does not
/// escape non-ASCII, so any write-scope token could place a multi-byte character across
/// byte 4096 and panic the task doing the append.
///
/// That is worse than a failed request. The same lifecycle entries are appended by the
/// signal-action worker, and a panic there kills the worker for the life of the process —
/// after which every asynchronous signal is accepted, answered `STARTED`, and never
/// processed, with nothing in the metrics to say so.
///
/// The message is built so the boundary lands mid-character for *some* offset in the
/// window, whatever the surrounding JSON contributes.
#[tokio::test]
pub(super) async fn a_multi_byte_message_across_the_audit_budget_does_not_panic() {
    let cfg = sample_config();
    let admin = AdminState::new(&cfg).await.expect("admin state");

    let mut write_headers = HeaderMap::new();
    write_headers.insert(
        AUTHORIZATION,
        HeaderValue::from_static("Bearer write-secret"),
    );

    // Three-byte characters: every byte offset that is not a multiple of three splits one.
    // Sweeping a small window guarantees at least one request whose budget lands inside a
    // character regardless of the fixed JSON around it.
    for padding in 0..6usize {
        let message = format!(
            "{}{}",
            "x".repeat(padding),
            "世".repeat(super::AUDIT_DETAIL_MAX_BYTES)
        );

        let response = post_signal(
            &admin,
            write_headers.clone(),
            SignalActionRequest {
                signal_id: Some(format!("sig-wide-{padding}")),
                correlation_id: None,
                action_type: SignalActionType::LogMarker,
                tables: None,
                conditions: None,
                message: Some(message),
                additional_data: None,
                traceparent: None,
            },
        )
        .await;

        assert_eq!(
            response.status(),
            StatusCode::OK,
            "an oversized multi-byte message must be truncated, not fatal"
        );
    }

    // The entries are still well-formed and bounded — truncation happened, and what it
    // produced is still valid UTF-8 by construction (it is a `String`).
    let data = admin.data.read().await;
    // Two per signal: `log_marker` is synchronous, so STARTED and the terminal entry are
    // both appended inline.
    assert_eq!(data.audit_entries_total, 12);
    for entry in &data.audit_recent_entries {
        assert!(
            entry.detail.len() <= super::AUDIT_DETAIL_MAX_BYTES + " [truncated]".len(),
            "detail exceeded its budget: {} bytes",
            entry.detail.len()
        );
    }
}

#[tokio::test]
pub(super) async fn admin_state_stores_redacted_config_json() {
    let mut cfg = sample_config();
    cfg.sink = crate::config::schema::SinkConfig::Http(crate::config::schema::HttpSinkConfig {
        url: "https://example.invalid/ingest".to_string(),
        timeout_ms: 5_000,
        batch_max_events: 64,
        batch_max_delay_ms: 250,
        max_pending_bytes: 1024 * 1024,
        max_retries: 3,
        batch_retry_time_budget_ms: 30_000,
        backoff_initial_ms: 100,
        backoff_max_ms: 1_000,
        backoff_multiplier: 2.0,
        headers: std::collections::HashMap::from([(
            "Authorization".to_string(),
            "Bearer top-secret".to_string(),
        )]),
        bearer_token: Some(rustcdc::SecretString::new("top-secret-token")),
        ca_cert_file: None,
        pool_max_idle_per_host: 10,
        pool_idle_timeout_secs: None,
        tcp_keepalive_secs: None,
        codec: None,
        signing: None,
    });

    let admin = AdminState::new(&cfg).await.expect("admin state");
    let data = admin.data.read().await;

    assert!(data.config_json.contains("[REDACTED]"));
    assert!(!data.config_json.contains("top-secret"));
    let snapshot: serde_json::Value =
        serde_json::from_str(&data.config_json).expect("redacted snapshot is valid json");
    assert_eq!(snapshot["sink"]["headers"]["Authorization"], "[REDACTED]");
}

#[test]
pub(super) fn endpoint_rate_limiter_is_per_client_and_burst_bounded() {
    let limiter = EndpointRateLimiter::new(1, 1);

    assert!(limiter.allow("client-a"));
    assert!(!limiter.allow("client-a"));
    assert!(limiter.allow("client-b"));
}

#[test]
pub(super) fn abuse_guard_uses_peer_ip_when_proxy_not_trusted() {
    let guard = AdminAbuseGuard::new(&crate::config::schema::AdminConfig::default());
    let mut headers = HeaderMap::new();
    headers.insert("x-forwarded-for", HeaderValue::from_static("203.0.113.7"));

    let peer_addr: SocketAddr = "10.0.0.10:7777".parse().expect("peer addr");
    assert_eq!(
        guard.client_key(&headers, Some(peer_addr)),
        "peer:10.0.0.10"
    );
}

#[test]
pub(super) fn abuse_guard_honors_forwarded_ip_from_trusted_proxy() {
    let config = crate::config::schema::AdminConfig {
        trusted_proxy_ips: vec!["10.0.0.10".to_string()],
        ..Default::default()
    };
    let guard = AdminAbuseGuard::new(&config);

    let mut headers = HeaderMap::new();
    // Use globally-routable IPs (not documentation ranges like 203.0.113.x
    // which are filtered by is_globally_routable).
    headers.insert(
        "x-forwarded-for",
        HeaderValue::from_static("1.2.3.4, 5.6.7.8"),
    );

    let peer_addr: SocketAddr = "10.0.0.10:7777".parse().expect("peer addr");
    // The **rightmost** hop, not the leftmost: `1.2.3.4` is what the *client* put in the
    // header, and the proxy appends what it observed. Keying on the leftmost entry would
    // let any caller pick its own rate-limit bucket and rotate it per request. See
    // `a_client_supplied_forwarded_for_prefix_cannot_choose_the_rate_limit_key`.
    assert_eq!(guard.client_key(&headers, Some(peer_addr)), "xff:5.6.7.8");
}

#[test]
pub(super) fn alert_rules_file_contains_expected_slo_gates() {
    let rules = include_str!("../../../../monitoring/rustcdc_slo_alerts.yml");
    assert!(rules.contains("CDCReadinessRateLow"));
    assert!(rules.contains("CDCCheckpointAgeHigh"));
    assert!(rules.contains("CDCAdminAPILatencyHigh"));
    assert!(rules.contains("CDCRestartRecoverySlow"));
    assert!(rules.contains("CDCAdminControlPlaneDown"));
    assert!(rules.contains("CDCAdminRateLimited"));
    assert!(rules.contains("CDCDataCorrectnessDegradation"));
    assert!(rules.contains("CDCHttpBatchOldestEventAgeHigh"));
    assert!(rules.contains("CDCRuntimeRecoverableBreakerOpen"));
    assert!(rules.contains("CDCRuntimeRecoverableBreakerEscalationRisk"));
}

// ─────────────────────────────────────────────────────────────────────────────
// execute_snapshot row filters
// ─────────────────────────────────────────────────────────────────────────────

/// A `conditions` entry naming a table the request does not snapshot is rejected.
///
/// The failure it prevents is silent and in the dangerous direction: the filter never
/// applies, so the backfill reads the *whole* table while the operator believes it is
/// scoped to one tenant. The only symptom is volume, which is indistinguishable from a
/// large table. A typo in the key is the usual cause, and here the two lists arrive in the
/// same request, so a mismatch is unambiguous rather than a guess.
#[test]
pub(super) fn a_condition_for_a_table_outside_the_request_is_rejected() {
    let tables = vec!["public.orders".to_string()];
    let mut conditions = std::collections::BTreeMap::new();
    conditions.insert("public.ordres".to_string(), "tenant_id = 42".to_string());

    let error = super::validate_signal_conditions(
        SignalActionType::ExecuteSnapshot,
        &tables,
        Some(conditions),
    )
    .expect_err("a condition outside the request's tables must be rejected");

    assert!(
        error.contains("public.ordres") && error.contains("whole table"),
        "the error must name the key and say what goes wrong: {error}"
    );
}

/// A blank filter is rejected rather than treated as "no filter".
#[test]
pub(super) fn a_blank_condition_is_rejected() {
    let tables = vec!["public.orders".to_string()];
    let mut conditions = std::collections::BTreeMap::new();
    conditions.insert("public.orders".to_string(), "   ".to_string());

    let error = super::validate_signal_conditions(
        SignalActionType::ExecuteSnapshot,
        &tables,
        Some(conditions),
    )
    .expect_err("a blank filter must be rejected");
    assert!(error.contains("empty"), "unexpected: {error}");
}

/// Conditions are only meaningful for `execute_snapshot`.
#[test]
pub(super) fn conditions_on_a_non_snapshot_action_are_rejected() {
    let mut conditions = std::collections::BTreeMap::new();
    conditions.insert("public.orders".to_string(), "tenant_id = 42".to_string());

    let error =
        super::validate_signal_conditions(SignalActionType::LogMarker, &[], Some(conditions))
            .expect_err("conditions must not be silently ignored on another action");
    assert!(error.contains("log_marker"), "unexpected: {error}");
}

/// A valid request keeps its filters, trimmed.
#[test]
pub(super) fn a_valid_condition_survives_validation() {
    let tables = vec!["public.orders".to_string()];
    let mut conditions = std::collections::BTreeMap::new();
    conditions.insert(
        "  public.orders  ".to_string(),
        "  tenant_id = 42  ".to_string(),
    );

    let normalized = super::validate_signal_conditions(
        SignalActionType::ExecuteSnapshot,
        &tables,
        Some(conditions),
    )
    .expect("a matching condition must be accepted");

    assert_eq!(
        normalized.get("public.orders").map(String::as_str),
        Some("tenant_id = 42"),
        "the SQL must reach the runtime trimmed but otherwise intact"
    );
}

/// `POST /signals` accepts the Debezium-shaped payload end to end.
///
/// `deny_unknown_fields` is on both wire structs, so an unrecognised `conditions` key
/// is a 400 rather than a silently dropped filter, and every ingress path accepts the
/// same fields.
#[tokio::test]
pub(super) async fn the_signals_endpoint_accepts_a_row_filter() {
    let cfg = sample_config();
    let admin = AdminState::new(&cfg).await.expect("admin state");
    admin.advertise_snapshot_capability().await;

    let mut write_headers = HeaderMap::new();
    write_headers.insert(
        AUTHORIZATION,
        HeaderValue::from_static("Bearer write-secret"),
    );

    let mut conditions = std::collections::BTreeMap::new();
    conditions.insert("public.orders".to_string(), "tenant_id = 42".to_string());

    let response = post_signal(
        &admin,
        write_headers,
        SignalActionRequest {
            signal_id: Some("sig-filtered-1".to_string()),
            correlation_id: None,
            action_type: SignalActionType::ExecuteSnapshot,
            tables: Some(vec!["public.orders".to_string()]),
            conditions: Some(conditions),
            message: None,
            additional_data: None,
            traceparent: None,
        },
    )
    .await;

    assert_eq!(
        response.status(),
        StatusCode::OK,
        "a filtered execute_snapshot must be accepted"
    );
    admin.shutdown_workers().await;
}

/// …and rejects a filter that names a table outside the request.
#[tokio::test]
pub(super) async fn the_signals_endpoint_rejects_a_mismatched_row_filter() {
    let cfg = sample_config();
    let admin = AdminState::new(&cfg).await.expect("admin state");
    admin.advertise_snapshot_capability().await;

    let mut write_headers = HeaderMap::new();
    write_headers.insert(
        AUTHORIZATION,
        HeaderValue::from_static("Bearer write-secret"),
    );

    let mut conditions = std::collections::BTreeMap::new();
    conditions.insert("public.customers".to_string(), "tenant_id = 42".to_string());

    let response = post_signal(
        &admin,
        write_headers,
        SignalActionRequest {
            signal_id: Some("sig-filtered-2".to_string()),
            correlation_id: None,
            action_type: SignalActionType::ExecuteSnapshot,
            tables: Some(vec!["public.orders".to_string()]),
            conditions: Some(conditions),
            message: None,
            additional_data: None,
            traceparent: None,
        },
    )
    .await;

    assert_eq!(
        response.status(),
        StatusCode::BAD_REQUEST,
        "a filter that could never apply must be refused, not accepted and ignored"
    );
    admin.shutdown_workers().await;
}

/// `GET /openapi.json` serves the document, without a credential.
///
/// Unauthenticated on purpose: it describes the shape of the API, not its state, and
/// requiring a token to discover how to authenticate is a loop. The assertion that it
/// carries no configuration is the one that matters — this endpoint is reachable by
/// anything that can reach the port.
#[tokio::test]
pub(super) async fn the_openapi_document_is_served_unauthenticated() {
    let cfg = sample_config();
    let admin = AdminState::new(&cfg).await.expect("admin state");

    let response = super::openapi_document(
        State(admin.clone()),
        ConnectInfo(SocketAddr::from(([127, 0, 0, 1], 9020))),
        HeaderMap::new(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);

    let body = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .expect("body");
    let doc: serde_json::Value = serde_json::from_slice(&body).expect("valid JSON");

    assert_eq!(doc["openapi"], "3.1.0");
    assert_eq!(
        doc["info"]["version"],
        env!("CARGO_PKG_VERSION"),
        "a generated client must be able to tell which build it was made against"
    );
    assert!(doc["paths"]["/signals"]["post"].is_object());

    // Nothing about this instance beyond the version: no bind address, no token ids, no
    // source host. `/config` is the endpoint for configuration, and it requires a token.
    let rendered = String::from_utf8_lossy(&body);
    for leak in ["rustcdc_user", "cdc_slot", "mydb", "password"] {
        assert!(
            !rendered.contains(leak),
            "the unauthenticated document must not carry configuration: found {leak:?}"
        );
    }

    admin.shutdown_workers().await;
}

/// The document must be built once, not per request.
///
/// It depends only on the crate version, so rebuilding a `json!` tree and re-serialising
/// ~10 KB on every call was pure waste — and on an unauthenticated route it let a caller
/// choose how much work the process did. `Bytes` makes the response body a refcount bump
/// rather than a copy, so this asserts pointer identity: two calls must hand back the same
/// buffer, not two equal ones.
#[tokio::test]
pub(super) async fn the_openapi_document_is_built_once_and_shared() {
    let first = super::openapi::cached_document();
    let second = super::openapi::cached_document();

    assert_eq!(first, second, "the cached document must be stable");
    assert!(
        first.as_ptr() == second.as_ptr(),
        "each call must share one buffer; a fresh allocation per request is the cost this \
         cache exists to remove"
    );
}

/// `/openapi.json` must be rate-limited, like every other endpoint that does real work.
///
/// It is deliberately unauthenticated — it describes the shape of the API, not its state —
/// but unauthenticated and unmetered are different things.
#[tokio::test]
pub(super) async fn the_openapi_endpoint_is_rate_limited() {
    let mut cfg = sample_config();
    cfg.admin.rate_limit_rps = 1;
    cfg.admin.rate_limit_burst = 1;
    let admin = AdminState::new(&cfg).await.expect("admin state");

    let peer = ConnectInfo(SocketAddr::from(([127, 0, 0, 1], 9021)));
    let mut saw_limited = false;
    for _ in 0..8 {
        let response = super::openapi_document(State(admin.clone()), peer, HeaderMap::new()).await;
        if response.status() == StatusCode::TOO_MANY_REQUESTS {
            saw_limited = true;
            break;
        }
    }
    admin.shutdown_workers().await;

    assert!(
        saw_limited,
        "an unauthenticated endpoint serving ~10 KB must be metered; without a limiter the \
         cost of a request is the caller's to choose"
    );
}

#[tokio::test]
async fn signal_action_persists_non_admin_notification_log_events_when_configured() {
    let mut cfg = sample_config();
    let dir = tempdir().expect("tempdir");
    let notification_log_path = dir.path().join("admin-notifications.jsonl");
    cfg.admin.notification_log_file = Some(notification_log_path.clone());

    let admin = AdminState::new(&cfg).await.expect("admin state");

    let mut write_headers = HeaderMap::new();
    write_headers.insert(
        AUTHORIZATION,
        HeaderValue::from_static("Bearer write-secret"),
    );

    let response = post_signal(
        &admin,
        write_headers,
        SignalActionRequest {
            signal_id: Some("sig-log-1".to_string()),
            correlation_id: Some("corr-log-1".to_string()),
            action_type: SignalActionType::ExecuteSnapshot,
            tables: Some(vec!["public.orders".to_string()]),
            conditions: None,
            message: Some("run snapshot".to_string()),
            additional_data: Some(serde_json::json!({"operator": "unit-test"})),
            traceparent: None,
        },
    )
    .await;

    assert_eq!(response.status(), StatusCode::OK);

    // AuditLogWriter is async; poll until all 3 notification writes land.
    let lines = wait_for_file_lines(&notification_log_path, 3).await;
    assert_eq!(
        lines.len(),
        3,
        "expected started/in-progress/terminal events"
    );

    let events: Vec<serde_json::Value> = lines
        .iter()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("valid event"))
        .collect();
    assert!(events.iter().all(|event| event["specversion"] == "1.0"));
    assert!(
        events
            .iter()
            .all(|event| event["source"] == "urn:cdc-server:notification-log")
    );

    let data = admin.data.read().await;
    assert_eq!(
        data.notification_channel_emitted_total.get("file").copied(),
        Some(3)
    );
    assert_eq!(
        data.notification_channel_emit_failures_total
            .get("file")
            .copied(),
        None
    );

    let slo = slo_json(&data);
    assert_eq!(
        slo["notification_channels"]["emitted_total"]["file"].as_u64(),
        Some(3)
    );

    let metrics = slo_prometheus(&data, true);
    assert!(
        metrics.contains("rustcdc_signal_notification_channel_emitted_total{channel=\"file\"} 3")
    );
}

#[tokio::test]
async fn signal_action_requires_write_token() {
    let cfg = sample_config();
    let admin = AdminState::new(&cfg).await.expect("admin state");

    let mut headers = HeaderMap::new();
    headers.insert(
        AUTHORIZATION,
        HeaderValue::from_static("Bearer read-secret"),
    );

    let response = post_signal(
        &admin,
        headers,
        SignalActionRequest {
            signal_id: Some("sig-read-only".to_string()),
            correlation_id: Some("corr-read-only".to_string()),
            action_type: SignalActionType::LogMarker,
            tables: None,
            conditions: None,
            message: Some("hello".to_string()),
            additional_data: None,
            traceparent: None,
        },
    )
    .await;

    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn signal_action_emits_started_and_completed_notifications() {
    let cfg = sample_config();
    let admin = AdminState::new(&cfg).await.expect("admin state");

    let mut write_headers = HeaderMap::new();
    write_headers.insert(
        AUTHORIZATION,
        HeaderValue::from_static("Bearer write-secret"),
    );
    write_headers.insert(
        "traceparent",
        HeaderValue::from_static("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
    );

    let response = post_signal(
        &admin,
        write_headers,
        SignalActionRequest {
            signal_id: Some("sig-1".to_string()),
            correlation_id: Some("corr-1".to_string()),
            action_type: SignalActionType::LogMarker,
            tables: None,
            conditions: None,
            message: Some("checkpoint marker".to_string()),
            additional_data: Some(serde_json::json!({"operator": "unit-test"})),
            traceparent: None,
        },
    )
    .await;

    assert_eq!(response.status(), StatusCode::OK);

    let data = admin.data.read().await;
    let notifications = collect_control_notifications(&data);
    assert_eq!(notifications.len(), 2);
    assert!(notifications.iter().any(|n| n.state == "STARTED"));
    assert!(notifications.iter().any(|n| n.state == "COMPLETED"));
    assert!(notifications.iter().all(|n| n.signal_id == "sig-1"));
    assert!(notifications.iter().all(|n| n.correlation_id == "corr-1"));

    drop(data);

    let mut read_headers = HeaderMap::new();
    read_headers.insert(
        AUTHORIZATION,
        HeaderValue::from_static("Bearer read-secret"),
    );
    let notifications_response = notifications_authed(
        State(admin),
        ConnectInfo(SocketAddr::from(([127, 0, 0, 1], 8081))),
        read_headers,
    )
    .await;
    assert_eq!(notifications_response.status(), StatusCode::OK);
}

#[tokio::test]
async fn collect_control_notifications_ignores_missing_or_unknown_action_type() {
    let cfg = sample_config();
    let admin = AdminState::new(&cfg).await.expect("admin state");

    {
        let mut data = admin.data.write().await;
        data.audit_entries_total = 3;
        data.audit_recent_entries = vec![
            AuditTrailEntry {
                sequence: 1,
                at: Timestamp::now() - SignedDuration::from_secs(3),
                action: "signal_log_marker_started".to_string(),
                result: "accepted".to_string(),
                detail: serde_json::json!({
                    "signal_id": "sig-malformed-1",
                    "correlation_id": "corr-malformed-1",
                    "state": "STARTED"
                })
                .to_string(),
                actor_source_ip: Some("127.0.0.1".to_string()),
                actor_token_id: Some("write-config".to_string()),
                prev_hash_hex: "genesis".to_string(),
                entry_hash_hex: "hash-1".to_string(),
                ed25519_signature_hex: None,
            },
            AuditTrailEntry {
                sequence: 2,
                at: Timestamp::now() - SignedDuration::from_secs(2),
                action: "signal_log_marker_started".to_string(),
                result: "accepted".to_string(),
                detail: serde_json::json!({
                    "signal_id": "sig-malformed-2",
                    "correlation_id": "corr-malformed-2",
                    "action_type": "unknown_action",
                    "state": "STARTED"
                })
                .to_string(),
                actor_source_ip: Some("127.0.0.1".to_string()),
                actor_token_id: Some("write-config".to_string()),
                prev_hash_hex: "hash-1".to_string(),
                entry_hash_hex: "hash-2".to_string(),
                ed25519_signature_hex: None,
            },
            AuditTrailEntry {
                sequence: 3,
                at: Timestamp::now() - SignedDuration::from_secs(1),
                action: "signal_log_marker_started".to_string(),
                result: "accepted".to_string(),
                detail: serde_json::json!({
                    "signal_id": "sig-valid-1",
                    "correlation_id": "corr-valid-1",
                    "action_type": "log_marker",
                    "state": "STARTED"
                })
                .to_string(),
                actor_source_ip: Some("127.0.0.1".to_string()),
                actor_token_id: Some("write-config".to_string()),
                prev_hash_hex: "hash-2".to_string(),
                entry_hash_hex: "hash-3".to_string(),
                ed25519_signature_hex: None,
            },
        ];
    }

    let data = admin.data.read().await;
    let notifications = collect_control_notifications(&data);
    assert_eq!(notifications.len(), 1);
    assert_eq!(notifications[0].signal_id, "sig-valid-1");
    assert_eq!(notifications[0].action_type, "log_marker");
}

#[tokio::test]
async fn notifications_stream_requires_read_token() {
    let cfg = sample_config();
    let admin = AdminState::new(&cfg).await.expect("admin state");

    let response = notifications_stream_authed(
        State(admin),
        ConnectInfo(SocketAddr::from(([127, 0, 0, 1], 8082))),
        HeaderMap::new(),
    )
    .await;

    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn notifications_stream_replays_the_backlog_and_stays_open() {
    let cfg = sample_config();
    let admin = AdminState::new(&cfg).await.expect("admin state");

    raise_test_signal(&admin, "sig-sse-1", "corr-sse-1").await;

    let stream_response = open_notification_stream(&admin, None).await;
    assert_eq!(stream_response.status(), StatusCode::OK);
    let content_type = stream_response
        .headers()
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    assert!(content_type.contains("text/event-stream"));

    // Bounded read: the stream is open-ended, so reading it to completion never returns.
    let body = read_sse_frames(stream_response, 2).await;
    assert!(
        body.contains("event: notification"),
        "backlog must be replayed on connect: {body}"
    );
    assert!(
        body.contains("sig-sse-1"),
        "the raised signal must appear in the backlog: {body}"
    );
    assert!(
        body.contains("id: "),
        "each event needs an id for Last-Event-ID resumption: {body}"
    );
    assert!(
        !body.contains("event: stream_end"),
        "the stream must stay open; `stream_end` was the marker of the snapshot \
         implementation that closed after one burst: {body}"
    );
}

/// An event raised *after* the client connected arrives on the open connection: a snapshot of the
/// ring buffer followed by a close would turn `EventSource` into a poll that re-delivers everything
/// each time.
#[tokio::test]
async fn notifications_stream_delivers_events_raised_after_connecting() {
    let cfg = sample_config();
    let admin = AdminState::new(&cfg).await.expect("admin state");

    let stream_response = open_notification_stream(&admin, None).await;
    assert_eq!(stream_response.status(), StatusCode::OK);

    let reader = tokio::spawn(async move { read_sse_frames(stream_response, 1).await });

    // Raised only now — nothing was in the backlog when the client connected.
    raise_test_signal(&admin, "sig-live-1", "corr-live-1").await;

    let body = tokio::time::timeout(Duration::from_secs(5), reader)
        .await
        .expect("a live notification must reach an already-open stream")
        .expect("stream reader task");

    assert!(
        body.contains("sig-live-1"),
        "an event raised after the client connected must be pushed to it: {body}"
    );
}

/// `Last-Event-ID` is what `EventSource` replays on reconnect. Ignoring it — as the
/// snapshot implementation did — re-delivered the whole ring buffer every time a
/// browser reconnected.
#[tokio::test]
async fn notifications_stream_resumes_after_the_last_event_id() {
    let cfg = sample_config();
    let admin = AdminState::new(&cfg).await.expect("admin state");

    raise_test_signal(&admin, "sig-old-1", "corr-old-1").await;

    // Everything already recorded is at or below this sequence.
    let high_water = {
        let data = admin.data.read().await;
        collect_control_notifications(&data)
            .last()
            .unwrap()
            .event_id()
    };

    let stream_response = open_notification_stream(&admin, Some(&high_water)).await;
    let reader = tokio::spawn(async move { read_sse_frames(stream_response, 1).await });

    raise_test_signal(&admin, "sig-new-1", "corr-new-1").await;

    let body = tokio::time::timeout(Duration::from_secs(5), reader)
        .await
        .expect("resumed stream must deliver the newer notification")
        .expect("stream reader task");

    assert!(
        body.contains("sig-new-1"),
        "a notification newer than Last-Event-ID must be delivered: {body}"
    );
    assert!(
        !body.contains("sig-old-1"),
        "a notification the client already acknowledged must not be replayed: {body}"
    );
}

#[tokio::test]
async fn signal_action_accepts_execute_snapshot_and_emits_lifecycle_notifications() {
    let cfg = sample_config();
    let admin = AdminState::new(&cfg).await.expect("admin state");
    // Advertises the capability without a runtime. `RuntimeControl` is not constructible
    // outside rustcdc, so these tests assert the signal **lifecycle** — STARTED, terminal
    // state, notifications, idempotency — which is identical whether the terminal state is
    // COMPLETED or ABORTED. The success path is covered end to end, against a real runtime,
    // by `tests/integration_postgres.rs`.
    admin.advertise_snapshot_capability().await;

    let mut write_headers = HeaderMap::new();
    write_headers.insert(
        AUTHORIZATION,
        HeaderValue::from_static("Bearer write-secret"),
    );

    let response = post_signal(
        &admin,
        write_headers,
        SignalActionRequest {
            signal_id: Some("sig-exec-1".to_string()),
            correlation_id: Some("corr-exec-1".to_string()),
            action_type: SignalActionType::ExecuteSnapshot,
            tables: Some(vec!["public.orders".to_string()]),
            conditions: None,
            message: None,
            additional_data: Some(serde_json::json!({
                "data_collections": ["public.accounts", "public.orders"],
                "snapshot_mode": "incremental"
            })),
            traceparent: None,
        },
    )
    .await;

    assert_eq!(response.status(), StatusCode::OK);

    wait_for_signal_state(&admin, "sig-exec-1", "execute_snapshot", "ABORTED").await;

    let data = admin.data.read().await;
    let notifications = collect_control_notifications(&data);
    let execute_notifications: Vec<_> = notifications
        .iter()
        .filter(|n| n.action_type == "execute_snapshot")
        .collect();

    assert_eq!(execute_notifications.len(), 3);
    assert!(execute_notifications.iter().any(|n| n.state == "STARTED"));
    assert!(
        execute_notifications
            .iter()
            .any(|n| n.state == "IN_PROGRESS")
    );
    assert!(execute_notifications.iter().any(|n| n.state == "ABORTED"));
    assert!(
        execute_notifications
            .iter()
            .all(|n| n.signal_id == "sig-exec-1" && n.correlation_id == "corr-exec-1")
    );
}

/// Snapshot progress renders as gauges, and is absent when nothing is running.
///
/// The absence matters as much as the presence: a gauge reporting `0` while no backfill
/// exists is indistinguishable from one reporting a stalled backfill, so `absent()` is the
/// honest PromQL for "no snapshot" and these series must not be emitted at all.
#[test]
fn snapshot_progress_renders_only_while_a_snapshot_is_in_flight() {
    use rustcdc::{IncrementalSnapshotState, IncrementalSnapshotTableState};

    assert_eq!(
        super::snapshot_progress_prometheus(None),
        "",
        "with no snapshot in flight nothing is emitted"
    );

    let state = IncrementalSnapshotState {
        snapshot_id: "snap-1".to_string(),
        paused: true,
        stopped: false,
        generation: 1,
        tables: vec![
            IncrementalSnapshotTableState {
                table: "public.orders".to_string(),
                rows_emitted: 1200,
                is_complete: false,
                ..Default::default()
            },
            IncrementalSnapshotTableState {
                table: "public.customers".to_string(),
                rows_emitted: 90,
                is_complete: true,
                ..Default::default()
            },
        ],
    };

    let rendered = super::snapshot_progress_prometheus(Some(state));
    assert!(rendered.contains("rustcdc_incremental_snapshot_active 1"));
    assert!(rendered.contains("rustcdc_incremental_snapshot_paused 1"));
    assert!(rendered.contains("rustcdc_incremental_snapshot_tables_remaining 1"));
    assert!(rendered.contains("rustcdc_incremental_snapshot_rows_emitted 1290"));
    assert!(
        rendered.contains(
            "rustcdc_incremental_snapshot_table_rows_emitted{table=\"public.orders\"} 1200"
        )
    );
    assert!(
        rendered
            .contains("rustcdc_incremental_snapshot_table_complete{table=\"public.customers\"} 1")
    );
}

/// A table name containing a quote must not break the exposition format.
#[test]
fn snapshot_progress_escapes_label_values() {
    use rustcdc::{IncrementalSnapshotState, IncrementalSnapshotTableState};

    let state = IncrementalSnapshotState {
        snapshot_id: "snap-1".to_string(),
        paused: false,
        stopped: false,
        generation: 1,
        tables: vec![IncrementalSnapshotTableState {
            table: "public.we\"ird".to_string(),
            rows_emitted: 1,
            ..Default::default()
        }],
    };

    let rendered = super::snapshot_progress_prometheus(Some(state));
    assert!(
        rendered.contains(r#"table="public.we\"ird""#),
        "an unescaped quote would terminate the label and corrupt the scrape: {rendered}"
    );
}

/// Snapshot pause / resume / stop are dispatched to the runtime, not acknowledged blindly.
///
/// Answering `200 OK` and recording `PAUSED` / `RESUMED` / `ABORTED` without dispatching
/// would let an operator pausing a snapshot to relieve a primary watch it keep running
/// behind a green audit trail. These go to `pause_incremental_snapshot` / `resume` / `stop`.
///
/// With no runtime attached the terminal state is `ABORTED` naming the missing
/// configuration — which is the same path `execute_snapshot` takes, and is what
/// distinguishes "dispatched and refused" from "acknowledged and ignored". The success path
/// runs against a real runtime in `tests/integration_postgres.rs`.
#[tokio::test]
async fn snapshot_controls_are_dispatched_to_the_runtime() {
    let cfg = sample_config();
    let admin = AdminState::new(&cfg).await.expect("admin state");

    let mut write_headers = HeaderMap::new();
    write_headers.insert(
        AUTHORIZATION,
        HeaderValue::from_static("Bearer write-secret"),
    );

    for (signal_id, action_type) in [
        ("sig-pause-1", SignalActionType::PauseSnapshot),
        ("sig-resume-1", SignalActionType::ResumeSnapshot),
        ("sig-stop-1", SignalActionType::StopSnapshot),
    ] {
        let response = post_signal(
            &admin,
            write_headers.clone(),
            SignalActionRequest {
                signal_id: Some(signal_id.to_string()),
                correlation_id: Some(format!("corr-{signal_id}")),
                action_type,
                tables: None,
                conditions: None,
                message: None,
                additional_data: Some(serde_json::json!({"operator": "test"})),
                traceparent: None,
            },
        )
        .await;

        assert_eq!(
            response.status(),
            StatusCode::OK,
            "the control must be accepted and dispatched, not refused at the API"
        );

        wait_for_signal_state(&admin, signal_id, action_type.as_str(), "ABORTED").await;

        let data = admin.data.read().await;
        let terminal = data
            .audit_recent_entries
            .iter()
            .rev()
            .find(|entry| entry.detail.contains(signal_id) && entry.detail.contains("ABORTED"))
            .expect("a terminal entry");
        assert!(
            terminal.detail.contains("incremental_snapshot"),
            "the refusal must name the missing configuration rather than claiming success: {}",
            terminal.detail
        );
        drop(data);
    }
}

/// `execute_snapshot` with no usable table names has nothing to snapshot.
///
/// Accepting it produced a `COMPLETED` record for a no-op, which is the same failure shape
/// as the acknowledged-but-unimplemented controls above.
#[tokio::test]
async fn execute_snapshot_without_tables_is_rejected() {
    let cfg = sample_config();
    let admin = AdminState::new(&cfg).await.expect("admin state");
    admin.advertise_snapshot_capability().await;

    let mut write_headers = HeaderMap::new();
    write_headers.insert(
        AUTHORIZATION,
        HeaderValue::from_static("Bearer write-secret"),
    );

    let response = post_signal(
        &admin,
        write_headers,
        SignalActionRequest {
            signal_id: Some("sig-empty-tables".to_string()),
            correlation_id: None,
            action_type: SignalActionType::ExecuteSnapshot,
            tables: Some(vec!["   ".to_string()]),
            conditions: None,
            message: None,
            additional_data: None,
            traceparent: None,
        },
    )
    .await;

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

/// Without an executor the signal aborts and says why.
///
/// This is the no-`[incremental_snapshot]` case: there is no snapshot for
/// the requested tables to join, and the terminal state has to report that rather than
/// `COMPLETED`.
#[tokio::test]
async fn execute_snapshot_without_a_pipeline_executor_aborts() {
    let cfg = sample_config();
    let admin = AdminState::new(&cfg).await.expect("admin state");

    let mut write_headers = HeaderMap::new();
    write_headers.insert(
        AUTHORIZATION,
        HeaderValue::from_static("Bearer write-secret"),
    );

    let response = post_signal(
        &admin,
        write_headers,
        SignalActionRequest {
            signal_id: Some("sig-no-executor".to_string()),
            correlation_id: None,
            action_type: SignalActionType::ExecuteSnapshot,
            tables: Some(vec!["public.orders".to_string()]),
            conditions: None,
            message: None,
            additional_data: None,
            traceparent: None,
        },
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK, "the signal is accepted");

    wait_for_signal_state(&admin, "sig-no-executor", "execute_snapshot", "ABORTED").await;

    let data = admin.data.read().await;
    let terminal = data
        .audit_recent_entries
        .iter()
        .rev()
        .find(|entry| entry.detail.contains("sig-no-executor") && entry.detail.contains("ABORTED"))
        .expect("an aborted terminal entry");
    assert!(
        terminal.detail.contains("incremental_snapshot"),
        "the failure must name the missing configuration: {}",
        terminal.detail
    );
}

/// The snapshot counters move, so the alert rule built on them can fire.
///
/// The audit trail is bounded to 512 in-memory entries, so it is not a durable record of
/// how a pipeline has been driven. Without these counters a scrape cannot distinguish a
/// pipeline that has been asked to backfill four tables from one that has been asked and
/// refused every time — and `RUSTCDCSnapshotRequestsRefused` would never fire, which reads
/// as health.
#[tokio::test]
async fn snapshot_requests_are_counted_for_metrics_and_status() {
    let cfg = sample_config();
    let admin = AdminState::new(&cfg).await.expect("admin state");

    let mut write_headers = HeaderMap::new();
    write_headers.insert(
        AUTHORIZATION,
        HeaderValue::from_static("Bearer write-secret"),
    );

    let request = |signal_id: &str| SignalActionRequest {
        signal_id: Some(signal_id.to_string()),
        correlation_id: None,
        action_type: SignalActionType::ExecuteSnapshot,
        tables: Some(vec![
            "public.orders".to_string(),
            "public.customers".to_string(),
        ]),
        conditions: None,
        message: None,
        additional_data: None,
        traceparent: None,
    };

    // Both requests are refused: `RuntimeControl` is not constructible outside rustcdc, so
    // a unit test cannot produce an accepted one. What it *can* pin is that every outcome
    // is counted — a refusal that is not counted looks exactly like no request at all, and
    // `RUSTCDCSnapshotRequestsRefused` would never fire. The accepted counters are asserted
    // against a real runtime in `tests/integration_postgres.rs`.
    let response = post_signal(&admin, write_headers.clone(), request("sig-count-refused")).await;
    assert_eq!(response.status(), StatusCode::OK);
    wait_for_signal_state(&admin, "sig-count-refused", "execute_snapshot", "ABORTED").await;

    admin.advertise_snapshot_capability().await;
    let response = post_signal(&admin, write_headers, request("sig-count-accepted")).await;
    assert_eq!(response.status(), StatusCode::OK);
    wait_for_signal_state(&admin, "sig-count-accepted", "execute_snapshot", "ABORTED").await;

    let data = admin.data.read().await;
    assert_eq!(
        data.snapshot_requests_refused_total, 2,
        "every refusal must be counted"
    );

    let metrics = slo_prometheus(&data, true);
    assert!(
        metrics.contains("rustcdc_snapshot_requests_available 1"),
        "the capability gauge must report that this pipeline advertises the capability"
    );
    assert!(metrics.contains("rustcdc_snapshot_requests_refused_total 2"));

    let slo = slo_json(&data);
    assert_eq!(slo["snapshot_requests"]["refused_total"].as_u64(), Some(2));
    assert_eq!(
        slo["snapshot_requests"]["available"].as_bool(),
        Some(true),
        "an operator must be able to see the capability before firing a signal"
    );
}

/// The outcome — whatever it is — reaches the audit trail alongside the caller's own data.
///
/// Without that an operator can see a snapshot was requested but not what happened to it.
/// With no runtime attached the outcome is the refusal, and the assertion is that the
/// *cause* survives the merge into `additional_data` rather than being flattened away. The
/// success shape (`tables_enqueued`) is asserted against a real runtime in
/// `tests/integration_postgres.rs`.
#[tokio::test]
async fn an_execute_snapshot_outcome_reaches_the_terminal_record() {
    let cfg = sample_config();
    let admin = AdminState::new(&cfg).await.expect("admin state");
    admin.advertise_snapshot_capability().await;

    let mut write_headers = HeaderMap::new();
    write_headers.insert(
        AUTHORIZATION,
        HeaderValue::from_static("Bearer write-secret"),
    );

    let response = post_signal(
        &admin,
        write_headers,
        SignalActionRequest {
            signal_id: Some("sig-enqueued".to_string()),
            correlation_id: None,
            action_type: SignalActionType::ExecuteSnapshot,
            tables: Some(vec![
                "public.orders".to_string(),
                "public.customers".to_string(),
            ]),
            conditions: None,
            message: None,
            additional_data: Some(serde_json::json!({"operator": "unit-test"})),
            traceparent: None,
        },
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);

    wait_for_signal_state(&admin, "sig-enqueued", "execute_snapshot", "ABORTED").await;

    let data = admin.data.read().await;
    let terminal = data
        .audit_recent_entries
        .iter()
        .rev()
        .find(|entry| entry.detail.contains("sig-enqueued") && entry.detail.contains("ABORTED"))
        .expect("a terminal entry");
    assert!(
        terminal.detail.contains("incremental_snapshot"),
        "the outcome must reach the terminal record and name the cause: {}",
        terminal.detail
    );
    assert!(
        terminal.detail.contains("unit-test"),
        "the caller's own additional_data must survive the merge: {}",
        terminal.detail
    );
}

#[tokio::test]
async fn signal_action_rejects_empty_log_marker_message() {
    let cfg = sample_config();
    let admin = AdminState::new(&cfg).await.expect("admin state");

    let mut write_headers = HeaderMap::new();
    write_headers.insert(
        AUTHORIZATION,
        HeaderValue::from_static("Bearer write-secret"),
    );

    let response = post_signal(
        &admin,
        write_headers,
        SignalActionRequest {
            signal_id: None,
            correlation_id: None,
            action_type: SignalActionType::LogMarker,
            tables: None,
            conditions: None,
            message: Some("   ".to_string()),
            additional_data: None,
            traceparent: None,
        },
    )
    .await;

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

/// The lineage API key never reaches `GET /config`: the body is the same redacted snapshot
/// `AdminState::new` stores, built here from a configuration loaded off disk.
#[test]
fn the_lineage_api_key_is_not_in_the_config_snapshot() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = crate::config::loader_lineage_fixture(
        dir.path(),
        "[lineage]\njob = \"j\"\nurl = \"https://lineage.example.com\"\n\
         api_key = { env = \"CDC_TEST_SOURCE_PASSWORD\" }\n",
    );
    let config = crate::config::load(&path).expect("loads");
    let snapshot = AdminState::redacted_config_snapshot(&config);
    assert!(snapshot.contains("lineage.example.com"), "{snapshot}");
    assert!(
        !snapshot.contains("test-only-not-a-real-credential"),
        "the key's value is in GET /config: {snapshot}"
    );
}

/// The unauthenticated caller learns nothing about its body: neither whether it parses nor
/// which fields exist.
#[tokio::test]
async fn a_malformed_signal_without_the_token_answers_unauthorized() {
    use tower::ServiceExt as _;

    let admin = AdminState::new(&sample_config())
        .await
        .expect("admin state");
    let post = |token: &str| {
        let mut request = axum::http::Request::post("/signals")
            .header("authorization", format!("Bearer {token}"))
            .header("content-type", "application/json")
            .body(axum::body::Body::from(r#"{"no_such_field":1}"#))
            .expect("request");
        request
            .extensions_mut()
            .insert(ConnectInfo(SocketAddr::from(([127, 0, 0, 1], 9010))));
        super::router(admin.clone(), false).oneshot(request)
    };
    assert_eq!(
        post("wrong").await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        post("write-secret").await.unwrap().status(),
        StatusCode::UNPROCESSABLE_ENTITY
    );
}

fn queued_signal(id: &str, message: &str) -> SignalActionEnvelope {
    SignalActionEnvelope {
        signal_id: id.to_string(),
        correlation_id: id.to_string(),
        action_type: SignalActionType::PauseSnapshot,
        message: message.to_string(),
        traceparent: None,
        additional_data: serde_json::Value::Null,
        tables: Vec::new(),
        conditions: Default::default(),
        actor_source_ip: "127.0.0.1".to_string(),
        actor_token_id: "test",
    }
}

/// The claim on an id is released after its outcome is reported.
async fn wait_for_released_claims(admin: &AdminState) {
    for _ in 0..100 {
        if admin.signal_inflight.is_empty() {
            return;
        }
        sleep(Duration::from_millis(20)).await;
    }
    panic!("a signal id is still claimed, so it could not be used again");
}

/// A panicking action does not end the worker: every later signal would be answered
/// `STARTED` and never run.
#[tokio::test]
async fn a_panicking_signal_action_does_not_kill_the_worker() {
    let admin = AdminState::new(&sample_config())
        .await
        .expect("admin state");

    admin
        .execute_signal_action_envelope(queued_signal("panics", super::PANIC_PROBE_MESSAGE))
        .await;
    wait_for_signal_state(&admin, "panics", "pause_snapshot", "ABORTED").await;
    wait_for_released_claims(&admin).await;

    admin
        .execute_signal_action_envelope(queued_signal("after-the-panic", ""))
        .await;
    wait_for_signal_state(&admin, "after-the-panic", "pause_snapshot", "ABORTED").await;

    let metrics = admin.metrics_exposition().await;
    assert!(metrics.contains("rustcdc_admin_signal_worker_alive 1"));
    assert!(metrics.contains("rustcdc_admin_signal_worker_panics_total 1"));
    admin.shutdown_workers().await;
}

#[tokio::test]
async fn status_surface_exposes_slo_snapshot() {
    let admin = AdminState::new(&sample_config())
        .await
        .expect("admin state");
    admin
        .record_readiness_probe(true, Duration::from_millis(12))
        .await;
    admin.set_state(InstanceState::Running).await;
    {
        let mut data = admin.data.write().await;
        data.runtime_metrics = "runtime_metric 1\n".to_string();
        data.checkpoint_age_seconds = Some(15.0);
        data.restart_recovery_seconds = Some(2.5);
    }

    let data = admin.data.read().await;
    let slo = slo_json(&data);
    assert_eq!(slo["readiness_checks_total"].as_u64(), Some(1));
    assert_eq!(slo["readiness_ready_total"].as_u64(), Some(1));
    assert_eq!(slo["checkpoint_age_seconds"].as_f64(), Some(15.0));
    assert_eq!(slo["admin_api_latency_us"].as_u64(), Some(12_000));
    assert_eq!(slo["restart_recovery_seconds"].as_f64(), Some(2.5));
    assert!(slo["reasons"].as_array().expect("array").is_empty());

    let metrics = slo_prometheus(&data, true);
    assert!(metrics.contains("rustcdc_slo_readiness_checks_total 1"));
    assert!(metrics.contains("rustcdc_slo_checkpoint_age_seconds 15"));
    assert!(metrics.contains("rustcdc_slo_restart_recovery_seconds 2.5"));
    assert!(metrics.contains("rustcdc_admin_control_plane_up 1"));
    assert!(metrics.contains("rustcdc_admin_rate_limited_metrics_total 0"));
    assert!(runtime_metrics_prometheus(&data).contains("runtime_metric 1"));
}

#[tokio::test]
async fn undelivered_notifications_surface_in_slo_reasons() {
    let admin = AdminState::new(&sample_config())
        .await
        .expect("admin state");
    admin.record_notification_channel_result("file", 0, 2).await;

    let data = admin.data.read().await;
    let reasons = super::slo_reasons(&data);
    assert!(
        reasons
            .iter()
            .any(|reason| reason.starts_with("2 signal notifications could not be written")),
        "{reasons:?}"
    );
    assert!(
        slo_prometheus(&data, true).contains(
            "rustcdc_signal_notification_channel_emit_failures_total{channel=\"file\"} 2"
        )
    );
}

/// The CloudEvents fields every notification channel sends.
#[tokio::test]
async fn a_notification_renders_the_cloudevent_fields() {
    let admin = AdminState::new(&sample_config())
        .await
        .expect("admin state");
    raise_test_signal(&admin, "sig-ce-1", "corr-ce-1").await;
    let data = admin.data.read().await;
    let event = notification_to_cloudevent(&collect_control_notifications(&data)[0]);
    assert_eq!(event["specversion"], "1.0");
    assert_eq!(event["source"], "urn:cdc-server:admin:notifications");
    assert_eq!(event["type"], "cdc.signal.started");
    assert_eq!(event["datacontenttype"], "application/json");
    assert_eq!(event["signalid"], "sig-ce-1");
    assert_eq!(event["correlationid"], "corr-ce-1");
    assert!(event["id"].is_string() && event["time"].is_string());
}

/// An action that is done is not done again under the same id, while one that was `ABORTED`
/// was not done, so its id may be used for the next attempt.
#[tokio::test]
async fn a_signal_id_is_done_once_and_an_aborted_one_may_try_again() {
    let admin = AdminState::new(&sample_config())
        .await
        .expect("admin state");
    for expected_replay in [false, true] {
        let mut marker = queued_signal("marker", "deploy");
        marker.action_type = SignalActionType::LogMarker;
        let outcome = admin.execute_signal_action_envelope(marker).await;
        assert!(
            matches!(&outcome, SignalOutcome::Accepted { state, replay }
                if state == "COMPLETED" && *replay == expected_replay),
            "{outcome:?}"
        );
    }

    // No runtime is attached, so this action ends ABORTED.
    for _ in 0..2 {
        let outcome = admin
            .execute_signal_action_envelope(queued_signal("again", ""))
            .await;
        assert!(
            matches!(outcome, SignalOutcome::Accepted { replay: false, .. }),
            "{outcome:?}"
        );
        wait_for_released_claims(&admin).await;
    }
    let data = admin.data.read().await;
    let aborted = collect_control_notifications(&data)
        .into_iter()
        .filter(|n| n.signal_id == "again" && n.state == "ABORTED")
        .count();
    assert_eq!(aborted, 2);
}

/// A signal without a place in the queue is refused and leaves no trace, so the same id can
/// be sent again.
#[tokio::test]
async fn a_signal_the_queue_has_no_room_for_is_refused_and_not_recorded() {
    let mut admin = AdminState::new(&sample_config())
        .await
        .expect("admin state");
    let (tx, _receiver_nobody_reads) = tokio::sync::mpsc::channel(1);
    admin.signal_action_tx = tx;
    admin
        .execute_signal_action_envelope(queued_signal("fills-the-queue", ""))
        .await;

    let mut headers = HeaderMap::new();
    headers.insert(
        AUTHORIZATION,
        HeaderValue::from_static("Bearer write-secret"),
    );
    let response = post_signal(
        &admin,
        headers,
        SignalActionRequest {
            signal_id: Some("no-room".to_string()),
            correlation_id: None,
            action_type: SignalActionType::PauseSnapshot,
            tables: None,
            conditions: None,
            message: None,
            additional_data: None,
            traceparent: None,
        },
    )
    .await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(response.headers()[RETRY_AFTER], "1");
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let body: serde_json::Value = serde_json::from_slice(&body).expect("json");
    assert_eq!(body["signal_id"], "no-room");
    assert!(body["error"].as_str().expect("error").contains("again"));

    assert!(
        !admin
            .signal_inflight
            .contains_key(&("no-room".to_string(), "pause_snapshot".to_string()))
    );
    let data = admin.data.read().await;
    assert!(
        collect_control_notifications(&data)
            .iter()
            .all(|n| n.signal_id != "no-room")
    );
}
