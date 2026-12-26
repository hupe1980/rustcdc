//! What happens to an event the sinks do not all take: one half of a key change, or one child of
//! a fan-out. Driven through the batch loop against HTTP receivers and a dead-letter file.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::post;
use rustcdc::core::{BeforeImage, Event, Operation, SourceMetadata};
use rustcdc_server::dlq::DeadLetterQueue;
use rustcdc_server::error::AppError;
use rustcdc_server::pipeline::router::TableRouter;

type Bodies = Arc<Mutex<Vec<String>>>;

/// A receiver that answers with `status(body)` and keeps the bodies it accepted.
async fn receiver(status: fn(&str) -> u16) -> (SocketAddr, Bodies) {
    let accepted: Bodies = Arc::default();
    let app = Router::new()
        .route(
            "/",
            post(
                move |State(accepted): State<Bodies>, body: String| async move {
                    let status = StatusCode::from_u16(status(&body)).expect("status");
                    if status.is_success() {
                        accepted.lock().expect("lock").push(body);
                    }
                    status
                },
            ),
        )
        .with_state(Arc::clone(&accepted));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (addr, accepted)
}

fn http(addr: SocketAddr) -> serde_json::Value {
    serde_json::json!({
        "type": "http",
        "url": format!("http://127.0.0.1:{}/", addr.port()),
        "batch_max_events": 1,
        "max_retries": 0,
        "backoff_initial_ms": 1,
        "backoff_max_ms": 1,
    })
}

async fn router(sink: serde_json::Value, max_event_bytes: usize) -> TableRouter {
    let config = serde_json::from_value(sink).expect("sink config");
    let binding = rustcdc_server::sink::build_binding(
        &config,
        &rustcdc_server::sink::SinkBuildContext::new(max_event_bytes),
    )
    .await
    .expect("binding");
    rustcdc_server::pipeline::router::single(binding)
}

/// A batch and one retry, the way the run loop makes them: after a rejected request the HTTP sink
/// asks for a second attempt to find the event at fault. Returns the last outcome and what the dead-letter file holds.
async fn deliver(router: &mut TableRouter, events: &[Event]) -> (Result<(), AppError>, String) {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("dlq.jsonl");
    let config = serde_json::from_value(serde_json::json!({
        "enabled": true, "type": "file", "path": path,
    }))
    .expect("dlq config");
    let dlq = DeadLetterQueue::build(&config)
        .await
        .expect("dlq")
        .map(tokio::sync::Mutex::new);
    let transforms = rustcdc_server::pipeline::transform::TransformPipeline::from_config(
        Default::default(),
        Vec::new(),
    )
    .expect("pipeline");
    let mut outcome = Ok(());
    for _ in 0..2 {
        outcome = rustcdc_server::runtime::batch::process_batch_events(
            router,
            events.to_vec(),
            &transforms,
            1,
            1,
            16,
            5_000,
            5_000,
            dlq.as_ref(),
        )
        .await
        .map(|_| ());
        if !outcome.as_ref().is_err_and(AppError::is_recoverable) {
            break;
        }
    }
    drop(dlq);
    (outcome, std::fs::read_to_string(&path).unwrap_or_default())
}

fn insert(row: serde_json::Value) -> Event {
    Event::builder("users", Operation::Insert)
        .after(row)
        .source(SourceMetadata::new("postgres", "0/10", 1))
        .ts(1)
        .schema("public")
        .primary_key(["id"])
        .build()
}

fn key_change(new_note: &str) -> Event {
    let mut event = insert(serde_json::json!({ "id": "2", "note": new_note }));
    event.op = Operation::Update;
    event.before = BeforeImage::full(serde_json::json!({ "id": "1", "note": "short" }));
    event
}

/// The new row is too large to send. Its old key must not be deleted on its own.
#[tokio::test]
async fn a_key_change_whose_new_row_is_too_large_sends_neither_half() {
    let (addr, accepted) = receiver(|_| 200).await;
    let mut router = router(http(addr), 2_000).await;
    let (outcome, dead) = deliver(&mut router, &[key_change(&"x".repeat(4_000))]).await;
    outcome.expect("the event is dead-lettered whole");
    assert_eq!(dead.lines().count(), 1, "{dead}");
    assert_eq!(*accepted.lock().expect("lock"), Vec::<String>::new());
}

/// The receiver took the delete and rejects the new row. Advancing would leave neither row.
#[tokio::test]
async fn a_key_change_whose_new_row_is_rejected_halts() {
    let (addr, _) = receiver(|body| if body.contains("rejected") { 422 } else { 200 }).await;
    let mut router = router(http(addr), 1 << 20).await;
    let (outcome, dead) = deliver(&mut router, &[key_change("rejected")]).await;
    let error = outcome.expect_err("half a key change must not be quarantined");
    assert!(!error.is_recoverable(), "{error}");
    assert_eq!(dead, "");
}

/// One child rejects the record, the other is briefly down. The batch must come again: the
/// second child has not had the event.
#[tokio::test]
async fn a_child_that_is_down_is_retried_though_another_rejects_the_record() {
    let (rejects, _) = receiver(|_| 422).await;
    let (down, _) = receiver(|_| 503).await;
    let mut router = router(
        serde_json::json!({ "type": "fan_out", "sinks": [http(rejects), http(down)] }),
        1 << 20,
    )
    .await;
    let (outcome, dead) = deliver(&mut router, &[insert(serde_json::json!({ "id": "1" }))]).await;
    let error = outcome.expect_err("the healthy child must be retried");
    assert!(error.is_recoverable(), "{error}");
    assert_eq!(dead, "");
}

/// The child masks `ssn` for its receiver, so the dead letter must not hold it in clear.
#[tokio::test]
async fn a_dead_letter_of_a_masking_child_holds_no_clear_value() {
    let (rejects, _) = receiver(|_| 422).await;
    let mut child = http(rejects);
    child["transforms"] = serde_json::json!([{
        "name": "mask",
        "actions": [{ "type": "mask", "rules": { "ssn": { "type": "redact" } } }],
    }]);
    let mut router = router(
        serde_json::json!({ "type": "fan_out", "sinks": [child] }),
        1 << 20,
    )
    .await;
    let (outcome, dead) = deliver(
        &mut router,
        &[insert(
            serde_json::json!({ "id": "1", "ssn": "123-45-6789" }),
        )],
    )
    .await;
    outcome.expect("quarantined");
    assert_eq!(dead.lines().count(), 1, "{dead}");
    assert!(!dead.contains("123-45-6789"), "{dead}");
}
