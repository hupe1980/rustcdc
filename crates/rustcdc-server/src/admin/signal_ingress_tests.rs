//! The Kafka signal channel's real poll-and-commit loop, against an in-process broker.
//!
//! What must hold: a command either ran and is settled, or it is still on the topic for the
//! next poll or the next process.

use std::time::Duration;

use krafka::testing::{ApiKey, FakeBroker};
use rustcdc::checkpoint::InMemoryCheckpoint;
use rustcdc::core::{CdcRuntime, RuntimeConfig, RuntimeControl, RuntimeSourceConfig};
use rustcdc::schema_history::InMemorySchemaHistory;

use super::tests::sample_config;
use super::{AdminState, SignalActionEnvelope, SignalActionType};
use crate::config::AppConfig;
use crate::config::schema::{
    AdminSignalIngressKafkaConfig, KafkaSecurityConfig, KafkaSecurityProtocol,
};

const TOPIC: &str = "cdc.signals";
const GROUP: &str = "signal-ingress";

async fn broker_and_config() -> (FakeBroker, AppConfig) {
    let broker = FakeBroker::start().await.expect("fake broker");
    broker.create_topic(TOPIC, 1);
    let mut config = sample_config();
    config.admin.signal_ingress_kafka = Some(AdminSignalIngressKafkaConfig {
        brokers: broker.bootstrap_servers(),
        topic: TOPIC.to_string(),
        group_id: GROUP.to_string(),
        client_id: "signal-ingress-test".to_string(),
        poll_timeout_ms: 50,
        security: KafkaSecurityConfig {
            protocol: KafkaSecurityProtocol::Plaintext,
            ..Default::default()
        },
    });
    (broker, config)
}

/// A runtime whose poll loop the test turns: until it does, control commands wait.
async fn stalled_runtime() -> (CdcRuntime, RuntimeControl) {
    let mut runtime = CdcRuntime::new(RuntimeConfig::new(
        RuntimeSourceConfig::Disabled,
        InMemoryCheckpoint::default(),
        InMemorySchemaHistory::default(),
    ))
    .expect("runtime");
    let control = runtime.control_handle();
    runtime.start().await.expect("runtime starts");
    (runtime, control)
}

/// Turn the poll loop until `done`, so every waiting control command is answered.
async fn poll_until(runtime: &mut CdcRuntime, mut done: impl FnMut() -> bool) -> bool {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while tokio::time::Instant::now() < deadline {
        if done() {
            return true;
        }
        let _ = runtime.poll_event_batch().await.expect("poll");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    false
}

async fn wait_until(mut done: impl FnMut() -> bool) -> bool {
    for _ in 0..500 {
        if done() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    false
}

/// The consumer is fetching, so a record sent now is one it will see.
async fn wait_for_consumer(broker: &FakeBroker) {
    let before = broker.request_count(ApiKey::Fetch);
    assert!(
        wait_until(|| broker.request_count(ApiKey::Fetch) > before).await,
        "the ingress consumer never fetched"
    );
}

async fn send(broker: &FakeBroker, signal_id: Option<&str>) {
    let mut payload = serde_json::json!({ "action_type": "pause_snapshot" });
    if let Some(id) = signal_id {
        payload["signal_id"] = id.into();
    }
    let producer = broker
        .kafka()
        .connect()
        .await
        .expect("connect")
        .producer()
        .build()
        .await
        .expect("producer");
    let _ = producer
        .send(krafka::Record::new(TOPIC, payload.to_string().into_bytes()))
        .await
        .expect("send");
    producer.close().await.expect("close");
}

fn ledger(config: &AppConfig) -> String {
    std::fs::read_to_string(config.state.offset.dir.join("signals/processed.log"))
        .unwrap_or_default()
}

fn states_of(admin: &AdminState, id: &str) -> Vec<String> {
    let Ok(data) = admin.data.try_read() else {
        return Vec::new();
    };
    super::signals::collect_control_notifications(&data)
        .into_iter()
        .filter(|n| n.signal_id == id)
        .map(|n| n.state)
        .collect()
}

/// A command stopped mid-flight by a shutdown runs in the next process.
#[tokio::test(flavor = "multi_thread")]
async fn a_command_in_flight_at_shutdown_runs_after_the_restart() {
    let (broker, config) = broker_and_config().await;
    let admin = AdminState::new(&config).await.expect("admin state");
    let (runtime, control) = stalled_runtime().await;
    admin.attach_runtime_control(control).await;
    wait_for_consumer(&broker).await;

    send(&broker, Some("interrupted")).await;
    assert!(wait_until(|| !states_of(&admin, "interrupted").is_empty()).await);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        ledger(&config),
        "",
        "ledgered while the command still waits"
    );
    admin.shutdown_workers().await;
    drop(runtime);
    tokio::time::sleep(Duration::from_millis(500)).await;

    assert_eq!(ledger(&config), "", "ledgered although it never ran");
    let admin = AdminState::new(&config).await.expect("admin state");
    let (mut runtime, control) = stalled_runtime().await;
    admin.attach_runtime_control(control).await;
    assert!(
        poll_until(&mut runtime, || {
            states_of(&admin, "interrupted")
                .iter()
                .any(|s| s == "ABORTED")
        })
        .await,
        "the restarted process never ran the command"
    );
    admin.shutdown_workers().await;
}

/// `execute_snapshot` reports `IN_PROGRESS` before it reports an outcome.
#[tokio::test(flavor = "multi_thread")]
async fn a_command_in_progress_is_not_settled() {
    let (broker, config) = broker_and_config().await;
    let admin = AdminState::new(&config).await.expect("admin state");
    let (mut runtime, control) = stalled_runtime().await;
    admin.attach_runtime_control(control).await;
    wait_for_consumer(&broker).await;

    let producer = broker.kafka().connect().await.expect("connect");
    let producer = producer.producer().build().await.expect("producer");
    let payload = r#"{"signal_id":"slow","action_type":"execute_snapshot","tables":["public.t"]}"#;
    let _ = producer
        .send(krafka::Record::new(TOPIC, payload.as_bytes().to_vec()))
        .await
        .expect("send");
    assert!(wait_until(|| states_of(&admin, "slow").iter().any(|s| s == "IN_PROGRESS")).await);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(ledger(&config), "", "ledgered while still in progress");
    assert!(broker.committed_offset(GROUP, TOPIC, 0).unwrap_or(0) < 1);

    assert!(
        poll_until(&mut runtime, || broker.committed_offset(GROUP, TOPIC, 0)
            == Some(1))
        .await,
        "the settled command's offset was never committed"
    );
    admin.shutdown_workers().await;
}

/// A command the full queue had no room for is neither settled nor skipped by a later commit.
#[tokio::test(flavor = "multi_thread")]
async fn a_command_the_queue_had_no_room_for_runs_once_there_is_room() {
    let (broker, config) = broker_and_config().await;
    let admin = AdminState::new(&config).await.expect("admin state");
    let (mut runtime, control) = stalled_runtime().await;
    admin.attach_runtime_control(control).await;
    wait_for_consumer(&broker).await;

    // One action occupies the worker, the rest fill the queue behind it.
    for index in 0..=super::SIGNAL_ACTION_QUEUE_CAPACITY {
        let id = format!("filler-{index}");
        admin
            .execute_signal_action_envelope(SignalActionEnvelope {
                signal_id: id.clone(),
                correlation_id: id,
                action_type: SignalActionType::PauseSnapshot,
                message: String::new(),
                traceparent: None,
                additional_data: serde_json::Value::Null,
                tables: Vec::new(),
                conditions: Default::default(),
                actor_source_ip: "test".to_string(),
                actor_token_id: "test",
            })
            .await;
        if index == 0 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    send(&broker, Some("no-room")).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        ledger(&config),
        "",
        "a refused command was recorded as settled"
    );
    assert!(broker.committed_offset(GROUP, TOPIC, 0).unwrap_or(0) < 1);

    send(&broker, Some("later")).await;
    assert!(
        poll_until(&mut runtime, || broker.committed_offset(GROUP, TOPIC, 0)
            == Some(2))
        .await,
        "committed {:?}",
        broker.committed_offset(GROUP, TOPIC, 0)
    );
    admin.shutdown_workers().await;
    for offset in 0..2 {
        assert!(
            ledger(&config).contains(&format!("{TOPIC}:0:{offset}")),
            "offset {offset} was passed without running: {:?}",
            ledger(&config)
        );
    }
}

/// The group's start is committed before the first command, not after it: with no committed
/// offset a restarted consumer begins at the end of the topic, past what was sent meanwhile.
#[tokio::test(flavor = "multi_thread")]
async fn the_first_command_sent_during_a_restart_runs() {
    let (broker, config) = broker_and_config().await;
    let admin = AdminState::new(&config).await.expect("admin state");
    wait_for_consumer(&broker).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    admin.shutdown_workers().await;

    send(&broker, Some("sent-while-down")).await;

    let admin = AdminState::new(&config).await.expect("admin state");
    let ran = wait_until(|| {
        states_of(&admin, "sent-while-down")
            .iter()
            .any(|s| s == "ABORTED")
    })
    .await;
    admin.shutdown_workers().await;
    assert!(ran, "the command sent during the restart never ran");
}

/// A record without an id has the same one on every delivery, so a second delivery cannot
/// start a second action.
#[tokio::test(flavor = "multi_thread")]
async fn a_record_without_an_id_is_named_by_its_offset() {
    let (broker, config) = broker_and_config().await;
    let admin = AdminState::new(&config).await.expect("admin state");
    wait_for_consumer(&broker).await;
    send(&broker, None).await;
    let named = wait_until(|| !states_of(&admin, "kafka:cdc.signals:0:0").is_empty()).await;
    admin.shutdown_workers().await;
    assert!(named, "the generated id does not name the record");
}

/// A record already in the ledger is one whose commit was lost: passed, not run again.
#[tokio::test(flavor = "multi_thread")]
async fn a_settled_record_delivered_again_is_passed_without_running() {
    let (broker, config) = broker_and_config().await;
    let ledger_file = config.state.offset.dir.join("signals/processed.log");
    std::fs::create_dir_all(ledger_file.parent().expect("parent")).expect("directory");
    std::fs::write(&ledger_file, format!("kafka:{TOPIC}:0:0\n")).expect("ledger");
    let admin = AdminState::new(&config).await.expect("admin state");
    wait_for_consumer(&broker).await;

    send(&broker, Some("settled")).await;
    send(&broker, Some("new")).await;
    let committed = wait_until(|| broker.committed_offset(GROUP, TOPIC, 0) == Some(2)).await;
    admin.shutdown_workers().await;
    assert!(committed, "{:?}", broker.committed_offset(GROUP, TOPIC, 0));
    assert!(states_of(&admin, "settled").is_empty());
    assert!(!states_of(&admin, "new").is_empty());
}

/// An unusable record can never become usable, so it is counted and passed.
#[tokio::test(flavor = "multi_thread")]
async fn an_unusable_record_is_counted_and_does_not_block_the_next_one() {
    let (broker, config) = broker_and_config().await;
    let admin = AdminState::new(&config).await.expect("admin state");
    wait_for_consumer(&broker).await;
    let connection = broker.kafka().connect().await.expect("connect");
    let producer = connection.producer().build().await.expect("producer");
    let _ = producer
        .send(krafka::Record::new(
            TOPIC,
            br#"{"action_type":"reboot"}"#.to_vec(),
        ))
        .await
        .expect("send");
    send(&broker, Some("usable")).await;
    let committed = wait_until(|| broker.committed_offset(GROUP, TOPIC, 0) == Some(2)).await;
    admin.shutdown_workers().await;
    assert!(committed, "{:?}", broker.committed_offset(GROUP, TOPIC, 0));
    assert_eq!(admin.data.read().await.signal_ingress_rejections_total, 1);
    assert!(!states_of(&admin, "usable").is_empty());
}
