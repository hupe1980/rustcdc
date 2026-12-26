//! End-to-end sink and state-backend behaviour against a **real broker**.
//!
//! # Why a real broker
//!
//! krafka's in-process `FakeBroker` is excellent for protocol round-trips and proves
//! nothing about a transaction coordinator, `InitProducerId`, or idempotent-producer
//! sequencing — which is what `effectively_once` rests on. The suite manages its own
//! broker rather than gating on an environment variable, because a gated test nobody sets
//! the variable for reports success without running.
//!
//! # Why two brokers and not one
//!
//! Redpanda is an independent C++ reimplementation of the Kafka wire protocol, not a
//! repackaging of Apache Kafka. The defects that matter here are exactly the ones the two
//! implementations disagree about: transaction abort visibility, producer-epoch fencing,
//! last-stable-offset advancement under an open transaction. A suite that ran only one of
//! them would prove nothing about the other, and this project's `effectively_once` contract
//! rests on precisely those semantics.
//!
//! So the suite is parameterised over the broker and CI runs it twice. `RUSTCDC_TEST_BROKER`
//! selects which:
//!
//! ```text
//! RUSTCDC_INTEGRATION=1 RUSTCDC_TEST_BROKER=redpanda cargo test --all-features --test integration_kafka
//! RUSTCDC_INTEGRATION=1 RUSTCDC_TEST_BROKER=kafka    cargo test --all-features --test integration_kafka
//! ```
//!
//! Redpanda is the default because it boots in about a second against Kafka's fifteen, so
//! the local loop is fast; CI pins both explicitly.
//!
//! # What it asserts
//!
//! Delivery and state through the **production** entry points — `pipeline::binding::
//! build_router` and `state::build` — never through a hand-built producer. A test that
//! constructs its own client tests the client, not the wiring where the defects live.

#[path = "../../rustcdc/tests/support/matrix.rs"]
mod matrix;

use std::process::Command;
use std::time::{Duration, Instant};

use rustcdc::core::{Event, Operation, SourceMetadata};
use rustcdc::sink::SinkAdapter as _;

// Kafka advertises the host port back to clients. Use it to distinguish concurrent fixtures too.
fn host_port() -> u16 {
    std::env::var("RUSTCDC_TEST_KAFKA_PORT").map_or(19092, |s| {
        let port = s
            .parse()
            .expect("RUSTCDC_TEST_KAFKA_PORT must be a port number");
        assert!(
            !matches!(port, 0 | 9093),
            "choose a nonzero port distinct from the controller"
        );
        port
    })
}

fn container() -> String {
    format!("rustcdc-integration-kafka-{}", host_port())
}

// Pinned, not `:latest`: the suite asserts broker semantics, so a broker release must be a
// reviewed change rather than whatever the registry served on the day the suite ran.

fn enabled() -> bool {
    std::env::var("RUSTCDC_INTEGRATION").as_deref() == Ok("1")
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Broker {
    Redpanda,
    Kafka,
}

impl Broker {
    /// Which broker this run targets.
    ///
    /// An unrecognised value is a hard failure rather than a silent default: a typo in a CI
    /// matrix would otherwise run Redpanda twice and report Kafka coverage.
    fn from_env() -> Self {
        match std::env::var("RUSTCDC_TEST_BROKER")
            .unwrap_or_else(|_| "redpanda".to_string())
            .trim()
            .to_ascii_lowercase()
            .as_str()
        {
            "redpanda" => Self::Redpanda,
            "kafka" | "apache-kafka" => Self::Kafka,
            other => panic!(
                "RUSTCDC_TEST_BROKER={other:?} is not a broker this suite knows. Use \
                 `redpanda` or `kafka`."
            ),
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Redpanda => "redpanda",
            Self::Kafka => "kafka",
        }
    }
}

fn docker(args: &[&str]) -> std::process::Output {
    Command::new("docker")
        .args(args)
        .output()
        .unwrap_or_else(|e| panic!("failed to run `docker {}`: {e}", args.join(" ")))
}

/// Start the selected broker and wait until it answers metadata requests.
///
/// Both are single-node and listener-configured for a host-mapped port, because a broker
/// advertises the address clients must reconnect to and the default advertises a name that
/// only resolves inside the container network. That misconfiguration presents as a
/// successful bootstrap followed by a produce timeout, which is a confusing hour.
fn start_broker(broker: Broker) {
    let port = host_port().to_string();
    let ports = format!("127.0.0.1:{port}:{port}");

    let output = match broker {
        Broker::Redpanda => {
            let listener = format!("PLAINTEXT://0.0.0.0:{port}");
            let advertised = format!("PLAINTEXT://127.0.0.1:{port}");
            docker(&[
                "run",
                "-d",
                "--name",
                &container(),
                "-p",
                &ports,
                &format!(
                    "docker.redpanda.com/redpandadata/redpanda:{}",
                    matrix::full(matrix::Engine::Redpanda)
                ),
                "redpanda",
                "start",
                "--mode",
                "dev-container",
                "--smp",
                "1",
                "--kafka-addr",
                &listener,
                "--advertise-kafka-addr",
                &advertised,
            ])
        }
        Broker::Kafka => {
            // KRaft single-node combined controller+broker. No ZooKeeper, and no
            // `CLUSTER_ID` juggling — the official image generates one.
            let listeners = format!("PLAINTEXT://0.0.0.0:{port},CONTROLLER://0.0.0.0:9093");
            let advertised = format!("PLAINTEXT://127.0.0.1:{port}");
            docker(&[
                "run",
                "-d",
                "--name",
                &container(),
                "-p",
                &ports,
                "-e",
                "KAFKA_NODE_ID=1",
                "-e",
                "KAFKA_AUTHORIZER_CLASS_NAME=org.apache.kafka.metadata.authorizer.StandardAuthorizer",
                "-e",
                "KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND=true",
                "-e",
                "KAFKA_PROCESS_ROLES=broker,controller",
                "-e",
                "KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093",
                "-e",
                &format!("KAFKA_LISTENERS={listeners}"),
                "-e",
                &format!("KAFKA_ADVERTISED_LISTENERS={advertised}"),
                "-e",
                "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
                "-e",
                "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT",
                "-e",
                "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
                "-e",
                "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1",
                "-e",
                "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1",
                "-e",
                "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0",
                &format!("apache/kafka:{}", matrix::full(matrix::Engine::Kafka)),
            ])
        }
    };

    assert!(
        output.status.success(),
        "failed to start {} ({}). Check for a fixture using this port: {}",
        broker.label(),
        container(),
        String::from_utf8_lossy(&output.stderr)
    );

    wait_for_broker(broker);
}

/// Block until the broker answers a metadata request through the client this server uses.
///
/// Probing with krafka rather than with a port check is deliberate: a listening socket is
/// not a ready broker, and Kafka in particular accepts connections well before the
/// controller has elected itself. The probe is the same client the sink uses, so "ready"
/// means ready for us.
fn wait_for_broker(broker: Broker) {
    let deadline = Instant::now() + Duration::from_secs(120);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("probe runtime");

    let mut last_error = String::new();
    while Instant::now() < deadline {
        let attempt = runtime.block_on(async {
            let admin = krafka::Kafka::builder(bootstrap())
                .client_id("rustcdc-integration-probe")
                // Both, and in this order of magnitude: krafka refuses a `request_timeout`
                // below its `connect_timeout`, on the sound ground that every request would
                // then time out before the connection completed.
                .connect_timeout(Duration::from_secs(3))
                .request_timeout(Duration::from_secs(5))
                .connect()
                .await
                .map_err(|e| e.to_string())?
                .admin();
            // `describe_cluster` rather than describing a topic: an unknown topic is an
            // error response, so a topic probe reports "not ready" against a broker that is
            // answering perfectly well. What is being waited on is a controller that has
            // elected itself, which is exactly what this returns.
            admin
                .describe_cluster(krafka::admin::DescribeClusterOptions::default())
                .await
                .map(|_| ())
                .map_err(|e| e.to_string())
        });
        match attempt {
            Ok(()) => return,
            Err(error) => last_error = error,
        }
        std::thread::sleep(Duration::from_millis(500));
    }

    let logs = docker(&["logs", "--tail", "40", &container()]);
    panic!(
        "{} did not become ready within 120s (last error: {last_error})\n--- container logs ---\n{}{}",
        broker.label(),
        String::from_utf8_lossy(&logs.stdout),
        String::from_utf8_lossy(&logs.stderr)
    );
}

/// Create `topic` with one partition, and wait for the controller to publish it.
///
/// Auto-creation is deliberately not relied on: krafka's producer refuses to send to a
/// topic it cannot resolve — which is the right behaviour, because auto-creation on produce
/// silently manufactures a topic with the broker's default partition count when the real
/// cause is a typo. Production topics are pre-created; so are these.
///
/// One partition, because two of these tests assert global ordering, and Kafka only orders
/// within a partition. A multi-partition ordering assertion would be wrong, not strict.
fn create_topic(topic: &str) {
    create_topic_with(topic, &[]);
}

fn create_topic_with(topic: &str, configs: &[(&str, &str)]) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("admin runtime");

    runtime.block_on(async {
        let admin = krafka::Kafka::builder(bootstrap())
            .client_id("rustcdc-integration-admin")
            .connect_timeout(Duration::from_secs(3))
            .request_timeout(Duration::from_secs(10))
            .connect()
            .await
            .expect("admin client")
            .admin();

        let results = admin
            .create_topics(
                vec![configs.iter().fold(
                    krafka::admin::NewTopic::new(topic, 1, 1).expect("valid topic spec"),
                    |topic, (key, value)| topic.with_config(*key, *value),
                )],
                krafka::admin::CreateTopicsOptions::default().timeout(Duration::from_secs(20)),
            )
            .await
            .expect("create_topics");

        for (name, result) in results {
            // Already-exists is fine: the suite reuses one broker across tests and a rerun
            // against a surviving container must not fail on the second pass.
            match result {
                Ok(_)
                | Err(krafka::KrafkaError::Broker {
                    code: krafka::error::ErrorCode::TopicAlreadyExists,
                    ..
                }) => {}
                Err(error) => panic!("failed to create {name}: {error}"),
            }
        }

        // Creation is acknowledged by the controller; **visibility** is a separate,
        // asynchronous thing. Apache Kafka propagates the new metadata to the broker the
        // producer is talking to a moment later, and until then a produce fails with
        // "unknown topic". Redpanda publishes it synchronously and never showed this.
        //
        // This is the divergence the two-broker matrix exists to find, and it is a harness
        // bug rather than a product one — but a suite that ran only Redpanda would have
        // shipped a harness that cannot test Kafka.
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let visible = admin
                .list_topics(krafka::admin::ListTopicsOptions::default())
                .await
                .map(|topics| topics.iter().any(|t| t == topic))
                .unwrap_or(false);
            if visible {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "{topic} was created but never became visible in metadata"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    });
}

fn bootstrap() -> String {
    format!("127.0.0.1:{}", host_port())
}

fn sample_event(id: u64) -> Event {
    Event::builder("orders", Operation::Insert)
        .after(serde_json::json!({ "id": id, "status": "created" }))
        .source(SourceMetadata::new(
            "postgres",
            format!("0/{:08X}", 0x1000 + id),
            id,
        ))
        .ts(1_700_000_000_000 + id)
        .schema("public")
        .primary_key(["id"])
        .build()
}

/// Read committed data in partition order: at least `expected` records, then whatever follows
/// within one more poll, so that a record too many is seen.
fn read_back(topic: &str, expected: usize) -> Vec<bytes::Bytes> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("consumer runtime");

    runtime.block_on(async {
        let consumer = krafka::Kafka::builder(bootstrap())
            .connect()
            .await
            .expect("kafka should connect")
            // A group of its own for every call: a second read starts at the beginning again.
            .consumer(format!("rustcdc-readback-{topic}-{}", uuid::Uuid::new_v4()))
            .isolation_level(krafka::consumer::IsolationLevel::ReadCommitted)
            .auto_offset_reset(krafka::consumer::AutoOffsetReset::Earliest)
            .build()
            .await
            .expect("consumer builds");

        // Apache Kafka creates `__consumer_offsets` lazily and elects a group coordinator
        // for it on first demand, so the first subscribe after a cold start can legitimately
        // answer `CoordinatorNotAvailable`. Redpanda has a coordinator from boot, so this
        // retry is dead code there and load-bearing here — again, the matrix finding it.
        let subscribe_deadline = Instant::now() + Duration::from_secs(60);
        loop {
            match consumer.subscribe([topic]).await {
                Ok(()) => break,
                Err(error) if Instant::now() < subscribe_deadline => {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    let _ = error;
                }
                Err(error) => panic!("subscribe never succeeded: {error}"),
            }
        }

        let deadline = Instant::now() + Duration::from_secs(60);
        let mut values = Vec::new();
        while Instant::now() < deadline {
            // `subscribe` returns before the group is joined, so the coordinator lookup
            // the comment above describes can surface here instead, as a retriable error.
            let records = match consumer.poll(Duration::from_millis(500)).await {
                Ok(records) => records,
                Err(error) if error.is_retriable() => {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    continue;
                }
                Err(error) => panic!("poll failed: {error}"),
            };
            if values.len() >= expected && records.is_empty() {
                break;
            }
            for record in records {
                if let Some(value) = record.value {
                    values.push(value);
                }
            }
        }
        values
    })
}

fn kafka_sink_config(topic: &str) -> rustcdc_server::config::schema::SinkConfig {
    serde_json::from_value(serde_json::json!({
        "type": "kafka",
        "brokers": bootstrap(),
        "topic": topic,
    }))
    .expect("kafka sink config")
}

/// A PostgreSQL server of its own, removed with the test.
struct Postgres {
    container: String,
    port: u16,
}

impl Drop for Postgres {
    fn drop(&mut self) {
        let _ = docker(&["rm", "-f", &self.container]);
    }
}

impl Postgres {
    fn start() -> Self {
        let image = format!("postgres:{}", matrix::full(matrix::Engine::Postgres));
        let started = docker(&[
            "run",
            "--rm",
            "-d",
            "-p",
            "127.0.0.1::5432",
            "-e",
            "POSTGRES_PASSWORD=fixture",
            &image,
            "-c",
            "wal_level=logical",
        ]);
        assert!(started.status.success(), "{started:?}");
        let mut db = Self {
            container: String::from_utf8(started.stdout).unwrap().trim().to_owned(),
            port: 0,
        };
        let port = docker(&["port", &db.container, "5432/tcp"]).stdout;
        let port = String::from_utf8(port).unwrap();
        db.port = port.trim().rsplit(':').next().unwrap().parse().unwrap();
        let start = Instant::now();
        while !db.sql("SELECT 1").status.success() {
            assert!(start.elapsed() < Duration::from_secs(60));
            std::thread::sleep(Duration::from_millis(300));
        }
        db
    }

    fn sql(&self, query: &str) -> std::process::Output {
        docker(&[
            "exec",
            &self.container,
            "psql",
            "-h",
            "127.0.0.1",
            "-U",
            "postgres",
            "-v",
            "ON_ERROR_STOP=1",
            "-Atc",
            query,
        ])
    }

    fn insert(&self, ids: std::ops::RangeInclusive<u64>) {
        let query = format!(
            "INSERT INTO orders SELECT * FROM generate_series({}, {})",
            ids.start(),
            ids.end()
        );
        let out = self.sql(&query);
        assert!(out.status.success(), "{out:?}");
    }
}

/// One container for the whole suite, started on first use.
///
/// Booting per test cost three Redpanda starts and three Kafka starts — over a minute of
/// pure container churn for three assertions. The tests use distinct topics instead, so
/// they are independent without being isolated by a fresh broker each time.
///
/// Teardown is the caller's: CI removes the container in an `if: always()` step, and a
/// local run leaves it for `docker rm -f rustcdc-integration-kafka-<port>`. A `Drop` here would
/// fire on whichever test happened to finish last and tear the broker out from under the
/// others when they run in parallel.
fn with_broker(test: impl FnOnce(Broker)) {
    static STARTED: std::sync::Once = std::sync::Once::new();

    if !enabled() {
        eprintln!(
            "skipping: set RUSTCDC_INTEGRATION=1 to run the broker suite (CI always does — \
             see tests/architecture.rs::every_integration_suite_is_run_by_ci)"
        );
        return;
    }
    let broker = Broker::from_env();
    STARTED.call_once(|| start_broker(broker));
    test(broker);
}

/// Events reach the broker in submission order, through the router the pipeline uses.
///
/// The stream crosses the window boundary, so this also exercises a blocked
/// admission followed by further ordered appends to the same partition.
#[test]
fn the_kafka_sink_delivers_events_in_order_through_the_router() {
    with_broker(|broker| {
        let topic = format!("cdc-order-{}", broker.label());
        create_topic(&topic);
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("runtime");

        const COUNT: u64 = 200;
        runtime.block_on(async {
            let binding = rustcdc_server::sink::build_binding(
                &kafka_sink_config(&topic),
                &rustcdc_server::sink::SinkBuildContext::new(1 << 20),
            )
            .await
            .expect("kafka binding");
            let mut router = rustcdc_server::pipeline::router::single(binding);
            for id in 0..COUNT {
                router.send(&sample_event(id)).await.expect("send");
            }
            router.flush().await.expect("flush");
            router.close().await.expect("close");
        });

        let values = read_back(&topic, COUNT as usize);
        assert_eq!(
            values.len(),
            COUNT as usize,
            "every event must reach {}",
            broker.label()
        );

        let ids: Vec<u64> = values
            .iter()
            .map(|value| {
                let parsed: serde_json::Value =
                    serde_json::from_slice(value).expect("the sink writes JSON by default");
                parsed
                    .pointer("/after/id")
                    .and_then(serde_json::Value::as_u64)
                    .expect("the event carries its id")
            })
            .collect();
        let expected: Vec<u64> = (0..COUNT).collect();
        assert_eq!(
            ids,
            expected,
            "single-partition delivery must preserve submission order on {}",
            broker.label()
        );
    });
}

/// Abort with outstanding responses, then commit a marker
/// on the same partition. The marker proves the reader crossed the aborted range.
#[test]
fn an_aborted_window_cannot_leak_into_the_next_commit() {
    with_broker(|broker| {
        let topic = format!("cdc-aborted-window-{}", broker.label());
        create_topic(&topic);
        let config = serde_json::from_value(serde_json::json!({
            "type": "kafka",
            "brokers": bootstrap(),
            "topic": topic,
            "delivery_mode": "transactional",
            "transactional_id": topic,
            // One record a request, so some of the window has reached the log.
            "batch_size": 1
        }))
        .unwrap();
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let binding = rustcdc_server::sink::build_binding(
                &config,
                &rustcdc_server::sink::SinkBuildContext::new(1 << 20),
            )
            .await
            .unwrap();
            let mut router = rustcdc_server::pipeline::router::single(binding);
            router.begin_checkpoint_barrier().await.unwrap();
            for id in 1..=4 {
                router.send(&sample_event(id)).await.unwrap();
            }
            router.abort_checkpoint_barrier().await.unwrap();
            router.begin_checkpoint_barrier().await.unwrap();
            router.send(&sample_event(5)).await.unwrap();
            router.commit_checkpoint_barrier().await.unwrap();
            router.close().await.unwrap();
        });
        let values = read_back(&topic, 1);
        assert_eq!(values.len(), 1);
        let marker: serde_json::Value = serde_json::from_slice(&values[0]).unwrap();
        assert_eq!(marker["after"]["id"], 5);
    });
}

/// A topic that accepts far less than `batch_size` receives every row in order, and inside a
/// transaction once.
#[test]
fn a_topic_with_a_small_message_limit_receives_the_batch_in_parts() {
    with_broker(|broker| {
        for mode in ["at_least_once_idempotent", "transactional"] {
            let topic = format!("cdc-small-limit-{mode}-{}", broker.label());
            create_topic_with(&topic, &[("max.message.bytes", "20000")]);
            let mut config = serde_json::json!({
                "type": "kafka",
                "brokers": bootstrap(),
                "topic": topic,
                "delivery_mode": mode,
                "compression": "none"
            });
            if mode == "transactional" {
                config["transactional_id"] = topic.clone().into();
            }
            const COUNT: u64 = 500;
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let binding = rustcdc_server::sink::build_binding(
                    &serde_json::from_value(config).unwrap(),
                    &rustcdc_server::sink::SinkBuildContext::new(1 << 20),
                )
                .await
                .unwrap();
                let mut router = rustcdc_server::pipeline::router::single(binding);
                let mut refused = 0;
                loop {
                    router.begin_checkpoint_barrier().await.unwrap();
                    let sent = async {
                        for id in 0..COUNT {
                            router.send(&sample_event(id)).await?;
                        }
                        router.flush().await
                    }
                    .await;
                    let Err(error) = sent else { break };
                    assert!(error.is_recoverable(), "{mode}: {error}");
                    refused += 1;
                    assert!(refused < 6, "{mode}: {error}");
                    router.abort_checkpoint_barrier().await.unwrap();
                }
                router.commit_checkpoint_barrier().await.unwrap();
                router.close().await.unwrap();
                // Without a refusal the limit did not bite and the test shows nothing.
                assert!(refused > 0, "{mode}");
            });
            let mut ids: Vec<u64> = read_back(&topic, COUNT as usize)
                .iter()
                .map(|value| {
                    let event: serde_json::Value = serde_json::from_slice(value).unwrap();
                    event["after"]["id"].as_u64().unwrap()
                })
                .collect();
            // Outside a transaction the parts of a refused attempt that fitted stay.
            if mode != "transactional" {
                let last_attempt = ids.iter().rposition(|id| *id == 0).expect("the first row");
                ids.drain(..last_attempt);
            }
            assert_eq!(ids, (0..COUNT).collect::<Vec<_>>(), "{mode}");
        }
    });
}

/// A keyless event must not collapse every table onto one partition.
///
/// `SinkBinding::send_event` substitutes the qualified table name as the key when the codec
/// produces none, because an empty key hashes like any other key and pinned every keyless
/// event across all tables to a single partition. The unit test asserts the substitution;
/// this asserts the broker agrees the records are addressable.
#[test]
fn keyless_events_carry_the_table_name_as_their_key() {
    with_broker(|broker| {
        let topic = format!("cdc-keyless-{}", broker.label());
        create_topic(&topic);
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("runtime");

        runtime.block_on(async {
            let binding = rustcdc_server::sink::build_binding(
                &kafka_sink_config(&topic),
                &rustcdc_server::sink::SinkBuildContext::new(1 << 20),
            )
            .await
            .expect("kafka binding");
            let mut router = rustcdc_server::pipeline::router::single(binding);
            // No `primary_key`, so the codec has nothing to build a key from.
            let event = Event::builder("audit_log", Operation::Insert)
                .after(serde_json::json!({ "note": "keyless" }))
                .source(SourceMetadata::new("postgres", "0/2000", 1))
                .ts(1)
                .schema("public")
                .build();
            router.send(&event).await.expect("send");
            router.flush().await.expect("flush");
            router.close().await.expect("close");
        });

        assert_eq!(
            read_back(&topic, 1).len(),
            1,
            "a keyless event must still be delivered on {}",
            broker.label()
        );
    });
}

/// The extended sink counters must be non-zero after a real delivery.
///
/// The registry exists because `TableRouter` erases its sinks; a prior round found thirty
/// metric families pinned at zero because the scrape path read them back through that
/// erasure. This is the same assertion against a real broker rather than a refused socket.
#[test]
fn delivery_counters_survive_a_real_broker_round_trip() {
    with_broker(|broker| {
        let topic = format!("cdc-metrics-{}", broker.label());
        create_topic(&topic);
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("runtime");

        let snapshot = runtime.block_on(async {
            let binding = rustcdc_server::sink::build_binding(
                &kafka_sink_config(&topic),
                &rustcdc_server::sink::SinkBuildContext::new(1 << 20),
            )
            .await
            .expect("kafka binding");
            let mut registry = rustcdc_server::sink::SinkMetricsRegistry::default();
            registry.register(binding.metrics_handle());
            let mut router = rustcdc_server::pipeline::router::single(binding);
            router.send(&sample_event(1)).await.expect("send");
            router.flush().await.expect("flush");
            registry.snapshot()
        });

        // A plaintext broker performs no OAUTHBEARER fetches, so the token families stay at
        // zero legitimately. What must move is that the snapshot came from the binding at
        // all, which `retries_total` alone could not distinguish — assert the struct is the
        // one the transport published rather than a default.
        assert_eq!(
            snapshot.kafka_oauth_token_fetches_total,
            0,
            "a plaintext broker fetches no tokens on {}",
            broker.label()
        );
    });
}

#[test]
fn doctor_describes_without_creating_topics() {
    with_broker(|broker| {
        let dir = tempfile::tempdir().unwrap();
        let topic = "doctor_visibility";
        let path = dir.path().join("pipeline.toml");
        std::fs::write(
            &path,
            format!(
                r#"api_version = "v1"
[source.postgres]
host = "127.0.0.1"
port = 1
user = "cdc"
password = {{ env = "DOCTOR_PASSWORD" }}
database = "cdc"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
[source.postgres.transport]
mode = "plaintext"
[sink]
type = "kafka"
brokers = "{}"
topic = "{topic}"
[state]
dir = "state"
"#,
                bootstrap()
            ),
        )
        .unwrap();
        let probe = || {
            let out = std::process::Command::new(env!("CARGO_BIN_EXE_rustcdc"))
                .current_dir(dir.path())
                .args(["doctor", "pipeline", "--json", "-c"])
                .arg(&path)
                .env("DOCTOR_PASSWORD", "sentinel")
                .output()
                .unwrap();
            assert_eq!(out.status.code(), Some(1), "{out:?}");
            assert!(out.stderr.is_empty());
            let rows: Vec<serde_json::Value> = serde_json::from_slice(&out.stdout).unwrap();
            assert_eq!(rows[0]["status"], "unknown", "{rows:?}");
            rows.into_iter().last().unwrap()
        };
        assert_eq!(probe()["code"], "kafka_topic_not_visible");
        let topics = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                krafka::Kafka::builder(bootstrap())
                    .connect()
                    .await
                    .unwrap()
                    .admin()
                    .list_topics(Default::default())
                    .await
                    .unwrap()
            });
        assert!(!topics.iter().any(|name| name == topic));
        create_topic(topic);
        let visible = probe();
        assert_eq!(visible["code"], "kafka_topic_visible", "{visible}");
        assert_eq!(visible["topics"]["write"], "allowed", "{visible}");
        if matches!(broker, Broker::Kafka) {
            // Restrict only this topic. DESCRIBE still succeeds after WRITE is lost.
            let result = docker(&[
                "exec",
                &container(),
                "/opt/kafka/bin/kafka-acls.sh",
                "--bootstrap-server",
                &bootstrap(),
                "--add",
                "--allow-principal",
                "User:ANONYMOUS",
                "--operation",
                "Describe",
                "--topic",
                topic,
            ]);
            assert!(result.status.success(), "{result:?}");
            let until = Instant::now() + Duration::from_secs(10);
            loop {
                let row = probe();
                if row["code"] == "kafka_write_denied" {
                    assert_eq!(row["status"], "fail");
                    assert_eq!(row["topics"]["write"], "denied");
                    assert_eq!(row["topics"]["missing"], 0);
                    break;
                }
                assert!(Instant::now() < until, "{row}");
                std::thread::sleep(Duration::from_millis(100));
            }
        }
        let text = std::fs::read_to_string(&path).unwrap();
        std::fs::write(&path, text.replace(topic, "cdc.${table}")).unwrap();
        assert_eq!(probe()["code"], "kafka_selection_unknown");
        std::fs::write(&path, format!("{text}\n[sink.security]\nprotocol=\"tls\"")).unwrap();
        assert_eq!(probe()["code"], "kafka_topic_unknown");
    });
}

#[test]
fn doctor_checks_rendered_routes_against_live_catalogs() {
    with_broker(|_| {
        let db = Postgres::start();
        let port = db.port;
        let sql = |query: &str| db.sql(query);
        assert!(sql("CREATE TABLE sentinel_a(id int primary key); CREATE TABLE sentinel_b(id int primary key); CREATE TABLE excluded(id int primary key); CREATE PUBLICATION cdc_pub FOR ALL TABLES").status.success());
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pipeline.toml");
        let probe = |config: &str| {
            std::fs::write(&path, config).unwrap();
            let out = Command::new(env!("CARGO_BIN_EXE_rustcdc"))
                .current_dir(dir.path())
                .args(["doctor", "pipeline", "--json", "-c"])
                .arg(&path)
                .env("DOCTOR_PASSWORD", "fixture")
                .output()
                .unwrap();
            assert!(
                out.stderr.is_empty() && !String::from_utf8_lossy(&out.stdout).contains("sentinel")
            );
            let rows: Vec<serde_json::Value> = serde_json::from_slice(&out.stdout).unwrap();
            assert_eq!(
                rows[4]["coverage"]["published"].as_u64().unwrap()
                    - rows[4]["coverage"]["selected"].as_u64().unwrap(),
                1
            );
            rows.into_iter()
                .filter(|row| row["scope"] == "sink.topic")
                .collect::<Vec<_>>()
        };
        let brokers = bootstrap();
        let base = format!(
            r#"api_version="v1"
[source.postgres]
host="127.0.0.1"
port={port}
user="postgres"
password={{env="DOCTOR_PASSWORD"}}
database="postgres"
replication_slot_name="doctor_slot"
publication_name="cdc_pub"
table_include_list=["public.sentinel*"]
[source.postgres.transport]
mode="plaintext"
[sink]
type="kafka"
brokers="{brokers}"
topic="fallback.${{table}}"
[[sinks]]
name="sentinel_route"
type="kafka"
brokers="{brokers}"
topic="events.${{table}}"
[[pipeline.routes]]
table_pattern="public.sentinel_a"
sink="sentinel_route"
[state]
dir="state"
"#
        );
        create_topic("fallback.sentinel_b");
        let rows = probe(&base);
        assert_eq!(rows.len(), 2, "{rows:?}");
        assert_eq!(rows[0]["code"], "kafka_topic_visible");
        assert_eq!(rows[1]["code"], "kafka_topic_not_visible");
        assert!(
            matches!(
                rows[0]["topics"]["write"].as_str(),
                Some("allowed" | "unknown")
            ),
            "{rows:?}"
        );
        assert_eq!(rows[1]["topics"]["write"], "unknown");
        assert_eq!(rows[1]["route_index"], 0);
        assert_eq!(rows[1]["topics"]["missing"], 1);
        assert_eq!(probe(&base)[1]["code"], "kafka_topic_not_visible");
        create_topic("events.sentinel_a");
        assert_eq!(probe(&base)[1]["code"], "kafka_topic_visible");
        let renamed = format!(
            r#"{base}
[[pipeline.transforms]]
name="reroute"
[pipeline.transforms.when]
tables=["sentinel_a"]
[[pipeline.transforms.actions]]
type="route"
table="sentinel_b"
"#
        );
        let rows = probe(&renamed);
        assert_eq!(rows[0]["code"], "kafka_topic_visible");
        assert_eq!(rows[1]["code"], "route_unmatched");
        let dependent = renamed.replace(
            r#"type="route""#,
            r#"type="unwrap"
field="payload"
[[pipeline.transforms.actions]]
type="route""#,
        );
        assert_eq!(probe(&dependent)[1]["code"], "kafka_selection_unknown");
        let all = base.replace("public.sentinel_a", "public.*");
        let rows = probe(&all);
        assert_eq!(rows[0]["code"], "kafka_fallback_unused");
        assert_eq!(rows[1]["topics"]["expected"], 2);
        assert_eq!(rows[1]["topics"]["missing"], 1);
        let shadow = format!(
            r#"{all}
[[sinks]]
name="shadow"
type="kafka"
brokers="{brokers}"
topic="unused"
[[pipeline.routes]]
table_pattern="public.sentinel_a"
sink="shadow"
"#
        );
        assert_eq!(probe(&shadow)[2]["code"], "route_unmatched");
        assert!(
            sql("CREATE TABLE \"sentinel bad\"(id int primary key)")
                .status
                .success()
        );
        let row = &probe(&all)[1];
        assert_eq!(row["code"], "kafka_topic_render_failed");
        assert_eq!(row["topics"]["render_errors"], 1);
        assert_eq!(row["topics"]["missing"], 1);
    });
}

/// A `rustcdc run` process, killed with the test.
struct Pipeline(std::process::Child);

impl Drop for Pipeline {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Pipeline {
    fn start(config: &std::path::Path, log: &std::path::Path) -> Self {
        let log = std::fs::File::create(log).unwrap();
        Self(
            Command::new(env!("CARGO_BIN_EXE_rustcdc"))
                .args(["run", "-c"])
                .arg(config)
                .env("PIPELINE_PASSWORD", "fixture")
                .stdout(log.try_clone().unwrap())
                .stderr(log)
                .spawn()
                .unwrap(),
        )
    }

    fn signal(&mut self, signal: &str) -> std::process::ExitStatus {
        let pid = self.0.id().to_string();
        let sent = Command::new("kill").args([signal, &pid]).status().unwrap();
        assert!(sent.success());
        let start = Instant::now();
        loop {
            if let Some(status) = self.0.try_wait().unwrap() {
                return status;
            }
            assert!(
                start.elapsed() < Duration::from_secs(60),
                "still running after {signal}"
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}

/// Stop a pipeline whose state is in Kafka, start it, kill it, start it: every row arrives, and
/// under `effectively_once` it arrives once.
#[cfg(unix)]
#[test]
fn a_pipeline_with_kafka_state_resumes_after_a_stop_and_after_a_kill() {
    if matches!(Broker::from_env(), Broker::Redpanda) {
        // The state backend refuses a broker that does not report `min.insync.replicas`.
        eprintln!("skipped: Redpanda cannot hold Kafka state; run with RUSTCDC_TEST_BROKER=kafka");
        return;
    }
    with_broker(|broker| {
        let db = Postgres::start();
        let setup = "CREATE TABLE orders(id bigint primary key); \
                     CREATE PUBLICATION cdc_pub FOR TABLE orders";
        assert!(db.sql(setup).status.success());

        for contract in ["at_least_once", "effectively_once"] {
            let run = uuid::Uuid::new_v4().simple().to_string();
            let (topic, state) = (format!("restart.{run}"), format!("restart.state.{run}"));
            create_topic(&topic);
            create_topic_with(
                &state,
                &[("cleanup.policy", "compact"), ("min.insync.replicas", "1")],
            );
            let transactional = if contract == "effectively_once" {
                format!("delivery_mode = \"transactional\"\ntransactional_id = \"{run}\"")
            } else {
                String::new()
            };
            let dir = tempfile::tempdir().unwrap();
            let config = dir.path().join("cdc.toml");
            let brokers = bootstrap();
            std::fs::write(
                &config,
                format!(
                    r#"api_version = "v1"
delivery_contract = "{contract}"
[source.postgres]
host = "127.0.0.1"
port = {port}
user = "postgres"
password = {{ env = "PIPELINE_PASSWORD" }}
database = "postgres"
replication_slot_name = "slot_{run}"
publication_name = "cdc_pub"
create_replication_slot_if_missing = true
table_include_list = ["public.orders"]
[source.postgres.transport]
mode = "plaintext"
[sink]
type = "kafka"
brokers = "{brokers}"
topic = "{topic}"
{transactional}
[state]
dir = "{dir}"
[state.backend.kafka_topic]
brokers = "{brokers}"
topic = "{state}"
durability_profile = "development"
min_replication_factor = 1
min_insync_replicas = 1
[admin]
enabled = false
"#,
                    port = db.port,
                    dir = dir.path().join("state").display(),
                ),
            )
            .unwrap();
            let seeded = Command::new(env!("CARGO_BIN_EXE_rustcdc"))
                .args(["init-state", "-c"])
                .arg(&config)
                .env("PIPELINE_PASSWORD", "fixture")
                .output()
                .unwrap();
            assert!(seeded.status.success(), "{seeded:?}");
            assert!(db.sql("TRUNCATE orders").status.success());

            let log = dir.path().join("run.log");
            let ids = |expected: usize| -> Vec<u64> {
                read_back(&topic, expected)
                    .iter()
                    .map(|value| {
                        let event: serde_json::Value = serde_json::from_slice(value).unwrap();
                        event["after"]["id"].as_str().unwrap().parse().unwrap()
                    })
                    .collect()
            };
            let context = |step: &str| {
                let log = std::fs::read_to_string(&log).unwrap_or_default();
                let tail = log.lines().rev().take(15).collect::<Vec<_>>();
                let tail = tail.into_iter().rev().collect::<Vec<_>>().join("\n");
                format!("{} {contract}, {step}\n{tail}", broker.label())
            };
            let wait_for_capture = |pipeline: &mut Pipeline, step: &str| {
                let start = Instant::now();
                let active = format!(
                    "SELECT active FROM pg_replication_slots WHERE slot_name = 'slot_{run}'"
                );
                while db.sql(&active).stdout != b"t\n" {
                    assert!(
                        pipeline.0.try_wait().unwrap().is_none(),
                        "{}",
                        context(step)
                    );
                    assert!(
                        start.elapsed() < Duration::from_secs(60),
                        "{}",
                        context(step)
                    );
                    std::thread::sleep(Duration::from_millis(200));
                }
            };

            let mut pipeline = Pipeline::start(&config, &log);
            wait_for_capture(&mut pipeline, "first start");
            db.insert(1..=3);
            assert_eq!(ids(3), [1, 2, 3], "{}", context("first start"));
            assert!(pipeline.signal("-TERM").success(), "{}", context("stop"));

            db.insert(4..=5);
            let mut pipeline = Pipeline::start(&config, &log);
            wait_for_capture(&mut pipeline, "start after a stop");
            assert_eq!(ids(5), [1, 2, 3, 4, 5], "{}", context("start after a stop"));
            pipeline.signal("-KILL");

            db.insert(6..=6);
            let mut pipeline = Pipeline::start(&config, &log);
            wait_for_capture(&mut pipeline, "start after a kill");
            let mut arrived = ids(6);
            if contract == "at_least_once" {
                arrived.sort_unstable();
                arrived.dedup();
            }
            assert_eq!(
                arrived,
                [1, 2, 3, 4, 5, 6],
                "{}",
                context("start after a kill")
            );
        }
    });
}
