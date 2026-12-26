use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use krafka::admin::{AclOperation, AclOperations, DescribeTopicsOptions};
use krafka::auth::AuthConfig;
use krafka::error::ErrorCode;
use krafka::producer::{
    Acks, DeliveryHandle, Producer, ProducerBuilder, RecordMetadata, TransactionalProducer,
};
use krafka::{CloseOptions, Kafka, KafkaBuilder, KrafkaError, Record};
use rustcdc::core::Error as RtError;
use tokio::sync::Mutex;

use crate::config::schema::{KafkaDeliveryMode, KafkaRecordHeaders, KafkaSinkConfig};
use crate::error::AppError;
use crate::topic::{QualifiedTable, TopicResolveError, TopicResolver, TopicTemplate};

use super::SinkDeliveryGuarantee;

enum KafkaProducerClient {
    Idempotent(Box<Producer>),
    Transactional(Arc<TransactionalProducer>),
}

/// Transactional checkpoint barrier state machine.
///
/// For transactional Kafka producers, the barrier lifecycle is:
/// 1. `NotActive`: Normal state (ready to begin new barrier)
/// 2. `Active`: Between `begin_checkpoint_barrier` and commit/abort
/// 3. `Closed`: Sink is closed or producer failed catastrophically
///
/// This enum makes state transitions explicit and prevents confusion from boolean flags.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BarrierState {
    /// No transaction in progress; ready to begin() a new barrier
    NotActive,
    /// Transaction active; between `begin_checkpoint_barrier` and commit/abort
    Active,
    /// Sink is closed or in error state; no further barriers permitted
    Closed,
}

#[derive(Debug)]
struct BarrierStateMachine {
    state: BarrierState,
    /// Whether the producer's Kafka transaction has been opened inside this barrier.
    ///
    /// Opened on the first record rather than at `begin`, because a barrier can carry no
    /// records — a route that received nothing in this batch — and Kafka refuses to commit
    /// a transaction that added no partition (`INVALID_TXN_STATE` under transaction
    /// version 1). krafka sends `EndTxn` regardless, so an empty barrier is ended here,
    /// without one. Pinned by `an_empty_barrier_commits_without_a_kafka_transaction`.
    txn_open: bool,
}

impl BarrierStateMachine {
    fn new() -> Self {
        Self {
            state: BarrierState::NotActive,
            txn_open: false,
        }
    }

    /// Open the producer's transaction for this barrier if no record has yet.
    fn open_txn(&mut self, producer: &TransactionalProducer) -> Result<(), KrafkaError> {
        if !self.txn_open {
            producer.begin()?;
            self.txn_open = true;
        }
        Ok(())
    }

    #[cfg(test)]
    fn state(&self) -> BarrierState {
        self.state
    }

    fn ensure_can_begin(&self) -> rustcdc::core::Result<()> {
        if self.state != BarrierState::NotActive {
            return Err(RtError::StateError(format!(
                "cannot begin checkpoint barrier: state is {:?} (expected NotActive)",
                self.state
            )));
        }
        Ok(())
    }

    fn ensure_can_commit(&self) -> rustcdc::core::Result<()> {
        if self.state != BarrierState::Active {
            return Err(RtError::StateError(format!(
                "cannot commit checkpoint barrier: state is {:?} (expected Active)",
                self.state
            )));
        }
        Ok(())
    }

    fn is_active(&self) -> bool {
        self.state == BarrierState::Active
    }

    fn mark_active(&mut self) {
        self.state = BarrierState::Active;
    }

    fn mark_not_active(&mut self) {
        self.state = BarrierState::NotActive;
    }

    fn mark_closed(&mut self) {
        self.state = BarrierState::Closed;
    }
}

/// A share in the sink's Kafka transaction.
///
/// This is what makes end-to-end exactly-once possible. The source position is not a Kafka
/// consumer offset, so `send_offsets` does not apply; the only way to make
/// the data and the durable position atomic is to write the checkpoint record into the
/// *same* producer transaction as the data. That requires one producer, shared — which is
/// what this hands out.
///
/// Both halves are needed and neither is sufficient alone. The producer is what the
/// checkpoint record is sent through; the barrier is how the state writer knows whether a
/// transaction is already open, and therefore whether to join it or to open its own. A
/// state write outside the batch loop — bootstrap seeding, a schema-history flush during
/// startup — still needs its own transaction.
#[derive(Clone)]
pub struct KafkaTransactionHandle {
    producer: Arc<TransactionalProducer>,
    barrier: Arc<Mutex<BarrierStateMachine>>,
}

impl KafkaTransactionHandle {
    /// Send a record through the shared producer, joining an open transaction if there is
    /// one and opening a private one if there is not.
    ///
    /// Returns `true` when the record joined the caller's transaction, meaning it is *not*
    /// durable until that transaction commits.
    pub(crate) async fn send_in_transaction(
        &self,
        topic: &str,
        key: &[u8],
        payload: &[u8],
    ) -> Result<bool, AppError> {
        // Held across the send so a barrier cannot commit underneath a record that has not
        // reached the accumulator yet — that record would land in the *next* transaction
        // while this one's commit claimed it.
        let mut barrier = self.barrier.lock().await;
        let joined = barrier.is_active();

        let began = if joined {
            barrier.open_txn(&self.producer)
        } else {
            self.producer.begin()
        };
        began.map_err(|e| {
            AppError::Other(format!("failed to begin kafka state transaction: {e}"))
        })?;

        let record =
            Record::new(topic, Bytes::copy_from_slice(payload)).key(Bytes::copy_from_slice(key));
        let result = self.producer.send(record).await;

        let metadata = match result {
            Ok(metadata) => metadata,
            Err(error) => {
                if !joined {
                    // Best-effort: a fenced producer cannot abort either, and the send
                    // error is the one worth surfacing.
                    if let Err(abort_err) = self.producer.abort().await {
                        tracing::warn!(
                            error = %abort_err,
                            "aborting the kafka state transaction failed after a send error"
                        );
                    }
                }
                return Err(classify_krafka_error(&error, "state write failed"));
            }
        };

        if !joined {
            self.producer.commit().await.map_err(|e| {
                AppError::Other(format!("failed to commit the kafka state transaction: {e}"))
            })?;
            enforce_durable_confirmation(&metadata, "state")
                .map_err(|e| AppError::Other(e.to_string()))?;
        }

        Ok(joined)
    }
}

/// Re-classify a tombstone failure that would otherwise quarantine its own delete.
///
/// A delete entered the window before its tombstone. Quarantining only the
/// latter would leave a key that compaction cannot reclaim. A retry of the
/// whole batch can repeat the delete under at-least-once delivery.
fn escalate_tombstone_failure(error: RtError) -> RtError {
    match error {
        RtError::ValidationError(_) => RtError::Unrecoverable(format!(
            "the delete for this event was already accepted but its tombstone was \
             rejected: {error}. Halting rather than quarantining, because advancing past \
             it would leave a delete on the topic with no tombstone behind it — a key \
             log compaction can never reclaim, and one nothing downstream can detect."
        )),
        other => other,
    }
}

// ─── CDC provenance headers ───────────────────────────────────────────────────

/// The event's operation — `insert`, `update`, `delete`, `read`, `truncate`,
/// `schema_change`.
pub const HEADER_OP: &str = "__rustcdc.op";
/// The source schema (PostgreSQL/SQL Server schema, MySQL/MariaDB database).
///
/// **Omitted** when the event carries none, rather than sent with a null or empty value.
/// A null header value is a third state on the wire that nothing asked for, and an empty
/// one is indistinguishable from a schema genuinely named `""`. Absent means absent —
/// the same choice the CloudEvents encoder makes for `cdcschema`.
pub const HEADER_SOURCE_SCHEMA: &str = "__rustcdc.source.schema";
/// The source table name.
pub const HEADER_SOURCE_TABLE: &str = "__rustcdc.source.table";
/// The logical name of the source connector that produced the event.
pub const HEADER_SOURCE_NAME: &str = "__rustcdc.source.name";
/// The source log position — LSN, binlog coordinates, LSN/commit pair.
pub const HEADER_SOURCE_OFFSET: &str = "__rustcdc.source.offset";
/// The source commit timestamp, milliseconds since the Unix epoch, as decimal text.
///
/// Text rather than eight big-endian bytes because a header is read by
/// `kafka-console-consumer`, by a `jq` filter and by a human before it is read by a typed
/// consumer, and none of those can decode a binary integer. Every other header here is
/// text for the same reason; making one of them binary would be the surprise.
pub const HEADER_SOURCE_TS_MS: &str = "__rustcdc.source.ts_ms";
/// The id of the row's shape (`Event::shape`), omitted when the row carries none.
///
/// Lets a consumer of a compact (`row_shape = "id"`) or Avro/Protobuf stream look a shape up
/// without decoding the value — the role a registry schema-id header plays elsewhere.
pub const HEADER_ROW_SHAPE: &str = "__rustcdc.row_shape";

/// A source-supplied identifier can be no longer than this in a header value.
///
/// Every database bounds its own identifiers far below this (PostgreSQL 63 bytes, MySQL
/// 64, SQL Server 128) and every connector's offset is a short coordinate string, so this
/// is not a limit anyone reaches. It exists because the alternative to truncating is a
/// broker rejecting the whole record for oversized headers — which fails the *event* over
/// a diagnostic field, and the payload always carries the untruncated value anyway.
const MAX_IDENTIFIER_HEADER_BYTES: usize = 512;

/// Build the provenance headers for one event.
///
/// The `__rustcdc.*` namespace matches this crate's dead-letter headers
/// (`__rustcdc.dlq.*`), which in turn mirror krafka's `__krafka.dlq.*` without borrowing
/// its names. The field set is the one the CloudEvents encoder already publishes as
/// `cdcop` / `cdctable` / `cdcschema` / `cdcsource` / `cdcoffset`, so a deployment reading
/// both sees one vocabulary rather than two spellings of the same five facts.
///
/// Every value is `Some`: krafka distinguishes a null header value from a zero-length one,
/// and each of these is text a consumer reads. A `None` would be a different header on the
/// wire, and the one field that can legitimately be absent — the schema — is omitted
/// entirely instead.
fn cdc_headers(event: &rustcdc::Event) -> Vec<(String, Option<Bytes>)> {
    fn identifier(value: &str) -> Option<Bytes> {
        // Through `crate::text` so the byte budget can never split a character: a header
        // value that is not valid UTF-8 is unreadable by every consumer that assumes text.
        Some(Bytes::from(
            crate::text::truncate_utf8(value, MAX_IDENTIFIER_HEADER_BYTES, "…").into_owned(),
        ))
    }

    let mut headers = Vec::with_capacity(7);
    headers.push((HEADER_OP.to_string(), identifier(event.op.to_str())));
    if let Some(schema) = event.schema.as_deref().filter(|s| !s.is_empty()) {
        headers.push((HEADER_SOURCE_SCHEMA.to_string(), identifier(schema)));
    }
    headers.push((HEADER_SOURCE_TABLE.to_string(), identifier(&event.table)));
    headers.push((
        HEADER_SOURCE_NAME.to_string(),
        identifier(&event.source.source_name),
    ));
    headers.push((
        HEADER_SOURCE_OFFSET.to_string(),
        identifier(&event.source.offset),
    ));
    headers.push((
        HEADER_SOURCE_TS_MS.to_string(),
        identifier(&event.source.timestamp.to_string()),
    ));
    if let Some(shape) = event.shape.as_deref() {
        headers.push((HEADER_ROW_SHAPE.to_string(), identifier(shape.id())));
    }
    headers
}

/// Render a list of topic names for an error message or a log field.
///
/// One rendering, so the singular and plural forms of every preflight message agree
/// about quoting.
fn quoted_list(topics: &[String]) -> String {
    topics
        .iter()
        .map(|topic| format!("'{topic}'"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// What one produce carries: a record, keyed or not, or a tombstone, which always has a key.
enum Payload {
    Record { key: Option<Bytes>, value: Bytes },
    Tombstone { key: Bytes },
}

pub struct KafkaSink {
    producer: KafkaProducerClient,
    /// Resolves each event's topic from `sink.kafka.topic` — a constant for a literal
    /// name, a per-table render for a template. See [`crate::topic`].
    topics: TopicResolver,
    /// Concrete tables the configuration already names, rendered at preflight so a
    /// templated topic still fails at startup for the tables that are known then.
    ///
    /// Empty for a literal topic, which needs no per-table expansion.
    preflight_tables: Vec<QualifiedTable>,
    /// `sink.kafka.tombstones_on_delete`.
    tombstones_on_delete: bool,
    /// `sink.kafka.record_headers`.
    headers: KafkaRecordHeaders,
    /// Tombstones published, for `rustcdc_sink_kafka_tombstones_total`.
    tombstones_total: u64,
    /// Deletes that carried no row key, so no tombstone could be published.
    ///
    /// Separate from `tombstones_total` because the two answer different questions and
    /// only this one is alertable. "Tombstones are zero" is indistinguishable from "no
    /// rows were deleted", which is the normal state of most tables; "a delete could not
    /// be tombstoned" is unambiguous, and on a compacted topic it is a key that will
    /// never be reclaimed.
    unkeyed_deletes_total: u64,
    /// Tables whose deletes carry no row key, so the "cannot tombstone this" warning is
    /// logged once per table rather than once per delete.
    ///
    /// A keyless table produces a *delete per row* on a table that may have millions of
    /// them; logging per event would turn a configuration warning into an outage of its
    /// own. Bounded by the number of distinct keyless tables, which is bounded by the
    /// schema.
    unkeyed_delete_warned: std::collections::HashSet<String>,
    delivery_guarantee: SinkDeliveryGuarantee,
    /// Guards barrier state transitions (begin / commit / abort) and the
    /// barrier state machine itself.  Merging state into the lock makes the
    /// invariant structural: no code can inspect or modify the barrier state
    /// without holding this guard.  If future refactors introduce concurrent
    /// send/commit paths, the compiler enforces the serialization requirement
    /// rather than relying on call-site discipline.
    ///
    /// `Arc` because the Kafka state backend shares it — see [`KafkaTransactionHandle`].
    barrier: Arc<Mutex<BarrierStateMachine>>,
    closed: bool,
    /// Enqueue fixes partition order. The producer drives delivery independently,
    /// so only the oldest response needs a waiter. A flush empties it, so it holds at most
    /// one pipeline batch; the producer's buffer bounds the bytes.
    inflight: VecDeque<DeliveryHandle>,
    /// How many of the oldest responses belong to an aborted attempt. Only their offsets count.
    aborted: usize,
    acknowledged: AcknowledgedOffsets,
    /// A batch was acknowledged and not written, so the broker refuses the next one as out of order.
    gap: bool,
    /// A timeout can drop a flush while later responses are still outstanding.
    drain_error: Option<RtError>,
    /// How many bytes to send before waiting for the acknowledgements, once the broker refused a
    /// request as too large.
    ///
    /// krafka splits such a request twice, and inside a transaction not at all. After that this
    /// shrinks and the pipeline repeats the batch. Zero sends every record alone. The topic's limit
    /// does not change back, so neither does this.
    request_bytes: usize,
    /// Bytes sent since the last flush, counted once `request_bytes` has shrunk.
    unflushed_bytes: Option<usize>,
    /// A request of this attempt was refused for its size, so its other failures say nothing new.
    refused_for_size: bool,
    /// The record that is alone in its request, once `request_bytes` is down to that.
    alone: Option<String>,
    /// The connection the producer was built from. Preflight's admin client shares its
    /// pool, so preflight exercises the same transport, TLS and SASL settings the producer
    /// uses rather than a second, separately configured connection.
    kafka: Kafka,
    preflight_brokers: String,
    preflight_timeout: Duration,
}

// An omitted result and an ACL denial both leave existence unverified.
fn topic_visible<T>(entry: Option<&Result<T, KrafkaError>>) -> Result<bool, String> {
    match entry {
        Some(Ok(_)) => Ok(true),
        Some(Err(KrafkaError::Broker {
            code: ErrorCode::UnknownTopicOrPartition,
            ..
        })) => Ok(false),
        Some(Err(error)) => Err(error.to_string()),
        None => Err("broker omitted the topic description".into()),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TopicWrite {
    Allowed,
    Denied,
    Unknown,
}

impl TopicWrite {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Allowed => "allowed",
            Self::Denied => "denied",
            Self::Unknown => "unknown",
        }
    }

    // One definite denial is decisive. Permission requires positive evidence for every name.
    fn observe(self, operations: Option<AclOperations>) -> Self {
        match (self, operations) {
            (Self::Denied, _) => Self::Denied,
            (_, None) => Self::Unknown,
            (_, Some(ops)) if !ops.contains(AclOperation::Write) => Self::Denied,
            _ => self,
        }
    }
}

impl KafkaSink {
    async fn connect_broker(
        config: &KafkaSinkConfig,
        brokers: &[String],
    ) -> rustcdc::core::Result<Kafka> {
        config.security.validate().map_err(RtError::ConfigError)?;

        let auth = config
            .security
            .to_auth_config()
            .map_err(RtError::ConfigError)?;

        // Carries the SOCKS5 proxy and the per-connection in-flight ceiling too — one
        // accessor for every transport setting, so no client built from this handle can be
        // given some of them and silently miss the rest.
        config
            .transport
            .apply(kafka_builder(
                brokers.join(","),
                config.client_id.clone(),
                Duration::from_millis(config.ack_timeout_ms),
                auth,
            ))
            .connect()
            .await
            .map_err(|e| {
                RtError::ConfigError(format!(
                    "failed to connect to Kafka brokers '{}': {e}",
                    brokers.join(",")
                ))
            })
    }

    pub(crate) async fn topic_evidence(
        config: &KafkaSinkConfig,
        expected: &std::collections::HashSet<Arc<str>>,
    ) -> (Option<usize>, TopicWrite) {
        if expected.is_empty() {
            return (Some(0), TopicWrite::Unknown);
        }
        let Ok(kafka) = Self::connect_broker(config, &config.normalized_brokers()).await else {
            return (None, TopicWrite::Unknown);
        };
        let options = DescribeTopicsOptions::default()
            .include_authorized_operations(true)
            .timeout(Duration::from_millis(config.ack_timeout_ms));
        let Ok(found) = kafka.admin().describe_topics(expected, options).await else {
            return (None, TopicWrite::Unknown);
        };
        let mut missing = Some(0);
        let mut write = TopicWrite::Allowed;
        for topic in expected {
            let entry = found.get(topic.as_ref());
            match topic_visible(entry) {
                Ok(true) => {}
                Ok(false) => missing = missing.map(|count| count + 1),
                Err(_) => missing = None,
            }
            write = write.observe(
                entry
                    .and_then(|r| r.as_ref().ok())
                    .and_then(|d| d.authorized_operations),
            );
        }
        (missing, write)
    }

    pub async fn new(config: &KafkaSinkConfig) -> rustcdc::core::Result<Self> {
        let brokers = config.normalized_brokers();
        if brokers.is_empty() {
            return Err(RtError::ConfigError(
                "sink.kafka.brokers must contain at least one broker".to_string(),
            ));
        }

        // The same parser the config loader ran. Reached again here because a sink can
        // be built from a `KafkaSinkConfig` that never passed through `config::load` —
        // the replay command and the Kafka state backend both do — and a template that
        // is only checked in one of the two paths is a template that is not checked.
        let template = TopicTemplate::parse(&config.topic)
            .map_err(|e| RtError::ConfigError(format!("sink.kafka.{e}")))?;
        config
            .topic_naming
            .validate("sink.kafka.topic_naming")
            .map_err(RtError::ConfigError)?;

        if config.client_id.trim().is_empty() {
            return Err(RtError::ConfigError(
                "sink.kafka.client_id must not be empty".to_string(),
            ));
        }

        if config.ack_timeout_ms == 0 {
            return Err(RtError::ConfigError(
                "sink.kafka.ack_timeout_ms must be > 0".to_string(),
            ));
        }

        if config.retry_backoff_ms == 0 {
            return Err(RtError::ConfigError(
                "sink.kafka.retry_backoff_ms must be > 0".to_string(),
            ));
        }

        if config.retry_max_attempts == 0 {
            return Err(RtError::ConfigError(
                "sink.kafka.retry_max_attempts must be > 0".to_string(),
            ));
        }

        let kafka = Self::connect_broker(config, &brokers).await?;
        let builder = producer_settings(config, kafka.producer()).map_err(RtError::ConfigError)?;

        let (producer, delivery_guarantee) = match config.delivery_mode {
            KafkaDeliveryMode::AtLeastOnceIdempotent => {
                let producer = builder.build().await.map_err(|e| {
                    RtError::ConfigError(format!("failed to build idempotent krafka producer: {e}"))
                })?;
                (
                    KafkaProducerClient::Idempotent(Box::new(producer)),
                    SinkDeliveryGuarantee::AtLeastOnceIdempotent,
                )
            }
            KafkaDeliveryMode::Transactional => {
                let transactional_id = config
                    .transactional_id
                    .as_deref()
                    .ok_or_else(|| {
                        RtError::ConfigError(
                            "sink.kafka.transactional_id is required when sink.kafka.delivery_mode=\"transactional\""
                                .to_string(),
                        )
                    })?
                    .trim();

                if transactional_id.is_empty() {
                    return Err(RtError::ConfigError(
                        "sink.kafka.transactional_id must not be empty when sink.kafka.delivery_mode=\"transactional\""
                            .to_string(),
                    ));
                }

                // `delivery_timeout` matters more here than on the idempotent producer: a
                // stuck batch holds the transaction open and blocks the checkpoint barrier
                // behind it. `build_transactional` registers the id with the coordinator,
                // fencing any earlier instance and aborting what it left open.
                let producer = builder
                    .build_transactional(transactional_id)
                    .await
                    .map_err(|e| {
                        RtError::SourceError(format!(
                            "failed to initialize transactional krafka producer: {e}"
                        ))
                    })?;

                (
                    KafkaProducerClient::Transactional(Arc::new(producer)),
                    SinkDeliveryGuarantee::EffectivelyOnce,
                )
            }
        };

        // One line at construction saying what the topic layout is. An operator reading
        // a startup log should not have to infer "one topic" versus "one per table" from
        // the absence of a message, and the character policy is the setting most likely
        // to be wondered about after the first dead-lettered event.
        if template.is_templated() {
            tracing::info!(
                topic_template = %config.topic,
                invalid_characters = ?config.topic_naming.invalid_characters,
                "kafka sink: the topic is resolved per event, one topic per distinct \
                 rendering of the template"
            );
        }

        Ok(Self {
            producer,
            topics: TopicResolver::new(template, config.topic_naming.clone()),
            preflight_tables: Vec::new(),
            tombstones_on_delete: config.tombstones_on_delete,
            headers: config.record_headers,
            tombstones_total: 0,
            unkeyed_deletes_total: 0,
            unkeyed_delete_warned: std::collections::HashSet::new(),
            delivery_guarantee,
            barrier: Arc::new(Mutex::new(BarrierStateMachine::new())),
            closed: false,
            inflight: VecDeque::new(),
            aborted: 0,
            acknowledged: AcknowledgedOffsets::default(),
            gap: false,
            drain_error: None,
            request_bytes: config.batch_size,
            unflushed_bytes: None,
            refused_for_size: false,
            alone: None,
            kafka,
            preflight_brokers: brokers.join(","),
            preflight_timeout: Duration::from_millis(config.ack_timeout_ms.max(5_000)),
        })
    }

    /// Name the concrete tables preflight should render this sink's topic template
    /// against.
    ///
    /// Separate from [`new`](Self::new) because the table set is a property of the
    /// *pipeline* — `snapshot_tables`, `incremental_snapshot.tables` and the non-glob
    /// entries of the source's `table_include_list` — not of the sink. A sink built
    /// without it still preflights the broker connection; it just has no per-table
    /// topics to check.
    pub fn with_preflight_tables(mut self, tables: Vec<QualifiedTable>) -> Self {
        self.preflight_tables = tables;
        self
    }

    /// The topic this event belongs on.
    ///
    /// A render failure is a property of the event's own identifiers — a schema the
    /// event does not carry, a table name Kafka cannot spell — so it surfaces as
    /// `ValidationError`, which [`AppError::is_dead_letterable`] treats as
    /// quarantine-and-continue. A *collision* is not: two tables are equally
    /// responsible, quarantining one of them would drain a healthy table into the DLQ,
    /// and the merge it prevents is silent data corruption. That surfaces as
    /// `ConfigError`, which halts.
    pub fn topic_for(&mut self, event: &rustcdc::Event) -> rustcdc::core::Result<Arc<str>> {
        self.topics
            .resolve(event.schema.as_deref(), &event.table)
            .map_err(|error| match error {
                TopicResolveError::Render(_) => RtError::ValidationError(vec![error.to_string()]),
                TopicResolveError::Collision { .. } => RtError::ConfigError(error.to_string()),
            })
    }

    /// Follow a delivered delete with a tombstone, when this event calls for one.
    ///
    /// `row_key` is the key the **codec** produced, before `SinkBinding::send_event`
    /// substitutes its qualified-table-name fallback. That distinction is the whole rule: a
    /// tombstone is a statement about a *row*, and the fallback key names a *table*.
    ///
    /// `row_key.is_some()` therefore excludes three cases, each of which would destroy data
    /// rather than prune it: `truncate` and `schema_change` (keyed by table name — a
    /// tombstone would compact away the marker itself), and a table with no primary key
    /// (every event shares one key, so a tombstone would erase its whole history). Testing
    /// `event.op` and `primary_key_values()` separately reaches the same answer today and
    /// drifts the moment a codec derives keys some other way.
    ///
    /// Durability, transactions and the DLQ are settled by *where this sits*. The tombstone
    /// enters the same send window as its delete, so the batch's flush covers both and the
    /// checkpoint cannot advance past a delete whose tombstone is missing; under
    /// `effectively_once` the barrier's transaction spans the batch, so both join it. And a
    /// tombstone cannot exceed `runtime.max_event_bytes` when the delete did not — same key,
    /// no value.
    pub async fn send_delete_tombstone(
        &mut self,
        event: &rustcdc::Event,
        row_key: Option<&Bytes>,
    ) -> rustcdc::core::Result<()> {
        if !self.tombstones_on_delete || event.op != rustcdc::Operation::Delete {
            return Ok(());
        }

        let Some(key) = row_key else {
            self.unkeyed_deletes_total = self.unkeyed_deletes_total.saturating_add(1);
            self.warn_unkeyed_delete(event);
            return Ok(());
        };

        // Resolved again rather than passed in: the resolver caches per table, so this is
        // a hash lookup, and asking it twice is what guarantees the tombstone lands on the
        // same topic as the delete even if the template is ever made richer.
        let topic = self.topic_for(event)?;
        self.send_tombstone(event, &topic, key.clone())
            .await
            .map_err(escalate_tombstone_failure)?;
        self.tombstones_total = self.tombstones_total.saturating_add(1);
        Ok(())
    }

    /// Say once per table that its deletes cannot be tombstoned.
    fn warn_unkeyed_delete(&mut self, event: &rustcdc::Event) {
        let table = event.qualified_table_name();
        if !self.unkeyed_delete_warned.insert(table.clone()) {
            return;
        }
        tracing::warn!(
            table = %table,
            "table has no primary key, so its deletes carry no row key and cannot be \
             tombstoned; note that such a table cannot be consumed from a compacted \
             topic at all — every one of its events shares the qualified-table-name key, \
             so compaction would retain only the newest one"
        );
    }

    /// Tombstones published by this sink.
    pub fn tombstones_total(&self) -> u64 {
        self.tombstones_total
    }

    /// Deletes this sink could not tombstone because the event carried no row key.
    pub fn unkeyed_deletes_total(&self) -> u64 {
        self.unkeyed_deletes_total
    }

    /// Connection-level counters from the underlying krafka producer.
    ///
    /// Both producer flavours expose the same handle, so the OAUTHBEARER token
    /// counters are available regardless of delivery mode.
    pub fn connection_metrics(&self) -> krafka::metrics::ConnectionMetrics {
        match &self.producer {
            KafkaProducerClient::Idempotent(producer) => producer.metrics().connections,
            KafkaProducerClient::Transactional(producer) => producer.metrics().connections,
        }
    }

    /// Verify that the Kafka topics this sink will write to exist and are reachable, using
    /// a short-lived AdminClient so the main producer is not involved.
    ///
    /// A literal topic is described directly. A template has no finite topic set, so it is
    /// rendered against the tables the configuration already names
    /// ([`with_preflight_tables`](Self::with_preflight_tables)) and those are described —
    /// a partial check, and the log line says so. It still catches an unreachable broker
    /// and a topic-per-table layout whose topics were never created; it cannot catch a
    /// table that first appears at runtime, short of auto-creating topics.
    ///
    /// A named table that cannot be *rendered* is a startup warning rather than a failure:
    /// it will dead-letter if it ever produces an event, and failing the pipeline for it
    /// would take out every healthy table alongside it.
    pub async fn preflight_check(&mut self) -> Result<(), AppError> {
        let admin = self.kafka.admin();

        let template = self.topics.template().source().to_string();
        let templated = self.topics.template().is_templated();

        let expected: Vec<String> = match self.topics.template().as_literal() {
            Some(literal) => vec![literal.to_string()],
            None => {
                // Moved out and put back rather than cloned: `warm` needs `&mut
                // self.topics` and the table list is `&self.preflight_tables`, which the
                // borrow checker will not grant together. Restored rather than consumed
                // so a second preflight — a reconnect, a test — checks the same set.
                let tables = std::mem::take(&mut self.preflight_tables);
                let (resolved, skipped) = self.topics.warm(&tables);
                self.preflight_tables = tables;

                for reason in &skipped {
                    tracing::warn!(
                        topic_template = %template,
                        reason = %reason,
                        "sink preflight: a configured table has no representable Kafka \
                         topic; events from it will be dead-lettered when they arrive"
                    );
                }

                if resolved.is_empty() {
                    // Not a failure: a stream-only pipeline names no tables up front,
                    // and a glob include-list names patterns rather than tables. Saying
                    // so is the whole point — a silent no-op check reads exactly like a
                    // check that passed.
                    tracing::info!(
                        topic_template = %template,
                        brokers = %self.preflight_brokers,
                        "sink preflight: Kafka brokers reachable; the topic template \
                         names no topics that can be checked up front, so per-topic \
                         existence is verified on first use by the broker itself"
                    );
                    return Ok(());
                }
                resolved
            }
        };

        let found = admin
            .describe_topics(
                &expected,
                DescribeTopicsOptions::default().timeout(self.preflight_timeout),
            )
            .await
            .map_err(|e| {
                AppError::Other(format!(
                    "sink preflight: failed to describe Kafka topic(s) {}: {e}",
                    quoted_list(&expected)
                ))
            })?;

        // A missing topic is a per-topic `UnknownTopicOrPartition`. Any other per-topic
        // failure — an ACL, a timeout — says nothing about existence, so it is reported as
        // itself rather than as "not found".
        let mut missing = Vec::new();
        for topic in &expected {
            match topic_visible(found.get(topic)) {
                Ok(true) => {}
                Ok(false) => missing.push(topic.clone()),
                Err(error) => {
                    return Err(AppError::Other(format!(
                        "sink preflight: failed to describe Kafka topic '{topic}' on brokers \
                         '{}': {error}",
                        self.preflight_brokers
                    )));
                }
            }
        }

        if !missing.is_empty() {
            return Err(AppError::Other(if templated {
                format!(
                    "sink preflight: Kafka topic(s) {} not found on brokers '{}'. They \
                     are the topics sink.kafka.topic = \"{template}\" renders for the \
                     tables this configuration names; create them, or narrow the \
                     template.",
                    quoted_list(&missing),
                    self.preflight_brokers
                )
            } else {
                format!(
                    "sink preflight: Kafka topic {} not found on brokers '{}'",
                    quoted_list(&missing),
                    self.preflight_brokers
                )
            }));
        }

        if templated {
            tracing::info!(
                topic_template = %template,
                topics = %quoted_list(&expected),
                checked = expected.len(),
                brokers = %self.preflight_brokers,
                "sink preflight: every Kafka topic this configuration names up front is \
                 reachable; tables discovered at runtime are not covered by this check"
            );
        } else {
            tracing::info!(
                topic = %expected[0],
                brokers = %self.preflight_brokers,
                "sink preflight: Kafka topic reachable"
            );
        }
        Ok(())
    }

    /// Hand owned bytes to the accumulator without copying either payload.
    async fn build_send(
        producer: &KafkaProducerClient,
        topic: String,
        payload: Payload,
        headers: Vec<(String, Option<Bytes>)>,
    ) -> krafka::error::Result<DeliveryHandle> {
        // A present key is set even when empty: an empty key and an absent key partition
        // differently — murmur2("") pins one partition, absent round-robins. An absent key
        // is only ever the codec's choice (`CodecDelivery`), never a default.
        //
        // A tombstone is Kafka's null value, a `-1` length prefix on the wire, which marks
        // the key for deletion on a `cleanup.policy=compact` topic. A zero-length value
        // would be an ordinary record that compaction preserves, which is why it is a
        // variant of its own, and why it cannot be built without a key.
        let mut record = match payload {
            Payload::Record {
                key: Some(key),
                value,
            } => Record::new(topic, value).key(key),
            Payload::Record { key: None, value } => Record::new(topic, value),
            Payload::Tombstone { key } => Record::tombstone(topic, key),
        };
        record.headers = headers.into();
        match producer {
            KafkaProducerClient::Idempotent(producer) => producer.enqueue(record).await,
            KafkaProducerClient::Transactional(producer) => producer.enqueue(record).await,
        }
    }

    async fn collect_oldest(&mut self) -> Option<rustcdc::core::Result<()>> {
        // Pop only after await. Cancelling a blocked send or flush must leave
        // the acknowledgement in the queue for the next drain.
        let result = self.inflight.front_mut()?.await;
        self.inflight.pop_front();
        let written = match &result {
            Ok(metadata) => self.acknowledged.advance(metadata),
            Err(_) => true,
        };
        self.gap |= !written;
        if self.aborted > 0 {
            self.aborted -= 1;
            return Some(Ok(()));
        }
        Some(match result {
            Ok(metadata) if !written => {
                // Requests that krafka need not split keep it in one epoch, where this cannot
                // happen. Once for all records of the batch.
                if self.drain_error.is_none() {
                    self.shrink_requests();
                }
                Err(RtError::TimeoutError(format!(
                    "Kafka acknowledged a record of topic '{}', partition {}, at offset {}, which \
                     an earlier record already has, so the record was not written; the batch is \
                     repeated. If this does not stop, the topic was recreated or lost records: \
                     restart the server",
                    metadata.topic, metadata.partition, metadata.offset
                )))
            }
            Ok(metadata) => enforce_durable_confirmation(&metadata, "sink"),
            Err(error @ KrafkaError::OutOfOrderSequence { .. }) if self.gap => {
                Err(RtError::TimeoutError(format!(
                    "Kafka refused the batch after one it had not written; the batch is repeated: \
                     {error}"
                )))
            }
            Err(error) if self.repeat_smaller(&error) => Err(RtError::TimeoutError(format!(
                "Kafka refused a request as too large; the batch is repeated in requests of at \
                     most {} bytes. Set sink.batch_size below the topic's max.message.bytes to \
                     avoid this: {error}",
                self.request_bytes
            ))),
            Err(error) => {
                if refused_as_too_large(&error)
                    && let Some(alone) = &self.alone
                {
                    return Some(Err(RtError::Unrecoverable(format!(
                        "Kafka refuses {alone} as too large even in a request of its own. Raise the \
                         topic's max.message.bytes, or set runtime.max_event_bytes below it, which \
                         sends such rows to [dlq]: {error}"
                    ))));
                }
                // This surfaces during another row's send, or during the flush.
                // Quarantining that row would lose the rejected one.
                let failure = classify_krafka_error(&error, "queued delivery failed");
                Err(match failure {
                    AppError::SinkPoisonRecord(message) => RtError::Unrecoverable(message),
                    other => other.into(),
                })
            }
        })
    }

    /// Whether a batch that failed with `error` can pass in smaller requests, which the next
    /// attempt then sends.
    fn repeat_smaller(&mut self, error: &KrafkaError) -> bool {
        if self.refused_for_size {
            return true;
        }
        if !refused_as_too_large(error) || self.request_bytes == 0 {
            return false;
        }
        self.refused_for_size = true;
        // Another partition's failure may have come first; this one says what to do.
        self.drain_error = None;
        self.shrink_requests();
        tracing::warn!(
            request_bytes = self.request_bytes,
            "Kafka refused a request as too large; repeating the batch in smaller ones. Set \
             sink.batch_size below the topic's max.message.bytes to avoid the refused attempt"
        );
        true
    }

    fn shrink_requests(&mut self) {
        let smaller = self.request_bytes / 4;
        self.request_bytes = if smaller < 4_096 { 0 } else { smaller };
        self.unflushed_bytes = Some(0);
    }

    async fn drain_inflight(&mut self) -> rustcdc::core::Result<()> {
        while let Some(result) = self.collect_oldest().await {
            if let Err(error) = result {
                self.drain_error.get_or_insert(error);
            }
        }
        self.unflushed_bytes = self.unflushed_bytes.map(|_| 0);
        self.refused_for_size = false;
        self.drain_error.take().map_or(Ok(()), Err)?;
        self.gap = false;
        Ok(())
    }

    /// Accept an encoded record for delivery, without waiting for its acknowledgement.
    ///
    /// `topic` is a per-event value once `sink.kafka.topic` carries placeholders; callers
    /// get it from [`topic_for`](Self::topic_for), which renders and caches.
    ///
    /// `event` is required even though the bytes are already encoded, because the record's
    /// *headers* come from it. There is deliberately no header-free variant: a second entry
    /// point into the producer would be a second set of headers to keep in step, and the one
    /// that got forgotten would publish records a consumer cannot filter — silently, since a
    /// missing header reads exactly like a consumer bug.
    ///
    /// Ordering and the send window are `enqueue`'s contract.
    pub async fn send_encoded(
        &mut self,
        event: &rustcdc::Event,
        topic: &str,
        key: Option<Bytes>,
        value: Bytes,
    ) -> rustcdc::core::Result<()> {
        let headers = self.headers_for(event);
        self.enqueue(topic, Payload::Record { key, value }, headers)
            .await?;
        // Afterwards: an error above is still about the record before.
        self.alone = (self.request_bytes == 0).then(|| {
            format!(
                "the event of table '{}' at offset '{}'",
                event.table, event.source.offset
            )
        });
        Ok(())
    }

    /// The configured headers for one event, or nothing when `headers = "none"`.
    fn headers_for(&self, event: &rustcdc::Event) -> Vec<(String, Option<Bytes>)> {
        match self.headers {
            KafkaRecordHeaders::Cdc => cdc_headers(event),
            KafkaRecordHeaders::None => Vec::new(),
        }
    }

    /// Publish a **tombstone**: `key` with Kafka's null value.
    ///
    /// On a `cleanup.policy=compact` topic this marks the key for deletion, so log
    /// compaction eventually removes every earlier record for that row and then the
    /// tombstone itself. Without one, a deleted row's last record is retained forever and
    /// a consumer rebuilding state from the topic sees the delete event but never sees
    /// the key disappear.
    ///
    /// Goes through the same window as every other record — same ordering guarantee, so a
    /// tombstone can never overtake the delete it follows — which is the whole reason it
    /// is not a separate producer call.
    pub async fn send_tombstone(
        &mut self,
        event: &rustcdc::Event,
        topic: &str,
        key: Bytes,
    ) -> rustcdc::core::Result<()> {
        // The headers matter more here than anywhere else. A tombstone has a key and a
        // null value, so without them nothing on the record says which table it came
        // from, which operation produced it, or where in the source log that happened.
        // On a topic-per-table layout the topic name recovers the table; on a single
        // topic nothing does, and a Debezium tombstone is opaque for exactly this reason.
        let headers = self.headers_for(event);
        self.enqueue(topic, Payload::Tombstone { key }, headers)
            .await
    }

    /// The one path into the send window, for records and tombstones; see [`build_send`].
    ///
    /// Records and tombstones share it deliberately. Two entry points into the producer
    /// would be two orderings, and the invariant that a tombstone follows its delete
    /// depends on there being exactly one.
    ///
    /// # Ordering
    ///
    /// Kafka's per-partition ordering is what CDC consumers depend on, and pipelining is
    /// only sound if records reach krafka's accumulator in submission order. That holds
    /// structurally: [`build_send`](Self::build_send) awaits krafka's `enqueue`, which
    /// returns only once the record is queued, before the next record is submitted.
    async fn enqueue(
        &mut self,
        topic: &str,
        payload: Payload,
        headers: Vec<(String, Option<Bytes>)>,
    ) -> rustcdc::core::Result<()> {
        if self.closed {
            return Err(RtError::StateError("sink is closed".to_string()));
        }

        // Finish an interrupted drain before accepting anything from a retry.
        if self.drain_error.is_some() {
            self.drain_inflight().await?;
        }

        if let KafkaProducerClient::Transactional(producer) = &self.producer {
            let mut barrier = self.barrier.lock().await;
            // Outside a barrier krafka refuses the send itself, which is the error to report.
            if barrier.is_active() {
                barrier.open_txn(producer).map_err(|e| {
                    RtError::SourceError(format!(
                        "failed to begin transactional checkpoint barrier: {e}"
                    ))
                })?;
            }
        }

        if let Some(unflushed) = self.unflushed_bytes {
            let bytes = record_bytes(&payload, &headers);
            if unflushed > 0 && unflushed + bytes > self.request_bytes {
                self.flush().await?;
                self.unflushed_bytes = Some(bytes);
            } else {
                self.unflushed_bytes = Some(unflushed + bytes);
            }
        }

        // A refusal before admission belongs to this event and can still use the DLQ.
        match Self::build_send(&self.producer, topic.to_string(), payload, headers).await {
            Ok(handle) => self.inflight.push_back(handle),
            Err(error) => {
                // An earlier record failed the transaction, and its own response says why.
                if error.requires_abort() {
                    self.drain_inflight().await?;
                }
                return Err(classify_krafka_error(&error, "sink enqueue failed").into());
            }
        }
        Ok(())
    }

    pub async fn flush(&mut self) -> rustcdc::core::Result<()> {
        if self.closed {
            return Err(RtError::StateError("sink is closed".to_string()));
        }
        // First the producer's flush, which sends open batches at once instead of after their
        // linger; then the responses, because the flush cannot report each record's outcome.
        // Only the checkpoint barrier makes records visible to read_committed consumers.
        let flushed = match &self.producer {
            KafkaProducerClient::Idempotent(producer) => producer.flush().await,
            KafkaProducerClient::Transactional(producer) => producer.flush().await,
        };
        self.drain_inflight().await?;
        flushed.map_err(|e| RtError::SourceError(format!("Kafka sink flush failed: {e}")))
    }

    pub async fn close(&mut self) -> rustcdc::core::Result<()> {
        if self.closed {
            return Ok(());
        }
        // Collect what is still outstanding before tearing the producer down, so a
        // shutdown cannot silently drop an accepted record. A failure here is reported,
        // but must not skip the close: leaking the producer's connections and its
        // background accumulator task would be the worse outcome.
        let drain = self.drain_inflight().await;
        match &self.producer {
            KafkaProducerClient::Idempotent(producer) => {
                producer
                    .close_with(CloseOptions::new().timeout(Duration::from_secs(5)))
                    .await
                    .map_err(|e| RtError::SourceError(format!("Kafka sink close failed: {e}")))?;
            }
            KafkaProducerClient::Transactional(producer) => {
                producer
                    .close_with(CloseOptions::new().timeout(Duration::from_secs(5)))
                    .await
                    .map_err(|e| {
                        RtError::SourceError(format!("Kafka transactional sink close failed: {e}"))
                    })?;
            }
        }
        self.barrier.lock().await.mark_closed();
        self.closed = true;
        drain
    }

    pub fn is_closed(&self) -> bool {
        self.closed
    }

    pub fn delivery_guarantee(&self) -> SinkDeliveryGuarantee {
        self.delivery_guarantee
    }

    pub fn transactional_checkpoint_barrier_capable(&self) -> bool {
        matches!(self.producer, KafkaProducerClient::Transactional(_))
    }

    /// A share in this sink's transaction, for the Kafka state backend.
    ///
    /// `None` for an idempotent producer: there is no transaction to join, and
    /// `effectively_once` is rejected at load for that delivery mode anyway.
    pub fn transaction_handle(&self) -> Option<KafkaTransactionHandle> {
        match &self.producer {
            KafkaProducerClient::Idempotent(_) => None,
            KafkaProducerClient::Transactional(producer) => Some(KafkaTransactionHandle {
                producer: Arc::clone(producer),
                barrier: Arc::clone(&self.barrier),
            }),
        }
    }

    pub async fn begin_checkpoint_barrier(&mut self) -> rustcdc::core::Result<()> {
        let mut barrier = self.barrier.lock().await;

        if self.closed {
            return Err(RtError::StateError("sink is closed".to_string()));
        }

        match &self.producer {
            KafkaProducerClient::Idempotent(_) => Ok(()),
            KafkaProducerClient::Transactional(_) => {
                barrier.ensure_can_begin()?;
                // The Kafka transaction itself opens with the first record; see
                // `BarrierStateMachine::txn_open`.
                barrier.mark_active();
                Ok(())
            }
        }
    }

    pub async fn commit_checkpoint_barrier(&mut self) -> rustcdc::core::Result<()> {
        // A checkpoint must never commit past a rejected record.
        if self.transactional_checkpoint_barrier_capable() {
            self.drain_inflight().await?;
        }

        let mut barrier = self.barrier.lock().await;

        if self.closed {
            return Err(RtError::StateError("sink is closed".to_string()));
        }

        match &self.producer {
            KafkaProducerClient::Idempotent(_) => Ok(()),
            KafkaProducerClient::Transactional(producer) => {
                barrier.ensure_can_commit()?;

                if barrier.txn_open {
                    producer.commit().await.map_err(|e| {
                        RtError::SourceError(format!(
                            "failed to commit transactional checkpoint barrier: {e}"
                        ))
                    })?;
                    barrier.txn_open = false;
                }
                // Transition: Active → NotActive
                barrier.mark_not_active();
                Ok(())
            }
        }
    }

    pub async fn abort_checkpoint_barrier(&mut self) -> rustcdc::core::Result<()> {
        // Dropping responses does not cancel queued writes. Only aborting the
        // transaction hides them from read_committed consumers.
        self.aborted = self.inflight.len();
        self.drain_error = None;
        self.unflushed_bytes = self.unflushed_bytes.map(|_| 0);
        self.refused_for_size = false;

        let mut barrier = self.barrier.lock().await;

        if self.closed {
            return Err(RtError::StateError("sink is closed".to_string()));
        }

        match &self.producer {
            KafkaProducerClient::Idempotent(_) => Ok(()),
            KafkaProducerClient::Transactional(producer) => {
                // Only abort if we're actually Active; idempotent is safe to call redundantly
                if !barrier.is_active() {
                    // Already NotActive, no-op (safe to call multiple times)
                    return Ok(());
                }

                if barrier.txn_open {
                    producer.abort().await.map_err(|e| {
                        RtError::SourceError(format!(
                            "failed to abort transactional checkpoint barrier: {e}"
                        ))
                    })?;
                    barrier.txn_open = false;
                }
                // Transition: Active → NotActive
                barrier.mark_not_active();
                Ok(())
            }
        }
    }
}

// ── Schema registry helpers ───────────────────────────────────────────────────

/// Cap the TCP connect timeout at the request timeout.
///
/// krafka ≥ 0.13 validates `request_timeout >= connect_timeout` at build time
/// (default connect timeout: 10 s). This server deliberately runs short request
/// budgets for local state and preflight operations; a connection that cannot
/// be established within the request budget is useless to that request anyway,
/// so the connect timeout follows the request timeout downward.
pub(crate) fn kafka_connect_timeout(request_timeout: Duration) -> Duration {
    request_timeout.min(Duration::from_secs(10))
}

/// How long an open produce batch waits for more records before it is sent.
///
/// Nobody waits it out: the flush at the end of a pipeline batch sends what is open. Without
/// it the first record of a batch would leave alone and the rest would queue behind it.
const LINGER: Duration = Duration::from_millis(5);

/// Every producer setting, for the running sink and for validation alike.
fn producer_settings(
    config: &KafkaSinkConfig,
    builder: ProducerBuilder,
) -> Result<ProducerBuilder, String> {
    let builder = builder
        .acks(Acks::All)
        .compression(config.compression.to_krafka()?)
        .compression_level(config.compression_level)
        .buffer_memory(crate::config::sink::KAFKA_PRODUCER_BUFFER_BYTES)
        .batch_size(config.batch_size)
        .linger(LINGER)
        .retry_backoff(Duration::from_millis(config.retry_backoff_ms))
        .delivery_timeout(delivery_timeout(config))
        .idempotent(true);
    Ok(match config.delivery_mode {
        KafkaDeliveryMode::AtLeastOnceIdempotent => builder,
        KafkaDeliveryMode::Transactional => {
            builder.transaction_timeout(Duration::from_millis(config.transaction_timeout_ms))
        }
    })
}

/// Ask the client whether it would accept this configuration, without a broker or a secret.
///
/// Credentials are left out: they may be `{ env = … }` references that are not set where a
/// configuration is only checked.
pub(crate) fn validate_kafka_producer(config: &KafkaSinkConfig) -> Result<(), String> {
    let connection = config.transport.apply(kafka_builder(
        config.normalized_brokers().join(","),
        config.client_id.clone(),
        Duration::from_millis(config.ack_timeout_ms),
        AuthConfig::plaintext(),
    ));
    let builder = producer_settings(config, connection.producer())?;
    match (config.delivery_mode, &config.transactional_id) {
        (KafkaDeliveryMode::Transactional, Some(id)) => builder.validate_transactional(id.trim()),
        _ => builder.validate(),
    }
    .map_err(|error| format!("sink.kafka: {error}"))
}

/// krafka retries until this budget is spent — it has no retry count — so this is
/// where `retry_max_attempts` takes effect. The five seconds on top cover [`LINGER`]:
/// krafka rejects a `delivery_timeout` below `linger + request_timeout`.
fn delivery_timeout(config: &KafkaSinkConfig) -> Duration {
    let retry_budget = config
        .retry_backoff_ms
        .saturating_mul(config.retry_max_attempts as u64);
    Duration::from_millis(
        config
            .ack_timeout_ms
            .saturating_add(retry_budget)
            .saturating_add(5_000),
    )
}

/// The connection settings every Kafka client in this server shares.
///
/// One function so that no client can be built with a request timeout but not the
/// matching connect timeout, or without its security settings.
pub(crate) fn kafka_builder(
    brokers: impl Into<String>,
    client_id: impl Into<String>,
    request_timeout: Duration,
    security: AuthConfig,
) -> KafkaBuilder {
    Kafka::builder(brokers)
        .allow_auto_create_topics(false)
        .client_id(client_id)
        .request_timeout(request_timeout)
        .connect_timeout(kafka_connect_timeout(request_timeout))
        .security(security)
}

/// Classify a krafka failure into the three responses the pipeline can actually take.
///
/// Mapping every failure to one `Transient` error would retry a **poison record** (one
/// the broker rejects identically forever) until the circuit breaker kills the process,
/// with the dead-letter queue unreachable, and would make a **fatal misconfiguration**
/// (a revoked topic ACL) look exactly like a broker restart. The three-way split maps onto
/// [`AppError::is_recoverable`] and [`AppError::is_dead_letterable`]:
///
/// | Class | Example | Response |
/// |---|---|---|
/// | Retriable | `LeaderNotAvailable`, `RequestTimedOut`, network | back off, retry the batch |
/// | Poison record | `MessageTooLarge`, `InvalidRecord` | quarantine only if attributable to the current event |
/// | Fatal | `TopicAuthorizationFailed`, `Auth`, `Config` | halt and page |
///
/// The unclassified default is **fatal**, not poison: halting is loud and recoverable by
/// a human, whereas guessing "poison" silently drains the change stream into the DLQ.
pub(crate) fn classify_krafka_error(error: &krafka::error::KrafkaError, context: &str) -> AppError {
    let message = format!("Kafka {context}: {error}");

    // krafka reports an exhausted `delivery_timeout` as its own non-retriable kind,
    // because krafka itself will not retry it. The batch loop can — it re-sends the whole
    // batch — and a broker that was slow for one delivery budget is not a reason to halt.
    if error.is_retriable() || matches!(error, KrafkaError::DeliveryTimeout { .. }) {
        // `TimeoutError` is rustcdc's Transient variant — the batch loop backs off and
        // retries the same events.
        return AppError::SinkTimeout(message);
    }

    match error {
        // Properties of the payload. The same bytes fail identically on every attempt,
        // so the only way forward is to quarantine this event and advance past it.
        KrafkaError::Broker {
            code:
                ErrorCode::MessageTooLarge
                | ErrorCode::RecordListTooLarge
                | ErrorCode::InvalidRecord
                | ErrorCode::InvalidTimestamp,
            ..
        } => AppError::SinkPoisonRecord(message),
        // A record we could not even encode is equally the record's fault.
        KrafkaError::Serialization { .. } | KrafkaError::Compression { .. } => {
            AppError::SinkPoisonRecord(message)
        }
        // Everything else that is not retriable is environmental: credentials, ACLs,
        // topic configuration, protocol mismatch. Retrying will not help and neither
        // will skipping the event, because the next one fails the same way.
        _ => AppError::SinkFatal(message),
    }
}

/// Whether the broker refused a request for its size.
///
/// Inside a transaction krafka names the broker's code only in the text of its error. If that text
/// changes, the refusal halts the pipeline as any other does, and
/// `a_transaction_refused_as_too_large_is_repeated_in_smaller_requests` fails.
pub(crate) fn refused_as_too_large(error: &KrafkaError) -> bool {
    const CODES: [ErrorCode; 2] = [ErrorCode::MessageTooLarge, ErrorCode::RecordListTooLarge];
    match error {
        KrafkaError::Broker { code, .. } => CODES.contains(code),
        KrafkaError::TransactionAbortable { message } => CODES
            .iter()
            .any(|code| message.contains(&format!("{code:?}"))),
        _ => false,
    }
}

/// What a record adds to a request, with room for its framing.
fn record_bytes(payload: &Payload, headers: &[(String, Option<Bytes>)]) -> usize {
    let body = match payload {
        Payload::Record { key, value } => key.as_ref().map_or(0, Bytes::len) + value.len(),
        Payload::Tombstone { key } => key.len(),
    };
    let headers: usize = headers
        .iter()
        .map(|(name, value)| name.len() + value.as_ref().map_or(0, Bytes::len) + 10)
        .sum();
    body + headers + 70
}

/// The last offset each partition gave one producer.
///
/// Offsets of one producer only grow, a retried batch included. Redpanda (seen with 26.2.6) can
/// break that: it answers a batch before recording it for duplicate detection, and does not look
/// at the epoch when it records it. After the producer moved to a new epoch, a new batch with the
/// sequence numbers of such an old one is then acknowledged with the old offset and not written.
#[derive(Default)]
pub(crate) struct AcknowledgedOffsets(HashMap<(Arc<str>, i32), i64>);

impl AcknowledgedOffsets {
    /// Whether this acknowledgement can be about a record that was written just now.
    #[must_use]
    fn advance(&mut self, metadata: &RecordMetadata) -> bool {
        // Without an offset the broker only says that it has the record.
        if metadata.offset < 0 {
            return true;
        }
        let last = self
            .0
            .entry((Arc::clone(&metadata.topic), metadata.partition))
            .or_insert(-1);
        let advances = metadata.offset > *last;
        *last = metadata.offset.max(*last);
        advances
    }

    /// Send one record, and again while its acknowledgement names an earlier one.
    ///
    /// The broker remembers five batches of a producer. When more acknowledgements than that go
    /// back in a row, the topic was recreated or lost records, and its offsets start anew.
    pub(crate) async fn send(
        &mut self,
        producer: &Producer,
        record: Record,
    ) -> krafka::error::Result<RecordMetadata> {
        let (mut earlier, mut gaps) = (0, 0);
        loop {
            match producer.send(record.clone()).await {
                Ok(metadata) if self.advance(&metadata) => return Ok(metadata),
                Ok(metadata) if earlier == 5 => {
                    let partition = (Arc::clone(&metadata.topic), metadata.partition);
                    self.0.insert(partition, metadata.offset);
                    return Ok(metadata);
                }
                Ok(_) => earlier += 1,
                // The record before was not written, so this one leaves a gap.
                Err(KrafkaError::OutOfOrderSequence { .. }) if earlier > 0 && gaps < 5 => {
                    (earlier, gaps) = (0, gaps + 1);
                }
                Err(error) => return Err(error),
            }
        }
    }
}

/// Durability tripwire on the send acknowledgement (krafka ≥ 0.13).
///
/// `RecordMetadata::delivery` states what the broker actually confirmed —
/// `offset == -1` alone cannot distinguish "idempotent-deduplicated (durable)"
/// from "acks = 0 (no guarantee at all)". Every producer in this server is
/// built with `acks = All`, so an `Unacknowledged` confirmation can only mean a
/// misconfiguration slipped through — fail the send instead of silently
/// downgrading the delivery contract.
pub(crate) fn enforce_durable_confirmation(
    metadata: &RecordMetadata,
    context: &str,
) -> rustcdc::core::Result<()> {
    if metadata.is_unacknowledged() {
        return Err(RtError::StateError(format!(
            "Kafka {context} send returned an unacknowledged delivery confirmation \
             (acks = 0 semantics); refusing to treat it as durable"
        )));
    }
    if metadata.is_deduplicated() {
        tracing::debug!(
            topic = %metadata.topic,
            partition = metadata.partition,
            "Kafka {context} send deduplicated by idempotent producer — data already durable"
        );
    }
    Ok(())
}

// `KafkaSink` deliberately does **not** implement `SinkAdapter`.
//
// A correct Kafka send needs the codec, the message key and the delete tombstone, and all
// three live in `SinkBinding`. Driving the sink through the binding is the only way to get
// them; a bare-sink impl would ignore the codec, and an empty key pins every event to one
// murmur2("") partition. Compile errors are better documentation than a comment on a
// footgun.

#[cfg(test)]
#[path = "kafka_tests.rs"]
mod tests;
