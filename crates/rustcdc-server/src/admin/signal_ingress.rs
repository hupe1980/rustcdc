//! The Kafka signal channel: operator commands read from a topic.
//!
//! A command stays on the topic until it has an outcome. The loop runs a record, records it in
//! the [`ProcessedSignalLedger`](signal_ledger::ProcessedSignalLedger), and only then commits
//! past it, so a process that stops in between is given the record again and either runs it or
//! finds it settled.

use std::collections::{BTreeMap, HashSet};

use krafka::consumer::{
    AutoOffsetReset, Consumer, ConsumerRecord, OffsetAndMetadata, TopicPartition,
};

use super::*;
use crate::config::schema::AdminSignalIngressKafkaConfig;

/// Pause between two attempts to consume.
const RECONNECT_DELAY: Duration = Duration::from_secs(1);

/// How often the loop looks whether a running command has its outcome.
const OUTCOME_POLL_INTERVAL: Duration = Duration::from_millis(50);

type Partition = (String, i32);
type Shutdown = tokio::sync::watch::Receiver<bool>;

/// How far each partition of a batch may be committed.
#[derive(Default)]
struct BatchProgress {
    offsets: BTreeMap<Partition, i64>,
    /// A record has no outcome yet. Everything after it waits for its redelivery.
    held: bool,
}

impl AdminState {
    pub(super) fn spawn_signal_ingress_worker(&self, config: AdminSignalIngressKafkaConfig) {
        let admin = self.clone();
        let mut shutdown = self.workers.subscribe();
        self.workers.track(tokio::spawn(async move {
            while !*shutdown.borrow_and_update() {
                if let Err(error) = admin.consume_signals(&config, &mut shutdown).await {
                    tracing::warn!(
                        topic = %config.topic,
                        %error,
                        "the Kafka signal channel is interrupted; reconnecting"
                    );
                }
                tokio::select! {
                    _ = tokio::time::sleep(RECONNECT_DELAY) => {}
                    _ = shutdown.changed() => break,
                }
            }
        }));
    }

    async fn consume_signals(
        &self,
        config: &AdminSignalIngressKafkaConfig,
        shutdown: &mut Shutdown,
    ) -> Result<(), String> {
        let auth = config
            .security
            .to_auth_config()
            .map_err(|error| format!("admin.signal_ingress_kafka.security: {error}"))?;
        let consumer = crate::sink::kafka_builder(
            config.normalized_brokers().join(","),
            config.client_id.clone(),
            Duration::from_secs(1),
            auth,
        )
        .connect()
        .await
        .map_err(|error| error.to_string())?
        .consumer(config.group_id.clone())
        // A signal is a command, not state: a group that never ran must not replay every
        // command the topic still holds.
        .auto_offset_reset(AutoOffsetReset::Latest)
        .enable_auto_commit(false)
        .build()
        .await
        .map_err(|error| error.to_string())?;

        let outcome = self.poll_signals(&consumer, config, shutdown).await;
        let _ = consumer.close().await;
        outcome
    }

    async fn poll_signals(
        &self,
        consumer: &Consumer,
        config: &AdminSignalIngressKafkaConfig,
        shutdown: &mut Shutdown,
    ) -> Result<(), String> {
        consumer
            .subscribe([config.topic.as_str()])
            .await
            .map_err(|error| format!("subscribe: {error}"))?;

        let mut started = HashSet::new();
        while !*shutdown.borrow_and_update() {
            let records = consumer
                .poll(Duration::from_millis(config.poll_timeout_ms))
                .await
                .map_err(|error| format!("poll: {error}"))?;
            commit_start(consumer, &records, &mut started).await?;
            if records.is_empty() {
                continue;
            }

            let progress = self.run_signal_batch(&records, shutdown).await;
            commit(consumer, progress.offsets).await?;
            if progress.held {
                // The consumer has read past the record; only a new one starts at it again.
                return Ok(());
            }
        }
        Ok(())
    }

    async fn run_signal_batch(
        &self,
        records: &[ConsumerRecord],
        shutdown: &Shutdown,
    ) -> BatchProgress {
        let mut progress = BatchProgress::default();
        for record in records {
            let partition = (record.topic.to_string(), record.partition);
            if !self.settle_signal(record, shutdown).await {
                progress.offsets.entry(partition).or_insert(record.offset);
                progress.held = true;
                break;
            }
            progress.offsets.insert(partition, record.offset + 1);
        }
        progress
    }

    /// Run one record's command and record that it has an outcome.
    ///
    /// `false` when it has none: the queue was full, or this process is stopping.
    async fn settle_signal(&self, record: &ConsumerRecord, shutdown: &Shutdown) -> bool {
        let key = signal_ledger::kafka_ingress_key(&record.topic, record.partition, record.offset);
        if self.signal_ledger.contains(&key) {
            return true;
        }

        let payload = record.value.as_deref().unwrap_or_default();
        if !payload.trim_ascii().is_empty() {
            match signal_from_record(payload, &key) {
                Ok(envelope) => {
                    if !self.run_ingested_signal(envelope, shutdown).await {
                        return false;
                    }
                }
                // It will be no better the next time, so it is settled.
                Err(reason) => self.reject_ingested_signal(&key, &reason).await,
            }
        }

        if let Err(error) = self.signal_ledger.record(&key) {
            tracing::warn!(
                %key,
                %error,
                "could not record a finished signal; a crash before its offset is committed \
                 would run it a second time"
            );
        }
        true
    }

    async fn run_ingested_signal(
        &self,
        envelope: SignalActionEnvelope,
        shutdown: &Shutdown,
    ) -> bool {
        let key = envelope.key();
        if let SignalOutcome::Refused { error } =
            self.execute_signal_action_envelope(envelope).await
        {
            tracing::warn!(
                signal_id = %key.0,
                action_type = %key.1,
                error,
                "a signal from Kafka could not start; it stays on the topic and is tried again"
            );
            return false;
        }
        loop {
            // First, because a stopping process ends its running commands without having
            // applied them.
            if *shutdown.borrow() {
                return false;
            }
            if !self.signal_inflight.contains_key(&key) {
                return true;
            }
            tokio::time::sleep(OUTCOME_POLL_INTERVAL).await;
        }
    }

    async fn reject_ingested_signal(&self, key: &str, reason: &str) {
        let mut data = self.data.write().await;
        data.signal_ingress_rejections_total =
            data.signal_ingress_rejections_total.saturating_add(1);
        tracing::warn!(
            target: "rustcdc_audit",
            action = "signal_ingress_rejected",
            %key,
            %reason,
            "ignoring an unusable signal record"
        );
    }
}

/// The record's coordinate names a command sent without an id, so that every delivery of it
/// has the same one.
fn signal_from_record(payload: &[u8], key: &str) -> Result<SignalActionEnvelope, String> {
    if payload.len() > SIGNAL_MAX_BYTES {
        return Err(format!(
            "the record is {} bytes; a signal is at most {SIGNAL_MAX_BYTES}",
            payload.len()
        ));
    }
    let request: SignalActionRequest =
        serde_json::from_slice(payload).map_err(|error| error.to_string())?;
    SignalActionEnvelope::new(
        request,
        || key.to_string(),
        "signal_ingress_kafka".to_string(),
        "signal-ingress-kafka",
    )
}

/// Commit where the group starts, before anything runs.
///
/// A group without a committed offset starts at the end of the topic. Left uncommitted, that
/// would be a later end after a restart, past the commands sent in between.
async fn commit_start(
    consumer: &Consumer,
    records: &[ConsumerRecord],
    started: &mut HashSet<Partition>,
) -> Result<(), String> {
    let mut offsets = BTreeMap::new();
    for (topic, partitions) in consumer.assignment().await {
        for id in partitions {
            let partition = (topic.clone(), id);
            if started.contains(&partition) {
                continue;
            }
            // The poll moved the position past the records it returned.
            let first = records
                .iter()
                .find(|record| record.partition == id && *record.topic == *topic)
                .map(|record| record.offset);
            let position = match first {
                Some(offset) => Some(offset),
                None => consumer.position(&topic, id).await,
            };
            if let Some(offset) = position {
                offsets.insert(partition, offset);
            }
        }
    }
    if offsets.is_empty() {
        return Ok(());
    }
    commit(consumer, offsets.clone()).await?;
    started.extend(offsets.into_keys());
    Ok(())
}

async fn commit(consumer: &Consumer, offsets: BTreeMap<Partition, i64>) -> Result<(), String> {
    consumer
        .commit_offsets(offsets.into_iter().map(|((topic, partition), offset)| {
            (
                TopicPartition::new(topic, partition),
                OffsetAndMetadata::new(offset),
            )
        }))
        .await
        .map_err(|error| format!("commit: {error}"))
}
