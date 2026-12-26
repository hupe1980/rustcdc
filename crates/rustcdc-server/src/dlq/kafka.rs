//! Kafka dead-letter topic.
//!
//! This is the target Debezium's baseline uses, and it is the right one for a
//! containerised deployment: a local file lives and dies with the pod, which makes it
//! the wrong medium for the artefact you reach for during an incident.

use bytes::Bytes;
use krafka::Record;
use krafka::error::KrafkaError;
use krafka::producer::{Acks, Producer, RecordMetadata};

use super::DeadLetterRecord;
use crate::config::dlq::KafkaDlqConfig;
use crate::error::AppError;
use crate::sink::AcknowledgedOffsets;

/// The source table the quarantined event came from, `"schema.table"`.
pub const HEADER_SOURCE_TABLE: &str = "__rustcdc.dlq.source.table";
/// The source log position the event carried, for correlating with the upstream log.
pub const HEADER_SOURCE_OFFSET: &str = "__rustcdc.dlq.source.offset";
/// The sink that could not accept the event.
pub const HEADER_SINK: &str = "__rustcdc.dlq.sink";
pub const HEADER_STAGE: &str = "__rustcdc.dlq.stage";
/// The rendered error chain that condemned the event.
pub const HEADER_EXCEPTION_MESSAGE: &str = "__rustcdc.dlq.exception.message";

/// Headers carrying the triage fields, alongside the JSON body that carries everything.
///
/// The body already holds all of this, so the headers are not new information — they are
/// what makes the information *reachable*. A dead-letter topic is read during an incident,
/// usually with `kafka-console-consumer` or a filtering consumer, and without headers
/// every question ("which table is failing?", "is this all one error?") means parsing
/// every record's payload. Header values are the answer to exactly those questions.
///
/// The `__rustcdc.dlq.*` namespace mirrors krafka's own `__krafka.dlq.*` convention
/// without borrowing its names: krafka's headers describe a Kafka record that failed to
/// produce, and these describe a *change event* that no sink would accept. The source
/// table is not a Kafka topic, and conflating the two would mislead anyone who built a
/// consumer against the documented krafka contract.
///
/// The exception message is truncated: a rendered error chain can be arbitrarily long, and
/// a broker rejecting the whole record for an oversized header would lose the dead letter
/// entirely — which is the one outcome a dead-letter queue exists to prevent. The full
/// text is always in the body.
fn dead_letter_headers(record: &DeadLetterRecord) -> Vec<(String, Option<Bytes>)> {
    /// Generous enough for any realistic error chain, small enough that the headers
    /// cannot approach a default `message.max.bytes`.
    const MAX_ERROR_HEADER_BYTES: usize = 2048;

    // Through `crate::text` so the byte budget can never split a character: a header value
    // that is not valid UTF-8 is unreadable by every consumer that assumes text, which is
    // every consumer of a diagnostic header.
    let error = crate::text::truncate_utf8(&record.error, MAX_ERROR_HEADER_BYTES, "… [truncated]");

    // Every value is `Some`: krafka 0.20 distinguishes a null header value from a
    // zero-length one, and each of these is diagnostic text a consumer reads. A `None`
    // would be a different header on the wire.
    vec![
        (
            HEADER_SOURCE_TABLE.to_string(),
            Some(Bytes::from(record.table.clone())),
        ),
        (
            HEADER_SOURCE_OFFSET.to_string(),
            Some(Bytes::from(record.source_offset.clone())),
        ),
        (
            HEADER_SINK.to_string(),
            Some(Bytes::from(record.sink.clone())),
        ),
        (
            HEADER_STAGE.to_string(),
            Some(Bytes::from_static(record.stage.as_str().as_bytes())),
        ),
        (
            HEADER_EXCEPTION_MESSAGE.to_string(),
            Some(Bytes::from(error.into_owned())),
        ),
    ]
}

pub struct KafkaDlq {
    producer: Producer,
    acknowledged: AcknowledgedOffsets,
    topic: String,
}

impl KafkaDlq {
    pub async fn new(config: &KafkaDlqConfig) -> Result<Self, AppError> {
        let auth = config.security.to_auth_config().map_err(AppError::Other)?;

        let producer = crate::sink::kafka_builder(
            config.brokers.clone(),
            config.client_id.clone(),
            std::time::Duration::from_millis(config.request_timeout_ms),
            auth,
        )
        .connect()
        .await
        .map_err(|e| AppError::Other(format!("failed to connect dead-letter producer: {e}")))?
        .producer()
        // `acks=all` + idempotent: a dead-letter record that is not durable is the
        // same as no dead-letter record, and this write happens immediately before
        // the checkpoint advances past the event it describes.
        .acks(Acks::All)
        .idempotent(true)
        .build()
        .await
        .map_err(|e| AppError::Other(format!("failed to build dead-letter producer: {e}")))?;

        Ok(Self {
            producer,
            acknowledged: AcknowledgedOffsets::default(),
            topic: config.topic.clone(),
        })
    }

    /// Record a quarantined event, without its row when the topic refuses it for its size.
    ///
    /// Too large for the sink is a common reason to be here, and a write that fails stops the
    /// pipeline: refusing the record would repeat the same stop at every start.
    pub async fn write(&mut self, record: &DeadLetterRecord) -> Result<(), AppError> {
        let line = record.to_line()?;
        let bytes = line.len();
        let error = match self.send(record, line).await {
            Ok(metadata) => return stored(&metadata),
            Err(error) => error,
        };
        // A `Config` error of a producer that was built means the record is above its own limits.
        if !matches!(error, KrafkaError::Config { .. })
            && !crate::sink::refused_as_too_large(&error)
        {
            return Err(self.failed(&error));
        }
        let record = record.without_payload(bytes);
        let metadata = self
            .send(&record, record.to_line()?)
            .await
            .map_err(|error| self.failed(&error))?;
        stored(&metadata)?;
        tracing::warn!(
            target: "rustcdc_audit",
            action = "dead_letter_truncated",
            table = %record.table,
            source_offset = %record.source_offset,
            original_bytes = bytes,
            topic = %self.topic,
            error = %error,
            "a quarantined event is above the dead-letter topic's limit and was written without its \
             row; read it again from the source offset, or raise the topic's max.message.bytes"
        );
        Ok(())
    }

    fn failed(&self, error: &KrafkaError) -> AppError {
        AppError::Other(format!(
            "failed writing dead-letter record to topic '{}': {error}",
            self.topic
        ))
    }

    async fn send(
        &mut self,
        record: &DeadLetterRecord,
        line: String,
    ) -> krafka::error::Result<RecordMetadata> {
        // Keyed by table so a compacted or partitioned dead-letter topic keeps one
        // table's failures together and in order — which is how they get triaged.
        let mut kafka_record =
            Record::new(self.topic.as_str(), line.into_bytes()).key(record.table.clone());
        kafka_record.headers = dead_letter_headers(record).into();
        self.acknowledged.send(&self.producer, kafka_record).await
    }
}

/// The checkpoint advances past the event next, so an unacknowledged record would be lost.
fn stored(metadata: &RecordMetadata) -> Result<(), AppError> {
    crate::sink::enforce_durable_confirmation(metadata, "dlq")
        .map_err(|e| AppError::Other(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::AppError;
    use rustcdc::core::{Event, Operation, SourceMetadata};

    fn record(error: &str) -> DeadLetterRecord {
        let event = Event::builder("orders", Operation::Insert)
            .after(serde_json::json!({ "id": 7 }))
            .source(SourceMetadata::new("postgres", "0/16B6A70", 1))
            .ts(1)
            .schema("public")
            .primary_key(["id"])
            .build();
        DeadLetterRecord::new("kafka", &event, &AppError::Other(error.to_string()))
    }

    /// Panics on an absent *and* on a null-valued header: every triage header carries
    /// diagnostic text, and krafka 0.20 makes a null value a distinct thing on the wire
    /// that a text-assuming consumer would read as missing.
    fn header<'a>(headers: &'a [(String, Option<Bytes>)], name: &str) -> &'a str {
        let value = headers
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_ref())
            .unwrap_or_else(|| panic!("header {name} must be present"))
            .unwrap_or_else(|| panic!("header {name} must carry a value, not null"));
        std::str::from_utf8(value).expect("header values must be valid UTF-8")
    }

    /// "Too large" is why most rows are quarantined, so the topic refuses many of them as well.
    #[tokio::test]
    async fn a_row_the_topic_refuses_is_recorded_without_the_row() {
        use krafka::{
            error::ErrorCode,
            testing::{ApiKey, Control, FakeBroker},
        };
        let broker = FakeBroker::start().await.unwrap();
        broker.create_topic("dlq", 1);
        let config = serde_json::json!({ "brokers": broker.bootstrap_servers(), "topic": "dlq" });
        let config = serde_json::from_value(config).expect("config");
        let mut dlq = KafkaDlq::new(&config).await.unwrap();
        broker.on_times(ApiKey::Produce, 1, |_| {
            Control::Error(ErrorCode::MessageTooLarge)
        });
        dlq.write(&record("too large")).await.expect("recorded");
        assert_eq!(broker.request_count(ApiKey::Produce), 2);

        // Without its row there is nothing left to leave out.
        broker.on(ApiKey::Produce, |_| {
            Control::Error(ErrorCode::MessageTooLarge)
        });
        dlq.write(&record("too large"))
            .await
            .expect_err("refused twice");
    }

    /// Redpanda can acknowledge a record it takes for an earlier one. Truncating the topic makes
    /// the fake broker give out offsets a second time, which looks the same.
    #[tokio::test]
    async fn a_dead_letter_acknowledged_at_an_earlier_offset_is_sent_again() {
        use krafka::{
            error::ErrorCode,
            testing::{ApiKey, Control, FakeBroker},
        };
        let broker = FakeBroker::start().await.unwrap();
        broker.set_idempotence(false);
        broker.create_topic("dlq", 1);
        let config = serde_json::json!({ "brokers": broker.bootstrap_servers(), "topic": "dlq" });
        let config = serde_json::from_value(config).expect("config");
        let mut dlq = KafkaDlq::new(&config).await.unwrap();
        for _ in 0..2 {
            dlq.write(&record("bad")).await.unwrap();
        }
        broker.truncate("dlq", 0, 0).unwrap();
        // What was not written is a gap in the sequence, which the broker refuses.
        let requests = std::sync::atomic::AtomicU32::new(0);
        broker.on(ApiKey::Produce, move |_| {
            if requests.fetch_add(1, std::sync::atomic::Ordering::Relaxed) == 1 {
                Control::Error(ErrorCode::OutOfOrderSequenceNumber)
            } else {
                Control::Pass
            }
        });
        dlq.write(&record("bad")).await.unwrap();
        // Offsets 0 and 1 were given before, 2 was not.
        assert_eq!(broker.request_count(ApiKey::Produce), 2 + 4);

        // Someone emptied the topic: this is not a mistaken duplicate, and must not stop the
        // pipeline.
        for _ in 0..20 {
            dlq.write(&record("bad")).await.unwrap();
        }
        broker.truncate("dlq", 0, 0).unwrap();
        broker.clear_requests();
        for _ in 0..2 {
            dlq.write(&record("bad")).await.unwrap();
        }
        assert_eq!(broker.request_count(ApiKey::Produce), 6 + 1);
    }

    /// The triage fields are readable without parsing the payload.
    ///
    /// A dead-letter topic is consumed during an incident. Without headers, "which table
    /// is failing?" requires deserialising every record.
    #[test]
    fn a_dead_letter_carries_its_triage_fields_as_headers() {
        let headers = dead_letter_headers(&record("payload size 900 exceeds limit"));

        assert_eq!(header(&headers, HEADER_SOURCE_TABLE), "public.orders");
        assert_eq!(header(&headers, HEADER_SOURCE_OFFSET), "0/16B6A70");
        assert_eq!(header(&headers, HEADER_SINK), "kafka");
        assert!(header(&headers, HEADER_EXCEPTION_MESSAGE).contains("exceeds limit"));
    }

    /// An unbounded error chain must not cost the dead letter its delivery.
    ///
    /// A broker refusing an oversized record would drop the quarantined event entirely,
    /// which is the single outcome this whole subsystem exists to prevent. The body still
    /// carries the untruncated text.
    #[test]
    fn an_oversized_error_is_truncated_rather_than_risking_the_record() {
        let headers = dead_letter_headers(&record(&"e".repeat(64 * 1024)));
        let rendered = header(&headers, HEADER_EXCEPTION_MESSAGE);

        assert!(
            rendered.len() < 4096,
            "the header must be bounded, got {} bytes",
            rendered.len()
        );
        assert!(rendered.ends_with("[truncated]"));
    }

    /// Truncation must not slice a character in half.
    ///
    /// A header value that is not valid UTF-8 is unreadable by every consumer that assumes
    /// text — which is every consumer of a diagnostic header.
    #[test]
    fn truncation_respects_character_boundaries() {
        // Three-byte characters, so a naive byte slice at the limit lands mid-character.
        let headers = dead_letter_headers(&record(&"世".repeat(4096)));
        let value = headers
            .iter()
            .find(|(key, _)| key == HEADER_EXCEPTION_MESSAGE)
            .and_then(|(_, value)| value.clone())
            .expect("exception header");

        std::str::from_utf8(value.as_ref()).expect("a truncated header must still be valid UTF-8");
    }
}
