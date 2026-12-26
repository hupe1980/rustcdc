//! Amazon SQS dead-letter target.
//!
//! See [`DlqTarget::Sqs`](crate::config::dlq::DlqTarget::Sqs) for why SQS is the right shape
//! for a dead-letter queue and the wrong shape for a sink.
//!
//! # Size limit
//!
//! A queue refuses a body above its `MaximumMessageSize`, and "too large for the sink" is a common
//! reason to be quarantined. A dead-letter write that fails stops the pipeline, so refusing the
//! record would repeat the same crash forever. An oversized record is written without its row
//! instead: it keeps the source offset, says `payload_truncated: true`, and is logged at WARN.

use aws_sdk_sqs::Client;

use crate::config::dlq::SqsDlqConfig;
use crate::dlq::DeadLetterRecord;
use crate::error::AppError;

/// The smallest default a queue was ever created with, for a role that may not read the queue's
/// own setting. Too low drops a payload; too high stops the pipeline.
const FALLBACK_MAX_MESSAGE_BYTES: usize = 256 * 1024;

pub struct SqsDlq {
    client: Client,
    queue_url: String,
    /// FIFO queues need a `MessageGroupId`; standard queues reject one.
    fifo: Option<String>,
    max_message_bytes: usize,
}

impl SqsDlq {
    pub async fn new(config: &SqsDlqConfig) -> Result<Self, AppError> {
        let mut loader = aws_config::defaults(aws_config::BehaviorVersion::latest());
        let region = config
            .region
            .as_deref()
            .or_else(|| region_of(&config.queue_url));
        if let Some(region) = region {
            loader = loader.region(aws_config::Region::new(region.to_string()));
        }
        let aws = loader.load().await;

        // Named explicitly rather than left to the SDK's own error, which reports a missing
        // region as a signing failure at send time — during an incident.
        if aws.region().is_none() {
            return Err(AppError::Other(
                "no AWS region for the SQS dead-letter queue: set `dlq.region`, AWS_REGION, \
                 or a profile region"
                    .to_string(),
            ));
        }

        let queue_url = config.queue_url.trim().to_string();
        let fifo = queue_url
            .ends_with(".fifo")
            .then(|| config.message_group_id.trim().to_string());

        let client = Client::new(&aws);
        let max_message_bytes = max_message_bytes(&client, &queue_url).await;
        Ok(Self {
            client,
            queue_url,
            fifo,
            max_message_bytes,
        })
    }

    pub async fn write(&mut self, record: &DeadLetterRecord) -> Result<(), AppError> {
        let body = encode_within(record, self.max_message_bytes)?;

        let mut send = self
            .client
            .send_message()
            .queue_url(&self.queue_url)
            .message_body(body);

        if let Some(group) = &self.fifo {
            send = send
                .message_group_id(group)
                .message_deduplication_id(deduplication_id(record));
        }

        send.send().await.map_err(|e| {
            AppError::Other(format!(
                "failed to write a dead-letter record to SQS queue '{}': {}",
                self.queue_url,
                aws_sdk_sqs::error::DisplayErrorContext(&e)
            ))
        })?;
        Ok(())
    }
}

/// The region in `https://sqs.<region>.amazonaws.com/…`.
fn region_of(queue_url: &str) -> Option<&str> {
    let host = queue_url.trim().split("://").nth(1)?.split('/').next()?;
    let (region, domain) = host.strip_prefix("sqs.")?.split_once('.')?;
    domain.starts_with("amazonaws.com").then_some(region)
}

async fn max_message_bytes(client: &Client, queue_url: &str) -> usize {
    use aws_sdk_sqs::types::QueueAttributeName::MaximumMessageSize;

    let answer = client
        .get_queue_attributes()
        .queue_url(queue_url)
        .attribute_names(MaximumMessageSize)
        .send()
        .await;
    let reason = match &answer {
        Ok(attributes) => {
            let limit = attributes
                .attributes()
                .and_then(|all| all.get(&MaximumMessageSize))
                .and_then(|value| value.parse().ok());
            if let Some(limit) = limit {
                return limit;
            }
            "the answer holds no MaximumMessageSize".to_string()
        }
        Err(error) => aws_sdk_sqs::error::DisplayErrorContext(error).to_string(),
    };
    tracing::warn!(
        queue_url,
        reason,
        limit_bytes = FALLBACK_MAX_MESSAGE_BYTES,
        "cannot read the dead-letter queue's message limit; grant sqs:GetQueueAttributes to keep \
         larger rows"
    );
    FALLBACK_MAX_MESSAGE_BYTES
}

/// The record as JSON that SQS accepts. It refuses two characters a row may hold, and JSON can
/// name them instead.
fn encode(record: &DeadLetterRecord) -> Result<String, AppError> {
    let line = record.to_line()?;
    if !line.contains(['\u{fffe}', '\u{ffff}']) {
        return Ok(line);
    }
    Ok(line
        .replace('\u{fffe}', "\\ufffe")
        .replace('\u{ffff}', "\\uffff"))
}

/// The record as JSON, without its row when it would be above `limit`.
fn encode_within(record: &DeadLetterRecord, limit: usize) -> Result<String, AppError> {
    let full = encode(record)?;
    if full.len() <= limit {
        return Ok(full);
    }

    let line = encode(&record.without_payload(full.len()))?;
    tracing::warn!(
        target: "rustcdc_audit",
        action = "dead_letter_truncated",
        table = %record.table,
        source_offset = %record.source_offset,
        original_bytes = full.len(),
        limit_bytes = limit,
        "a quarantined event is above the queue's message limit and was written without its row; \
         read it again from the source offset, or use a file or Kafka dead-letter target"
    );

    if line.len() > limit {
        return Err(AppError::Other(format!(
            "a dead-letter record is above the queue's limit of {limit} bytes even without its row \
             ({} bytes): the error text is too long. Use a file or Kafka dead-letter target.",
            line.len()
        )));
    }
    Ok(line)
}

/// The identity of one quarantined event.
///
/// The offset alone is not one: the rows of a snapshot, or of one multi-row write, can share it, and
/// SQS drops a record whose id it has seen. So the event is part of the id. A record without its
/// event has a unique id, because a repeated record is better than a lost one.
///
/// Hashed because SQS allows 128 characters.
fn deduplication_id(record: &DeadLetterRecord) -> String {
    use sha2::{Digest, Sha256};
    use std::sync::atomic::{AtomicU64, Ordering};

    static WITHOUT_EVENT: AtomicU64 = AtomicU64::new(0);

    let mut hasher = Sha256::new();
    for part in [&record.table, &record.source_offset, &record.sink] {
        hasher.update(part.as_bytes());
        hasher.update([0]);
    }
    if record.event.is_null() {
        hasher.update(record.ts_ms.to_be_bytes());
        hasher.update(WITHOUT_EVENT.fetch_add(1, Ordering::Relaxed).to_be_bytes());
    } else {
        hasher.update(record.event.to_string().as_bytes());
    }
    hex::encode(hasher.finalize())
}

#[cfg(test)]
mod tests {
    use super::{deduplication_id, encode_within, region_of};
    use crate::dlq::DeadLetterRecord;
    use crate::error::AppError;
    use rustcdc::core::{Event, Operation, SourceMetadata};

    fn record(offset: &str, payload_bytes: usize) -> DeadLetterRecord {
        let event = Event::builder("orders", Operation::Insert)
            .after(serde_json::json!({ "id": 1, "blob": "x".repeat(payload_bytes) }))
            .source(SourceMetadata::new("postgres", offset, 1))
            .ts(1)
            .schema("public")
            .primary_key(["id"])
            .build();
        DeadLetterRecord::new("kafka", &event, &AppError::Other("too large".to_string()))
    }

    /// The deduplication id must identify the *event*, not the moment it was written —
    /// otherwise a retried DLQ write enqueues the same quarantined event twice.
    #[test]
    fn the_deduplication_id_is_stable_for_one_event_and_differs_between_events() {
        let first = record("0/100", 8);
        let second = record("0/100", 8);
        assert_eq!(
            deduplication_id(&first),
            deduplication_id(&second),
            "the same event must produce the same id even though `ts_ms` differs"
        );
        assert_ne!(
            deduplication_id(&first),
            deduplication_id(&record("0/200", 8))
        );
        assert_ne!(
            deduplication_id(&first),
            deduplication_id(&record("0/100", 9)),
            "two rows at one offset are two records"
        );
        let hidden = first.without_payload(1);
        assert_ne!(
            deduplication_id(&hidden),
            deduplication_id(&hidden),
            "records without a row cannot be told apart, so neither may be dropped"
        );
        // SQS caps the id at 128 characters; a hex SHA-256 is 64.
        assert_eq!(deduplication_id(&first).len(), 64);
    }

    /// AWS allows 1 MiB, and a queue may be set to less.
    #[test]
    fn a_row_is_kept_up_to_the_limit_of_the_queue() {
        let large = record("0/100", 300 * 1024);
        assert!(encode_within(&large, 1024 * 1024).unwrap().contains("xxxx"));

        let line = encode_within(&large, 256 * 1024).unwrap();
        let line: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(line["payload_truncated"], true);
        assert_eq!(line["source_offset"], "0/100");
    }

    /// SQS refuses a message with either character, and a refused dead letter stops the pipeline.
    #[test]
    fn a_character_sqs_refuses_is_escaped_in_the_record() {
        let mut hidden = record("0/100", 8);
        hidden.event["after"]["blob"] = "a\u{fffe}b\u{ffff}c".into();
        let line = encode_within(&hidden, 1024 * 1024).unwrap();
        assert!(!line.contains(['\u{fffe}', '\u{ffff}']));
        let read: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(read["event"], hidden.event);
    }

    #[test]
    fn the_region_comes_from_the_queue_url() {
        for (url, region) in [
            (
                "https://sqs.eu-central-1.amazonaws.com/123456789012/cdc-dlq",
                Some("eu-central-1"),
            ),
            (
                "https://sqs.cn-north-1.amazonaws.com.cn/123456789012/q",
                Some("cn-north-1"),
            ),
            ("http://localhost:4566/000000000000/q", None),
        ] {
            assert_eq!(region_of(url), region, "{url}");
        }
    }

    /// Truncation must keep everything an operator acts on.
    ///
    /// The source offset is the field that makes a manual replay possible; the payload is a
    /// convenience copy of a row that still exists upstream.
    #[test]
    fn a_truncated_record_keeps_the_fields_that_make_it_actionable() {
        let original = record("0/16B6A70", 64);
        let truncated = original.without_payload(900_000);

        assert_eq!(truncated.source_offset, "0/16B6A70");
        assert_eq!(truncated.table, "public.orders");
        assert_eq!(truncated.sink, "kafka");
        assert_eq!(truncated.error, original.error);
        assert!(truncated.payload_truncated);
        assert_eq!(truncated.original_bytes, Some(900_000));
        assert!(
            truncated.event.is_null(),
            "the payload is what gets dropped, and it must be visibly absent rather than \
             a partial value someone might trust"
        );
    }
}
