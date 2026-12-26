//! The events of an open source transaction, and where a restart inside one resumes.
//!
//! A connector learns how many events a transaction has only at its commit, and stamps that
//! total on each one. Holding every event until then makes memory grow with the transaction,
//! which a large enough transaction turns into an out-of-memory kill — and, since the source
//! resends the same transaction after a restart, into a loop. [`TransactionBuffer`] bounds it:
//! past its limit it releases events before the commit, without a total.
//!
//! A transaction released in parts can be checkpointed part-way through. The checkpoint then
//! records how many of its data events were delivered ([`TransactionResume`]), the source
//! resumes from before the transaction, and the buffer drops that many again. Schema-change
//! events are not counted: PostgreSQL emits one inside a transaction only when the session saw
//! the relation with another shape first, so a replay need not reproduce it.

use crate::checkpoint::TransactionResume;
use crate::core::{Error, Event, LogOrder, Result};

/// The open transaction's events not yet released, with their estimated size.
#[derive(Debug)]
pub(crate) struct TransactionBuffer {
    events: Vec<Event>,
    bytes: u64,
    next_index: u32,
    limit_bytes: u64,
    /// Indexes of the open transaction's events that are not data events.
    non_data: Vec<u32>,
    /// Data events still to drop, because a checkpoint says they were delivered.
    skip: u32,
    skipped: u32,
    /// Where the open transaction stands in its log, when the source can say; see [`TxOrder`].
    order: Option<TxOrder>,
}

/// A transaction's place in the log `scope` names: `position` grows with every transaction of the
/// scope and is the same whenever the transaction is read again. Its changes are told apart by
/// their number among the data events, which a replay reproduces; the event index it does not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TxOrder {
    pub(crate) scope: u64,
    pub(crate) position: [u64; 2],
}

/// Which of a committed transaction's events were not data events: what turns an event's
/// index into the number of data events delivered through it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct TransactionLayout {
    non_data: Vec<u32>,
}

impl TransactionLayout {
    /// Data events of the transaction at or before `event_index`.
    pub(crate) fn data_through(&self, event_index: u32) -> u32 {
        let non_data = self.non_data.iter().filter(|&&i| i <= event_index).count() as u32;
        (event_index + 1).saturating_sub(non_data)
    }
}

impl TransactionBuffer {
    pub(crate) fn new(limit_bytes: u64) -> Self {
        Self {
            events: Vec::new(),
            bytes: 0,
            next_index: 0,
            limit_bytes,
            non_data: Vec::new(),
            skip: 0,
            skipped: 0,
            order: None,
        }
    }

    /// Start a new transaction, dropping anything held for the previous one, and drop its
    /// first `skip` data events.
    pub(crate) fn begin(&mut self, skip: u32, order: Option<TxOrder>) {
        self.events.clear();
        self.bytes = 0;
        self.next_index = 0;
        self.non_data.clear();
        self.skip = skip;
        self.skipped = 0;
        self.order = order;
    }

    /// Drop the open transaction's events: it was rolled back.
    ///
    /// Fails when some were already released, because a delivered event cannot be taken back.
    #[cfg(any(feature = "mysql", test))]
    pub(crate) fn roll_back(&mut self, tx_label: &str) -> Result<()> {
        let released = (self.next_index - self.skipped) as usize > self.events.len();
        if released || self.skipped > 0 {
            return Err(Error::Unrecoverable(format!(
                "transaction {tx_label} was rolled back after some of its events had been \
                 delivered, because it outgrew the transaction buffer. Raise \
                 transaction_buffer_bytes, then re-snapshot the tables it changed"
            )));
        }
        self.begin(0, None);
        Ok(())
    }

    /// Events held for the open transaction.
    #[cfg(any(feature = "postgres", test))]
    pub(crate) fn len(&self) -> usize {
        self.events.len()
    }

    /// The index the next event of the open transaction takes.
    pub(crate) fn next_index(&self) -> u32 {
        self.next_index
    }

    /// The open transaction's layout so far.
    pub(crate) fn layout(&self) -> TransactionLayout {
        TransactionLayout {
            non_data: self.non_data.clone(),
        }
    }

    /// Add an event of the open transaction, numbering it, and return what to release now.
    ///
    /// Empty while the transaction fits. Past the limit, every held event but the newest:
    /// keeping one back means the transaction's last event is always still held at the
    /// commit, and carries the total that marks its end. So one event is held whatever its
    /// size.
    pub(crate) fn push(&mut self, mut event: Event) -> Vec<Event> {
        let index = self.next_index;
        self.next_index = self.next_index.saturating_add(1);
        let data = !event.op.is_schema_change();
        if !data {
            self.non_data.push(index);
        }
        if self.skip > 0 {
            // Before the last delivered data event, so delivered already — a schema-change
            // event there included, if this session emits one at all.
            if data {
                self.skip -= 1;
                self.skipped += 1;
            }
            return Vec::new();
        }
        if let Some(tx) = event.transaction.as_mut() {
            tx.event_index = index;
            tx.log_order = self.order.filter(|_| data).map(|order| {
                let [a, b] = order.position;
                // Skipped data events count: they are part of the numbering.
                let number = index - self.non_data.len() as u32;
                LogOrder::new(order.scope, [a, b, u64::from(number), 0])
            });
        }
        self.bytes = self
            .bytes
            .saturating_add(event.estimated_serialized_bytes() as u64);
        self.events.push(event);

        if self.bytes <= self.limit_bytes || self.events.len() < 2 {
            return Vec::new();
        }
        let newest = self.events.pop().expect("at least two events are held");
        self.bytes = newest.estimated_serialized_bytes() as u64;
        std::mem::replace(&mut self.events, vec![newest])
    }

    /// The open transaction committed: stamp its total on the events still held and return
    /// them with its layout.
    ///
    /// Fails when a resume asked to drop more data events than the transaction had: the
    /// checkpoint does not describe this transaction, and completing would report as
    /// delivered rows nobody saw.
    pub(crate) fn commit(&mut self, tx_label: &str) -> Result<(Vec<Event>, TransactionLayout)> {
        if self.skip > 0 {
            return Err(Error::Unrecoverable(format!(
                "the checkpoint says {} data events of transaction {tx_label} were delivered, \
                 but it has only {}. The checkpoint does not describe this transaction; \
                 resuming would skip rows that were never delivered",
                self.skip + self.skipped,
                self.skipped,
            )));
        }
        let total = self.next_index;
        for event in &mut self.events {
            if let Some(tx) = event.transaction.as_mut() {
                tx.total_events = Some(total);
            }
        }
        self.bytes = 0;
        self.next_index = 0;
        let layout = TransactionLayout {
            non_data: std::mem::take(&mut self.non_data),
        };
        Ok((std::mem::take(&mut self.events), layout))
    }
}

/// Where a restart resumes inside a transaction: `delivered` data events through `event_index`.
pub(crate) fn resume_within(
    tx_id: Option<u64>,
    layout: &TransactionLayout,
    event_index: u32,
    filter: &str,
) -> Option<TransactionResume> {
    let delivered = layout.data_through(event_index);
    (delivered > 0).then(|| TransactionResume {
        tx_id,
        delivered,
        filter: filter.to_owned(),
    })
}

/// A stable fingerprint of what a source captures: an in-transaction position counts events
/// under one filter, and means nothing under another.
///
/// FNV-1a 64 over the fields in order; fields separated by U+001F, entries by U+001E. Not
/// `DefaultHasher`: its output is not promised to stay the same across Rust releases, and this
/// one is stored.
pub(crate) fn capture_filter_fingerprint(fields: &[&[String]]) -> String {
    format!("{:016x}", stable_hash(fields))
}

/// See [`capture_filter_fingerprint`].
pub(crate) fn stable_hash(fields: &[&[String]]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    let mut feed = |bytes: &[u8]| {
        for &byte in bytes {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
    };
    for field in fields {
        for entry in *field {
            feed(entry.as_bytes());
            feed(&[0x1e]);
        }
        feed(&[0x1f]);
    }
    hash
}

/// What a source does with a recorded in-transaction position at the first transaction it
/// decodes after resuming.
pub(crate) enum ResumeDecision {
    /// Drop this many data events.
    Skip(u32),
    /// The capture filter changed: replay the transaction whole.
    ReplayWhole,
}

/// Decide what the first transaction after a resume does with `resume`.
///
/// `tx_id` is the transaction's id when the source has one that is stable across restarts.
pub(crate) fn decide_resume(
    resume: &TransactionResume,
    tx_id: Option<u64>,
    filter: &str,
    source: &str,
) -> Result<ResumeDecision> {
    if let (Some(recorded), Some(actual)) = (resume.tx_id, tx_id)
        && recorded != actual
    {
        return Err(Error::Unrecoverable(format!(
            "{source} resumed inside transaction {recorded}, but the first transaction the \
             stream decoded is {actual}. The checkpoint does not match the stream; refusing \
             to guess which rows were delivered"
        )));
    }
    if resume.filter != filter {
        tracing::warn!(
            target: "rustcdc::source",
            source,
            delivered = resume.delivered,
            "the capture filter changed while a transaction was partly delivered; replaying \
             that transaction whole, so its first {} events arrive again",
            resume.delivered,
        );
        return Ok(ResumeDecision::ReplayWhole);
    }
    Ok(ResumeDecision::Skip(resume.delivered))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::{Operation, TransactionMetadata};

    fn row(id: u32) -> Event {
        let mut event = Event::builder("t", Operation::Insert)
            .after(serde_json::json!({ "id": id.to_string(), "pad": "x".repeat(64) }))
            .build();
        event.transaction = Some(TransactionMetadata {
            tx_id: 7,
            total_events: None,
            event_index: 0,
            log_order: None,
        });
        event
    }

    fn schema() -> Event {
        let mut event = Event::builder("t", Operation::SchemaChange).build();
        event.transaction = Some(TransactionMetadata {
            tx_id: 7,
            total_events: None,
            event_index: 0,
            log_order: None,
        });
        event
    }

    fn ids(events: &[Event]) -> Vec<String> {
        events
            .iter()
            .filter_map(|e| Some(e.after.as_ref()?["id"].as_str()?.to_owned()))
            .collect()
    }

    /// The order of a change is the same in a replay that brings no schema change and in one
    /// resumed part-way, though its event index is not.
    #[test]
    fn a_replay_reproduces_every_changes_order() {
        let orders = |skip: u32, events: Vec<Event>| {
            let mut buffer = TransactionBuffer::new(u64::MAX);
            let place = TxOrder {
                scope: 9,
                position: [100, 0],
            };
            buffer.begin(skip, Some(place));
            for event in events {
                buffer.push(event);
            }
            let (events, _) = buffer.commit("7").unwrap();
            events
                .iter()
                .map(|event| event.transaction.as_ref().unwrap().log_order)
                .collect::<Vec<_>>()
        };
        let at = |n| Some(LogOrder::new(9, [100, 0, n, 0]));
        assert_eq!(
            orders(0, vec![row(0), schema(), row(1), row(2)]),
            [at(0), None, at(1), at(2)]
        );
        assert_eq!(
            orders(0, vec![row(0), row(1), row(2)]),
            [at(0), at(1), at(2)]
        );
        assert_eq!(orders(1, vec![row(0), row(1), row(2)]), [at(1), at(2)]);
    }

    /// A resumed transaction drops exactly the delivered prefix and keeps the original
    /// numbering, so its total and the last event's index still agree.
    #[test]
    fn a_resume_drops_the_delivered_prefix_and_keeps_the_numbering() {
        let mut buffer = TransactionBuffer::new(u64::MAX);
        buffer.begin(3, None);
        for id in 0..6 {
            assert!(buffer.push(row(id)).is_empty());
        }
        let (events, _) = buffer.commit("7").unwrap();
        assert_eq!(ids(&events), ["3", "4", "5"]);
        let indexes: Vec<u32> = events
            .iter()
            .map(|e| e.transaction.as_ref().unwrap().event_index)
            .collect();
        assert_eq!(indexes, [3, 4, 5]);
        assert!(
            events
                .iter()
                .all(|e| e.transaction.as_ref().unwrap().total_events == Some(6))
        );
    }

    /// A schema-change event is not a data event: the count a checkpoint stores skips it,
    /// so a replay that does not emit it lands on the same row.
    #[test]
    fn schema_change_events_are_not_counted_as_delivered() {
        let mut buffer = TransactionBuffer::new(u64::MAX);
        buffer.begin(0, None);
        buffer.push(row(0));
        buffer.push(schema());
        buffer.push(row(1));
        let (_, layout) = buffer.commit("7").unwrap();
        assert_eq!(layout.data_through(0), 1);
        assert_eq!(layout.data_through(1), 1, "the schema event adds nothing");
        assert_eq!(layout.data_through(2), 2);

        // The replay of that transaction without the schema event drops exactly row 0.
        let mut replay = TransactionBuffer::new(u64::MAX);
        replay.begin(layout.data_through(1), None);
        replay.push(row(0));
        replay.push(row(1));
        let (events, _) = replay.commit("7").unwrap();
        assert_eq!(ids(&events), ["1"]);
    }

    /// A checkpoint claiming more delivered events than the transaction holds is refused,
    /// rather than completing as if those rows had been delivered.
    #[test]
    fn a_resume_past_the_end_of_the_transaction_fails() {
        let mut buffer = TransactionBuffer::new(u64::MAX);
        buffer.begin(10, None);
        for id in 0..6 {
            buffer.push(row(id));
        }
        let error = buffer.commit("7").unwrap_err();
        assert!(matches!(error, Error::Unrecoverable(_)), "{error:?}");
        assert!(error.to_string().contains("10"), "{error}");
    }

    /// Past the limit events are released before the commit, all but the newest.
    #[test]
    fn past_the_limit_all_but_the_newest_are_released() {
        let mut buffer = TransactionBuffer::new(1);
        buffer.begin(0, None);
        assert!(buffer.push(row(0)).is_empty(), "one event is always held");
        let released = buffer.push(row(1));
        assert_eq!(ids(&released), ["0"]);
        assert_eq!(buffer.len(), 1);
        let (rest, _) = buffer.commit("7").unwrap();
        assert_eq!(ids(&rest), ["1"]);
        assert_eq!(rest[0].transaction.as_ref().unwrap().total_events, Some(2));
        assert_eq!(released[0].transaction.as_ref().unwrap().total_events, None);
    }

    #[test]
    fn a_rollback_drops_held_events_and_refuses_released_ones() {
        let mut buffer = TransactionBuffer::new(u64::MAX);
        buffer.begin(0, None);
        buffer.push(row(0));
        buffer.roll_back("7").unwrap();
        assert!(buffer.commit("7").unwrap().0.is_empty());

        let mut buffer = TransactionBuffer::new(1);
        buffer.begin(0, None);
        buffer.push(row(0));
        assert_eq!(buffer.push(row(1)).len(), 1, "one event is released early");
        let error = buffer.roll_back("7").unwrap_err();
        assert!(matches!(error, Error::Unrecoverable(_)), "{error:?}");
    }

    /// The fingerprint is stored in checkpoints, so it must not change between builds.
    #[test]
    fn the_capture_filter_fingerprint_is_stable() {
        let include = vec!["public.orders".to_string()];
        let exclude: Vec<String> = Vec::new();
        assert_eq!(
            capture_filter_fingerprint(&[&include, &exclude]),
            capture_filter_fingerprint(&[&include, &exclude]),
        );
        assert_eq!(
            capture_filter_fingerprint(&[&include, &exclude]),
            "5d0d449274f55b95"
        );
        assert_ne!(
            capture_filter_fingerprint(&[&include, &exclude]),
            capture_filter_fingerprint(&[&exclude, &include]),
            "which list a table is in matters"
        );
    }

    #[test]
    fn a_resume_into_another_transaction_is_refused() {
        let resume = TransactionResume {
            tx_id: Some(7),
            delivered: 2,
            filter: "f".into(),
        };
        let error = decide_resume(&resume, Some(8), "f", "postgres")
            .err()
            .unwrap();
        assert!(error.to_string().contains('7') && error.to_string().contains('8'));
        assert!(matches!(
            decide_resume(&resume, Some(7), "f", "postgres").unwrap(),
            ResumeDecision::Skip(2)
        ));
        assert!(matches!(
            decide_resume(&resume, Some(7), "g", "postgres").unwrap(),
            ResumeDecision::ReplayWhole
        ));
        // A source without a stable id relies on the resume position alone.
        assert!(matches!(
            decide_resume(&resume, None, "f", "mysql").unwrap(),
            ResumeDecision::Skip(2)
        ));
    }
}
