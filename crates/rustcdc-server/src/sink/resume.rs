//! Resuming into a destination that records how far it got.
//!
//! Snowflake keeps an offset token per channel; Iceberg keeps one in each snapshot summary.
//! Both hold a [`Position`] this module writes. Two questions are asked of it, and each has an
//! answer that cannot skip an event the destination lacks:
//!
//! * **After a restart**, which replayed events are there already? Only the source's own order of
//!   changes survives a restart, so exactly the changes at or before the stored one are skipped.
//!   A snapshot row or a schema change has no such order: a replay may bring others, or none. They
//!   are always delivered, and so can repeat.
//! * **On a retry in this process**, which events of the batch landed? The rows sent are known one
//!   by one, so exactly those are skipped, whatever their kind.

use std::collections::HashMap;

use rustcdc::core::{Event, LogOrder};

use crate::state::DurableCheckpoint;

/// What a destination holds, as recorded with its last commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Position {
    /// The durable checkpoint the last row was sent after.
    pub(crate) checkpoint: u64,
    /// The process that sent it. `seq` counts within it.
    run: u64,
    seq: u64,
    /// The last source change the destination holds: every earlier one of its scope that goes
    /// there is there too, or below the checkpoint.
    order: Option<LogOrder>,
}

/// The form of an encoded [`Position`], for the errors that meet another one.
pub(crate) const POSITION_FORM: &str = "<checkpoint>:<run>:<sequence>:<log order>";

impl Position {
    pub(crate) fn encode(&self) -> String {
        let order = self.order.map_or_else(
            || "-".to_string(),
            |order| {
                let [a, b, c, d] = order.key();
                format!("{:016x}.{a:x}.{b:x}.{c:x}.{d:x}", order.scope())
            },
        );
        format!("{}:{:016x}:{}:{order}", self.checkpoint, self.run, self.seq)
    }

    pub(crate) fn parse(token: &str) -> Option<Self> {
        let mut parts = token.split(':');
        let checkpoint = parts.next()?.parse().ok()?;
        let run = parts.next().filter(|run| run.len() == 16)?;
        let run = u64::from_str_radix(run, 16).ok()?;
        let seq = parts.next()?.parse().ok()?;
        let order = match parts.next()? {
            "-" => None,
            order => {
                let mut fields = order.split('.').map(|n| u64::from_str_radix(n, 16).ok());
                let mut next = || fields.next().flatten();
                let order = LogOrder::new(next()?, [next()?, next()?, next()?, next()?]);
                if fields.next().is_some() {
                    return None;
                }
                Some(order)
            }
        };
        parts.next().is_none().then_some(Self {
            checkpoint,
            run,
            seq,
            order,
        })
    }

    /// Whether a destination at this position holds the row sent at `other`. Another process's
    /// position says nothing about it.
    pub(crate) fn covers(&self, other: &Self) -> bool {
        self.run == other.run && self.seq >= other.seq
    }
}

/// Numbers the rows one sink sends, and tells a retried batch from a new one.
#[derive(Debug)]
pub(crate) struct Sender {
    durable: DurableCheckpoint,
    /// What the pipeline does between source and sink. It is part of every stored order: under
    /// other routes or transforms a change may never have been meant for the destination, or
    /// have failed on its way to another.
    pipeline: u64,
    run: u64,
    seq: u64,
    /// Attempts at the open batch, and before it.
    attempt: u64,
    in_batch: bool,
    /// Events skipped because the destination holds them.
    pub(crate) skipped: u64,
}

impl Sender {
    pub(crate) fn new(durable: DurableCheckpoint, pipeline: u64) -> Self {
        Self {
            durable,
            pipeline,
            run: uuid::Uuid::new_v4().as_u64_pair().0,
            seq: 0,
            attempt: 0,
            in_batch: false,
            skipped: 0,
        }
    }

    pub(crate) fn checkpoint(&self) -> u64 {
        self.durable.get()
    }

    /// An attempt at a batch starts. `true` when it repeats one that never ended.
    pub(crate) fn begin_batch(&mut self) -> bool {
        self.attempt += 1;
        std::mem::replace(&mut self.in_batch, true)
    }

    /// The batch was delivered; it will not be sent again.
    pub(crate) fn end_batch(&mut self) {
        self.in_batch = false;
    }

    /// The change's order, bound to what this pipeline does with changes.
    fn order(&self, event: &Event) -> Option<LogOrder> {
        let order = event.transaction.as_ref()?.log_order?;
        let scope = (order.scope() ^ self.pipeline).wrapping_mul(0x0000_0100_0000_01b3);
        Some(LogOrder::new(scope, order.key()))
    }
}

/// Which event a row was, within one process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Identity {
    /// Not the content: an encrypting mask gives the retried event another ciphertext.
    Change(LogOrder),
    Content(u128),
}

#[derive(Debug)]
struct Sent {
    attempt: u64,
    seq: u64,
    identity: Identity,
}

/// What one destination holds, and which events it therefore does not need.
#[derive(Debug, Default)]
pub(crate) struct Resume {
    /// Skip nothing after a restart; see [`Resume::repeating`].
    repeats: bool,
    /// The position another process left: what a restart resumes from.
    found: Option<Position>,
    /// The last source change the destination holds or was sent.
    last: Option<LogOrder>,
    /// The open batch's rows sent and not known to have landed, over all its attempts: a commit
    /// given up as lost can still arrive.
    sent: Vec<Sent>,
    /// The open batch's rows known to have landed.
    landed: Vec<Identity>,
    /// `landed`, counted down as this attempt meets them.
    due: HashMap<Identity, usize>,
}

impl Resume {
    /// A destination whose events another start of the pipeline may send elsewhere, so that its
    /// position does not say which replayed ones it holds: they repeat there.
    pub(crate) fn repeating() -> Self {
        Self {
            repeats: true,
            ..Self::default()
        }
    }

    /// The destination was read before an attempt starts: it stands at `committed`.
    pub(crate) fn arm(&mut self, sender: &Sender, committed: Option<Position>) {
        self.last = committed.as_ref().and_then(|position| position.order);
        self.observe(sender, committed);
        self.due.clear();
        for identity in &self.landed {
            *self.due.entry(*identity).or_default() += 1;
        }
    }

    /// The destination was read in the middle of an attempt. The attempt sends no row twice, so
    /// what turns out to have landed is not skipped before the next one.
    pub(crate) fn observe(&mut self, sender: &Sender, committed: Option<Position>) {
        match committed {
            Some(committed) if committed.run == sender.run => self.settle(&committed),
            found => self.found = found,
        }
    }

    /// Move the rows `committed` covers from sent to landed. A destination takes one attempt's
    /// rows in order, so those are the rows of that attempt up to it. An earlier attempt's rows
    /// were sent again since, and are covered only by its own commit.
    fn settle(&mut self, committed: &Position) {
        let Some(attempt) = self
            .sent
            .iter()
            .find(|sent| sent.seq == committed.seq)
            .map(|sent| sent.attempt)
        else {
            return;
        };
        let landed = &mut self.landed;
        self.sent.retain(|sent| {
            let held = sent.attempt == attempt && sent.seq <= committed.seq;
            if held {
                landed.push(sent.identity);
            }
            !held
        });
    }

    /// The position to record with `event`, or `None` when the destination holds it.
    ///
    /// # Errors
    ///
    /// The destination's position, when it names a checkpoint newer than the pipeline's: the
    /// checkpoint store was reset or restored, or another pipeline writes there. No skip is
    /// right then, so none is guessed.
    pub(crate) fn admit(
        &mut self,
        sender: &mut Sender,
        event: &Event,
    ) -> Result<Option<Position>, Position> {
        let checkpoint = sender.checkpoint();
        let order = sender.order(event);
        if let Some(found) = &self.found {
            if found.checkpoint > checkpoint {
                return Err(found.clone());
            }
            // A position from an older checkpoint: the checkpoint covers what it covers.
            if !self.repeats
                && found.checkpoint == checkpoint
                && order.is_some()
                && order <= found.order
            {
                sender.skipped += 1;
                return Ok(None);
            }
        }
        let identity = match order {
            Some(order) => Some(Identity::Change(order)),
            // An event without an identity is sent again rather than guessed at.
            None => rustcdc::fingerprint_event_transient(event)
                .ok()
                .map(Identity::Content),
        };
        self.last = order.or(self.last);
        if let Some(due) = identity.and_then(|identity| self.due.get_mut(&identity))
            && *due > 0
        {
            *due -= 1;
            sender.skipped += 1;
            return Ok(None);
        }
        sender.seq += 1;
        if let Some(identity) = identity
            && sender.in_batch
        {
            self.sent.push(Sent {
                attempt: sender.attempt,
                seq: sender.seq,
                identity,
            });
        }
        Ok(Some(Position {
            checkpoint,
            run: sender.run,
            seq: sender.seq,
            order: self.last,
        }))
    }

    /// The batch was delivered: no attempt will repeat its rows.
    pub(crate) fn end_batch(&mut self) {
        self.sent.clear();
        self.landed.clear();
        self.due.clear();
    }
}

#[cfg(test)]
mod tests {
    use rustcdc::core::{Operation, SourceMetadata, TransactionMetadata};

    use super::*;

    /// The `n`th change of its log, or an event outside any order.
    fn event(name: &str, n: Option<u64>) -> Event {
        let mut event = Event::builder("t", Operation::Insert)
            .after(serde_json::json!({ "name": name }))
            .source(SourceMetadata::new("postgres", "0/1", 1))
            .build();
        event.transaction = n.map(|n| {
            let mut transaction = TransactionMetadata::new(1, 0, None);
            transaction.log_order = Some(LogOrder::new(7, [n, 0, 0, 0]));
            transaction
        });
        event
    }

    fn change(n: u64) -> Event {
        event("row", Some(n))
    }

    fn sender(checkpoint: u64, pipeline: u64) -> Sender {
        let durable = DurableCheckpoint::default();
        durable.set(checkpoint);
        Sender::new(durable, pipeline)
    }

    /// Send `events` as one attempt; the names of those delivered, and the last position.
    fn attempt(
        resume: &mut Resume,
        sender: &mut Sender,
        events: &[Event],
    ) -> Vec<Option<Position>> {
        events
            .iter()
            .map(|event| resume.admit(sender, event).expect("admit"))
            .collect()
    }

    /// What a new process does with `events` when the destination stands at `committed`.
    fn after_restart(committed: &Position, sender: &mut Sender, events: &[Event]) -> Vec<bool> {
        let mut resume = Resume::default();
        resume.arm(sender, Some(committed.clone()));
        attempt(&mut resume, sender, events)
            .iter()
            .map(Option::is_some)
            .collect()
    }

    /// The destination at change 2 after checkpoint 5.
    fn at_two() -> Position {
        let mut sender = sender(5, 0);
        attempt(&mut Resume::default(), &mut sender, &[change(1), change(2)])
            .pop()
            .flatten()
            .expect("sent")
    }

    #[test]
    fn a_restart_skips_the_changes_at_or_before_the_stored_one() {
        let replay = [change(1), change(2), change(3)];
        assert_eq!(
            after_restart(&at_two(), &mut sender(5, 0), &replay),
            [false, false, true]
        );
    }

    /// Each of these makes the stored order say nothing about the replay.
    #[test]
    fn a_restart_skips_nothing_it_cannot_prove() {
        let replay = [change(1), change(2)];
        let all = [true, true];
        assert_eq!(after_restart(&at_two(), &mut sender(6, 0), &replay), all);
        assert_eq!(
            after_restart(&at_two(), &mut sender(5, 9), &replay),
            all,
            "another pipeline configuration"
        );
        let unordered = [event("row", None), event("other", None)];
        assert_eq!(after_restart(&at_two(), &mut sender(5, 0), &unordered), all);
        let mut elsewhere = change(1);
        if let Some(transaction) = &mut elsewhere.transaction {
            transaction.log_order = Some(LogOrder::new(8, [1, 0, 0, 0]));
        }
        assert_eq!(
            after_restart(&at_two(), &mut sender(5, 0), &[elsewhere]),
            [true],
            "another server's log"
        );
        let mut repeating = Resume::repeating();
        let mut sender = sender(5, 0);
        repeating.arm(&sender, Some(at_two()));
        assert!(
            attempt(&mut repeating, &mut sender, &replay)
                .iter()
                .all(Option::is_some)
        );
    }

    #[test]
    fn a_position_from_a_newer_checkpoint_is_refused() {
        let mut resume = Resume::default();
        let mut sender = sender(4, 0);
        let ahead = at_two();
        resume.arm(&sender, Some(ahead.clone()));
        assert_eq!(resume.admit(&mut sender, &change(3)), Err(ahead));
    }

    /// A row sent after a snapshot row keeps the last change's order, so a restart still knows
    /// it; a retry goes back to what the destination holds, so it claims nothing not landed.
    #[test]
    fn an_unordered_row_records_only_changes_that_landed() {
        let mut sender = sender(5, 0);
        let mut resume = Resume::default();
        sender.begin_batch();
        let sent = attempt(
            &mut resume,
            &mut sender,
            &[event("snapshot", None), change(1), event("snapshot", None)],
        );
        assert_eq!(sent[0].as_ref().unwrap().order, None);
        assert!(sent[2].as_ref().unwrap().order.is_some());

        // Nothing landed.
        assert!(sender.begin_batch());
        resume.arm(&sender, None);
        let again = attempt(&mut resume, &mut sender, &[event("snapshot", None)]);
        assert_eq!(again[0].as_ref().unwrap().order, None);
    }

    /// Two equal rows, of which one landed: the retry sends the other, however often it takes.
    #[test]
    fn a_retry_skips_each_landed_row_once() {
        let mut sender = sender(5, 0);
        let mut resume = Resume::default();
        let batch = [event("same", None), event("same", None), change(1)];
        sender.begin_batch();
        let first = attempt(&mut resume, &mut sender, &batch);

        for landed in [None, first[0].clone(), first[0].clone()] {
            let skipped = usize::from(landed.is_some());
            assert!(sender.begin_batch());
            resume.arm(&sender, landed);
            let sent = attempt(&mut resume, &mut sender, &batch);
            assert_eq!(sent.iter().filter(|sent| sent.is_none()).count(), skipped);
        }
    }

    /// The first attempt's commit was given up as lost and the second's landed: only the
    /// second's rows are there.
    #[test]
    fn a_later_commit_says_nothing_about_an_earlier_lost_one() {
        let mut sender = sender(5, 0);
        let mut resume = Resume::default();
        let batch = [event("a", None), event("a", None)];
        sender.begin_batch();
        attempt(&mut resume, &mut sender, &batch);
        sender.begin_batch();
        resume.arm(&sender, None);
        let second = attempt(&mut resume, &mut sender, &batch);
        sender.begin_batch();
        resume.arm(&sender, second[0].clone());
        let third = attempt(&mut resume, &mut sender, &batch);
        assert_eq!(third.iter().filter(|sent| sent.is_some()).count(), 1);
    }

    #[test]
    fn a_position_round_trips_and_rejects_other_shapes() {
        let at = at_two();
        assert_eq!(Position::parse(&at.encode()), Some(at.clone()));
        let bare = Position { order: None, ..at };
        assert_eq!(Position::parse(&bare.encode()), Some(bare));
        for foreign in [
            "",
            "0/0002",
            "mysql-bin.000001:4",
            "7:12:0123456789abcdef",
            "7:0123456789abcdef:12:",
            "7:0123456789abcdef:12:1.2.3.4",
            "7:0123456789abcdef:12:1.2.3.4.5.6",
            "7:0123456789abcdef:12:-:x",
        ] {
            assert_eq!(Position::parse(foreign), None, "{foreign:?}");
        }
    }
}
