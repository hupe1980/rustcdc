//! Resuming into a destination that records how far it got.
//!
//! Snowflake keeps an offset token per channel; Iceberg keeps one in each snapshot summary.
//! Both hold a [`Position`] this module writes, and on restart both skip the replayed events
//! the destination already has, by the same rules.

use sha2::{Digest, Sha256};

/// The `n`th event a sink received after durable checkpoint `K`, plus a digest of that
/// event's source offset.
///
/// An event's own source offset cannot be the position. It is not unique — a MySQL
/// transaction's events all carry its start position, PostgreSQL rows of one multi-insert
/// share a change LSN — and it says nothing about where a restart starts. A restart resumes
/// from the durable checkpoint and replays the events after it in order, so "`n` after `K`"
/// names the same event before and after a crash, and two positions compare.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Position {
    pub(crate) checkpoint: u64,
    index: u64,
    digest: String,
}

impl Position {
    pub(crate) fn new(checkpoint: u64, index: u64, source_offset: &str) -> Self {
        let hash = Sha256::digest(source_offset.as_bytes());
        Self {
            checkpoint,
            index,
            digest: hash[..8].iter().map(|byte| format!("{byte:02x}")).collect(),
        }
    }

    pub(crate) fn encode(&self) -> String {
        format!("{}:{}:{}", self.checkpoint, self.index, self.digest)
    }

    pub(crate) fn parse(token: &str) -> Option<Self> {
        let mut parts = token.splitn(3, ':');
        let checkpoint = parts.next()?.parse().ok()?;
        let index = parts.next()?.parse().ok()?;
        let digest = parts.next()?;
        (digest.len() == 16 && digest.bytes().all(|b| b.is_ascii_hexdigit())).then(|| Self {
            checkpoint,
            index,
            digest: digest.to_string(),
        })
    }

    /// Whether this committed position already includes `other`.
    pub(crate) fn covers(&self, other: &Self) -> bool {
        self.checkpoint > other.checkpoint
            || (self.checkpoint == other.checkpoint && self.index >= other.index)
    }
}

/// Skips the replayed events the destination already committed.
///
/// The destination can be ahead of the checkpoint, never behind it: `flush` returns after
/// the commit, and the runtime writes the checkpoint after `flush`. Ahead means its position
/// names the checkpoint the replay starts from, and the first `index` events after it are
/// already there. A position naming an older checkpoint means the checkpoint landed after
/// the commit, and nothing is skipped.
#[derive(Debug, Default)]
pub(crate) struct ResumeFilter {
    committed: Option<Position>,
}

/// What [`ResumeFilter::admit`] decided about one event.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Admission {
    /// Deliver it.
    Deliver,
    /// The destination already has it.
    Skip,
    /// The destination already has it, and it is the last such event. `matches` says whether
    /// its source offset is the one recorded; a mismatch means the replay did not reproduce
    /// the events the destination saw.
    SkipLast { matches: bool },
}

impl ResumeFilter {
    pub(crate) fn new(committed: Option<Position>) -> Self {
        Self { committed }
    }

    pub(crate) fn committed(&self) -> Option<&Position> {
        self.committed.as_ref()
    }

    /// Decide about the event at `position`.
    ///
    /// # Errors
    ///
    /// Returns the destination's position when it names a checkpoint newer than the one this
    /// pipeline resumes from: the checkpoint store was reset or restored, or another pipeline
    /// writes there. No skip is correct then, so none is guessed.
    pub(crate) fn admit(&mut self, position: &Position) -> Result<Admission, Position> {
        let Some(committed) = self.committed.as_ref() else {
            return Ok(Admission::Deliver);
        };
        if committed.checkpoint > position.checkpoint {
            return Err(committed.clone());
        }
        if committed.checkpoint < position.checkpoint || position.index > committed.index {
            self.committed = None;
            return Ok(Admission::Deliver);
        }
        if position.index < committed.index {
            return Ok(Admission::Skip);
        }
        let matches = committed.digest == position.digest;
        self.committed = None;
        Ok(Admission::SkipLast { matches })
    }
}

/// Numbers the events a sink receives from the durable checkpoint.
///
/// One per sink: a sink writing several tables numbers every event once, and each table's
/// filter compares against the same numbers.
#[derive(Debug, Default)]
pub(crate) struct Counter {
    /// The durable checkpoint `received` counts from.
    base: Option<u64>,
    /// Events received since `base`: the index of the last one.
    received: u64,
    /// `received` before the open batch's first event. A retry re-sends the batch from there:
    /// counting on from anywhere later numbers an event too high, and a destination that
    /// commits that number makes the next replay skip an event it never got.
    batch_start: u64,
    /// A batch has begun and not ended.
    in_batch: bool,
}

impl Counter {
    /// The position of the next event, counted from durable checkpoint `checkpoint`.
    ///
    /// The state backend saves only between batches, after the runtime acknowledged every
    /// event the sink has received; so a new checkpoint covers all of them, and the count
    /// restarts from it.
    pub(crate) fn next(&mut self, checkpoint: u64, source_offset: &str) -> Position {
        if self.base != Some(checkpoint) {
            self.base = Some(checkpoint);
            self.received = 0;
            self.batch_start = 0;
        }
        self.received += 1;
        Position::new(checkpoint, self.received, source_offset)
    }

    /// An attempt at a batch starts. `true` when it repeats one that never ended.
    pub(crate) fn begin_batch(&mut self) -> bool {
        if self.in_batch {
            self.received = self.batch_start;
        } else {
            self.batch_start = self.received;
        }
        std::mem::replace(&mut self.in_batch, true)
    }

    /// The batch was delivered; it will not be sent again.
    pub(crate) fn end_batch(&mut self) {
        self.in_batch = false;
    }
}

/// Rows skipped on resume, and resume boundaries that did not match, for one sink.
#[derive(Debug, Default)]
pub(crate) struct Skips {
    pub(crate) rows_skipped: u64,
    pub(crate) boundary_mismatches: u64,
}

impl Skips {
    /// Run `filter` on the event at `position`, counting what it skips. `Ok(true)` delivers.
    ///
    /// # Errors
    ///
    /// The destination's position, when it names a newer checkpoint than `position`.
    pub(crate) fn admit(
        &mut self,
        filter: &mut ResumeFilter,
        position: &Position,
        source_offset: &str,
        destination: &str,
    ) -> Result<bool, Position> {
        match filter.admit(position)? {
            Admission::Deliver => Ok(true),
            Admission::Skip => {
                self.rows_skipped += 1;
                Ok(false)
            }
            Admission::SkipLast { matches } => {
                self.rows_skipped += 1;
                if !matches {
                    self.boundary_mismatches += 1;
                    tracing::warn!(
                        destination,
                        position = %position.encode(),
                        source_offset,
                        "the replay did not reproduce the event the destination committed last: \
                         the source replayed from before the checkpoint, or a transform dropped a \
                         different set of events. Rows near the resume point may be duplicated."
                    );
                }
                Ok(false)
            }
        }
    }
}

/// A [`Counter`] and one destination's [`ResumeFilter`]: a sink that writes one place.
#[derive(Debug, Default)]
pub(crate) struct Resume {
    counter: Counter,
    filter: ResumeFilter,
    pub(crate) skips: Skips,
}

/// What [`Resume::admit`] decided.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Decision {
    /// Deliver the event; this is its position.
    Deliver(Position),
    /// The destination already has it.
    Skip,
}

impl Resume {
    /// Arm the filter with what the destination committed.
    pub(crate) fn arm(&mut self, committed: Option<Position>) {
        self.filter = ResumeFilter::new(committed);
    }

    pub(crate) fn committed(&self) -> Option<&Position> {
        self.filter.committed()
    }

    pub(crate) fn disarm(&mut self) {
        self.filter = ResumeFilter::default();
    }

    /// Number the next event and decide.
    ///
    /// # Errors
    ///
    /// The destination's position, when it names a newer checkpoint than `checkpoint`.
    pub(crate) fn admit(
        &mut self,
        checkpoint: u64,
        source_offset: &str,
        destination: &str,
    ) -> Result<Decision, Position> {
        let position = self.counter.next(checkpoint, source_offset);
        if self
            .skips
            .admit(&mut self.filter, &position, source_offset, destination)?
        {
            Ok(Decision::Deliver(position))
        } else {
            Ok(Decision::Skip)
        }
    }

    /// See [`Counter::begin_batch`].
    pub(crate) fn begin_batch(&mut self) -> bool {
        self.counter.begin_batch()
    }

    pub(crate) fn end_batch(&mut self) {
        self.counter.end_batch();
    }
}

#[cfg(test)]
mod tests {
    use super::{Admission, Decision, Position, Resume, ResumeFilter};

    fn at(checkpoint: u64, index: u64) -> Position {
        Position::new(checkpoint, index, &format!("0/{index}"))
    }

    /// The destination is ahead of checkpoint 40 by three events: the replay from 40 skips
    /// exactly those and delivers the rest.
    #[test]
    fn a_replay_skips_what_the_destination_committed_after_the_checkpoint() {
        let mut filter = ResumeFilter::new(Some(at(40, 3)));
        assert_eq!(filter.admit(&at(40, 1)), Ok(Admission::Skip));
        assert_eq!(filter.admit(&at(40, 2)), Ok(Admission::Skip));
        assert_eq!(
            filter.admit(&at(40, 3)),
            Ok(Admission::SkipLast { matches: true })
        );
        assert_eq!(filter.admit(&at(40, 4)), Ok(Admission::Deliver));
    }

    /// The ordinary restart: the checkpoint landed after the destination's last commit, so
    /// its position names an older checkpoint and nothing in the replay is there yet.
    #[test]
    fn a_position_from_an_older_checkpoint_skips_nothing() {
        let mut filter = ResumeFilter::new(Some(at(40, 3)));
        assert_eq!(filter.admit(&at(43, 1)), Ok(Admission::Deliver));
        assert_eq!(filter.admit(&at(43, 2)), Ok(Admission::Deliver));
    }

    #[test]
    fn a_destination_with_nothing_committed_delivers_from_the_first_event() {
        let mut filter = ResumeFilter::new(None);
        assert_eq!(filter.admit(&at(0, 1)), Ok(Admission::Deliver));
    }

    /// The destination past a checkpoint newer than the pipeline's: no skip is right, so
    /// none is guessed.
    #[test]
    fn a_position_from_a_newer_checkpoint_is_refused() {
        let mut filter = ResumeFilter::new(Some(at(50, 3)));
        assert_eq!(filter.admit(&at(40, 1)), Err(at(50, 3)));
    }

    /// The last skipped event is checked against the offset the destination recorded: a
    /// replay that produced different events is reported, not trusted silently.
    #[test]
    fn a_replay_that_diverged_is_reported_at_the_boundary() {
        let mut filter = ResumeFilter::new(Some(at(40, 2)));
        assert_eq!(filter.admit(&at(40, 1)), Ok(Admission::Skip));
        assert_eq!(
            filter.admit(&Position::new(40, 2, "0/elsewhere")),
            Ok(Admission::SkipLast { matches: false })
        );
    }

    #[test]
    fn a_position_round_trips_and_rejects_other_shapes() {
        let token = Position::new(7, 12, "mysql-bin.000003:4711#gtid=3E11FA47:1-5");
        assert_eq!(Position::parse(&token.encode()), Some(token));
        for foreign in [
            "0/0002",
            "mysql-bin.000001:4",
            "7:12",
            "7:12:nothex!!nothex!!",
            "",
        ] {
            assert_eq!(Position::parse(foreign), None, "{foreign:?}");
        }
    }

    /// A retried batch is numbered from its first event, however far the attempt before got,
    /// so the same event keeps the same position.
    #[test]
    fn a_retried_batch_is_numbered_as_before() {
        let mut resume = Resume::default();
        assert!(!resume.begin_batch());
        resume.admit(5, "0/1", "test").expect("admit");
        resume.end_batch();

        assert!(!resume.begin_batch(), "a new batch is no retry");
        let second = resume.admit(5, "0/2", "test").expect("admit");
        let third = resume.admit(5, "0/3", "test").expect("admit");
        assert!(resume.begin_batch());
        assert_eq!(resume.admit(5, "0/2", "test"), Ok(second));
        assert_eq!(resume.admit(5, "0/3", "test"), Ok(third));
    }

    /// The checkpoint moved between batches: the retry counts from the new one.
    #[test]
    fn a_batch_retried_after_the_checkpoint_moved_counts_from_the_new_checkpoint() {
        let mut resume = Resume::default();
        resume.begin_batch();
        resume.admit(5, "0/1", "test").expect("admit");
        resume.end_batch();
        for _ in 0..2 {
            resume.begin_batch();
            assert_eq!(
                resume.admit(6, "0/2", "test"),
                Ok(Decision::Deliver(Position::new(6, 1, "0/2")))
            );
        }
    }

    /// Skips and boundary mismatches are counted where they are decided.
    #[test]
    fn skips_and_mismatches_are_counted() {
        let mut resume = Resume::default();
        resume.arm(Some(Position::new(5, 2, "0/elsewhere")));
        assert_eq!(resume.admit(5, "0/1", "test"), Ok(Decision::Skip));
        assert_eq!(resume.admit(5, "0/2", "test"), Ok(Decision::Skip));
        assert!(matches!(
            resume.admit(5, "0/3", "test"),
            Ok(Decision::Deliver(_))
        ));
        assert_eq!(
            (resume.skips.rows_skipped, resume.skips.boundary_mismatches),
            (2, 1)
        );
    }
}
