//! Opening the source, reading it, and reopening it after anything went wrong.
//!
//! There is one way to open a source: from the durable checkpoint. A start, a reconnect, a
//! snapshot interrupted half-way and a poll that was cancelled all take it, so none of them
//! can recover a pipeline to a different position than a restart would.

use super::*;
use crate::checkpoint::StoredCheckpointRecord;

/// Why one attempt to read the source failed; decides whether another can help.
enum ReadFailure {
    /// An open handle returned the error, in the named phase.
    Read(&'static str, Error),
    /// The source could not be reopened.
    Reopen(Error),
    /// The checkpoint store failed. Never retried here: without the durable position, the
    /// only place left to resume from is the live head, which skips changes.
    Checkpoint(Error),
}

/// How long a source gets to close before it is reopened regardless.
const REOPEN_CLOSE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// How often a stream that delivers nothing makes its position durable, at most.
const QUIET_POSITION_INTERVAL: std::time::Duration = std::time::Duration::from_secs(30);

impl CdcRuntime {
    /// The source type checkpoints are written under: the configured connector's, or the
    /// registered source's own.
    pub(super) fn source_type(&self) -> Option<&str> {
        self.config.source.source_type().or(match &self.source {
            RuntimeSource::Custom(source) => Some(source.source_type()),
            _ => None,
        })
    }

    fn is_snapshot_checkpoint(&self, offset: &dyn Offset) -> bool {
        self.source_type().is_some_and(|source_type| {
            offset.source_type().strip_suffix("_snapshot") == Some(source_type)
        })
    }

    /// Open the snapshot and stream handles `checkpoint` calls for, on a connected source.
    pub(super) async fn open_source(&mut self, checkpoint: Option<Box<dyn Offset>>) -> Result<()> {
        // Until every handle below exists, there is nothing a poll could read.
        self.reopen_source = true;
        self.handoff_complete = false;
        self.snapshot = None;
        self.stream = None;

        if let Some(incremental) = self.config.incremental_snapshot.clone() {
            if let Some(offset) = checkpoint.as_deref()
                && self.is_snapshot_checkpoint(offset)
            {
                return Err(Error::ConfigError(
                    "cannot resume incremental snapshot startup from a snapshot checkpoint".into(),
                ));
            }
            // An incremental snapshot *is* the stream: a driver that wraps the log stream and
            // reports its chunk cursors into every checkpoint.
            self.stream = Some(
                self.source
                    .start_incremental_snapshot(incremental, checkpoint.as_deref())
                    .await?,
            );
            return self.finish_opening_stream(checkpoint.is_none()).await;
        }

        let snapshot = match checkpoint.as_deref() {
            Some(offset) if self.is_snapshot_checkpoint(offset) => {
                if self.config.snapshot_tables.is_empty() {
                    return Err(Error::ConfigError(
                        "snapshot_tables must not be empty when resuming from a snapshot checkpoint"
                            .into(),
                    ));
                }
                if self.source_capabilities().snapshot_checkpoint_resume {
                    let snapshot = self
                        .source
                        .start_snapshot_from_checkpoint(&self.config.snapshot_tables, offset)
                        .await?;
                    if snapshot.stream_start().is_none() {
                        return Err(Error::StateError(
                            "cannot resume from this snapshot checkpoint: the connector \
                             reports no position for the stream to start from \
                             (SnapshotHandle::stream_start), and starting anywhere else \
                             skips the changes made while the snapshot ran. Remove the \
                             checkpoint to take the snapshot again."
                                .into(),
                        ));
                    }
                    snapshot
                } else {
                    tracing::warn!(
                        target: "rustcdc::runtime",
                        source = self.source_type().unwrap_or("unknown"),
                        "the connector cannot resume a snapshot; taking it again from the start",
                    );
                    self.source
                        .start_snapshot(&self.config.snapshot_tables)
                        .await?
                }
            }
            None if !self.config.snapshot_tables.is_empty() => {
                self.source
                    .start_snapshot(&self.config.snapshot_tables)
                    .await?
            }
            _ => {
                self.stream = Some(self.source.start_stream(checkpoint.as_deref()).await?);
                return self.finish_opening_stream(checkpoint.is_none()).await;
            }
        };

        self.stream = Some(
            self.source
                .start_stream(snapshot.stream_start().as_deref())
                .await?,
        );
        self.snapshot = Some(snapshot);
        self.reopen_source = false;
        Ok(())
    }

    /// The stream is open and no snapshot precedes it. On a first start, make its position
    /// durable before anything is read.
    ///
    /// Without a checkpoint a log is read from its live head. A run that starts there and
    /// commits nothing has still seen where it began; not recording it would make the next
    /// start pick a *new* head and skip everything written in between.
    async fn finish_opening_stream(&mut self, first_start: bool) -> Result<()> {
        if first_start
            && let Some(position) = self
                .stream
                .as_ref()
                .and_then(|stream| stream.position_offset())
        {
            self.save_stream_start(position.as_ref()).await?;
        }
        self.note_quiet_position()?;
        self.handoff_complete = true;
        self.reopen_source = false;
        Ok(())
    }

    /// What a quiet stream's position is compared with from here on.
    fn note_quiet_position(&mut self) -> Result<()> {
        self.quiet_position = self
            .stream
            .as_ref()
            .and_then(|stream| stream.position_offset())
            .filter(|position| crate::checkpoint::compares_stream_position(position.source_type()))
            .map(|position| StoredCheckpointRecord::from_offset(position.as_ref(), 0))
            .transpose()?;
        Ok(())
    }

    /// Write the stream's incremental-snapshot progress into the stored checkpoint, whose
    /// position stays where it is. Does nothing for a stream that keeps none.
    ///
    /// Call it only while every delivered event is acknowledged.
    pub(super) async fn store_snapshot_progress(&mut self) -> Result<()> {
        self.flush_checkpoint().await?;
        let Some(stream) = self.stream.as_ref() else {
            return Ok(());
        };
        let stored = match self.config.checkpoint.load().await? {
            Some(stored) => stored,
            None => match stream.position_offset() {
                Some(position) => position,
                None => return Ok(()),
            },
        };
        let Some(progress) = stream.offset_with_snapshot_progress(stored.as_ref())? else {
            return Ok(());
        };
        self.save_stream_start(progress.as_ref()).await
    }

    /// Make the position of a stream that has nothing to deliver durable.
    ///
    /// The log moves on while the captured tables are quiet, or while every change is filtered
    /// out. A checkpoint left at the last delivered event falls out of the log's retention, and
    /// the next start is refused although nothing was missed.
    pub(super) async fn checkpoint_quiet_position(&mut self) -> Result<()> {
        // Everything the source handed over must be acknowledged or dropped for good: only
        // then does its position cover nothing that is still owed.
        let owed = !self.handoff_complete
            || !self.pending_source_events.is_empty()
            || self.pending_delivery.is_some();
        let Some(stream) = self.stream.as_ref().filter(|_| !owed) else {
            return Ok(());
        };
        let Some(position) = stream
            .position_offset()
            .filter(|position| crate::checkpoint::compares_stream_position(position.source_type()))
        else {
            return Ok(());
        };
        // PostgreSQL alone keeps its log until it is told; the others have nothing to hear. A
        // slot that is read from the confirmed position gives nothing new before it is told.
        let postgres = position.source_type() == "postgres";
        let interval = QUIET_POSITION_INTERVAL.max(self.config.options.checkpoint_interval);
        if !(postgres && stream.confirms_at_once())
            && self.deferred.last_durable_at.elapsed() < interval
        {
            return Ok(());
        }
        let quiet = StoredCheckpointRecord::from_offset(position.as_ref(), 0)?;
        // Compared with where the stream opened, not only with the last write: a checkpoint
        // inside a transaction says how much of it was delivered, and the position does not.
        if self.quiet_position.as_ref() == Some(&quiet) {
            return Ok(());
        }
        let moved = !self
            .quiet_position
            .as_ref()
            .is_some_and(|before| crate::checkpoint::same_position(before, &quiet));
        if moved {
            self.flush_checkpoint().await?;
            self.save_stream_start(position.as_ref()).await?;
        } else {
            self.store_snapshot_progress().await?;
        }
        self.deferred.last_durable_at = tokio::time::Instant::now();
        self.last_checkpoint_saved_at_ms = Some(now_millis());
        let lsn = quiet
            .offset
            .get("lsn")
            .filter(|_| postgres && moved)
            .and_then(serde_json::Value::as_u64);
        self.quiet_position = Some(quiet);
        if self.config.checkpoint.awaits_external_commit() {
            self.awaiting_external_commit = lsn.or(self.awaiting_external_commit);
            return Ok(());
        }
        let failures = self.confirm_durable_position(lsn).await;
        self.apply_post_commit_policy(failures, 0)
    }

    async fn save_stream_start(&mut self, position: &dyn Offset) -> Result<()> {
        self.config
            .checkpoint
            .save(position, self.committed_events)
            .await
            .inspect_err(|error| self.record_runtime_error("runtime.stream_start", error))
    }

    /// Close whatever is left of the source and open it again from the durable checkpoint.
    async fn reopen(&mut self) -> std::result::Result<(), ReadFailure> {
        self.snapshot = None;
        self.stream = None;
        self.control.answer_lost("the source was reopened");
        // Events withheld until their transaction is complete come again, whole. Keeping them
        // would deliver them twice, checkpointed at positions only the old handle knew.
        self.pending_source_events.clear();
        self.queued_fingerprints.clear();
        if tokio::time::timeout(REOPEN_CLOSE_TIMEOUT, self.source.close())
            .await
            .is_err()
        {
            tracing::warn!(
                target: "rustcdc::core::runtime",
                "the source did not close in time; reopening it regardless",
            );
        }
        self.source.connect().await.map_err(ReadFailure::Reopen)?;

        // Resume from everything acknowledged, not from the last write.
        self.flush_checkpoint()
            .await
            .map_err(ReadFailure::Checkpoint)?;
        // A load *failure* must never collapse into "no checkpoint exists", which starts at
        // the live head.
        let checkpoint = self.config.checkpoint.load().await.map_err(|error| {
            ReadFailure::Checkpoint(Error::CheckpointError(format!(
                "failed loading checkpoint while reopening the source: {error}; refusing to \
                 restart from the live log head because that would silently skip all changes \
                 since the last durable checkpoint"
            )))
        })?;
        self.open_source(checkpoint)
            .await
            .map_err(ReadFailure::Reopen)?;
        tracing::info!(
            target: "rustcdc::core::runtime",
            "source reopened from the durable checkpoint",
        );
        Ok(())
    }

    /// Read the next events, reopening the source as the
    /// [`ConnectionRetryPolicy`] allows.
    ///
    /// The caller must clear [`Self::reopen_source`] once the returned events are staged:
    /// until then they exist only in its hands, and the way to get them back is to reopen.
    pub(super) async fn read_source(&mut self) -> Result<Vec<Event>> {
        if matches!(self.source, RuntimeSource::Disabled) {
            return Ok(Vec::new());
        }

        let policy = self.config.options.connection_retry;
        let mut retries: u32 = 0;
        let mut delay_ms = policy.map_or(0, |policy| policy.initial_delay_ms);
        loop {
            self.config.checkpoint.ensure_active()?;
            // Boxed: opening a source builds clients and describes tables, and inlined here it
            // makes every poll's future large enough to overflow a test thread's stack.
            let (context, error, reopening) = match Box::pin(self.read_source_once()).await {
                Ok(events) => return Ok(events),
                Err(ReadFailure::Checkpoint(error)) => return Err(error),
                Err(ReadFailure::Read(context, error)) => (context, error, false),
                Err(ReadFailure::Reopen(error)) => ("runtime.poll.reopen", error, true),
            };
            self.observability().metrics.record_error(&error, context);

            let retryable = if reopening {
                !restart_cannot_help(&error)
            } else {
                error.is_recoverable()
            };
            let Some(policy) = policy.filter(|_| retryable) else {
                return Err(error);
            };
            if policy.max_retries.is_some_and(|max| retries >= max) {
                if !reopening {
                    return Err(error);
                }
                // Not the transient error itself: an embedder following the crate's retry
                // guidance would retry a failure whose meaning is that retrying ran out.
                return Err(Error::Unrecoverable(format!(
                    "the source could not be reopened after {retries} retries, the limit of the \
                     configured ConnectionRetryPolicy: {error}. Check source connectivity \
                     and credentials"
                ))
                .context("reopening the source"));
            }
            tracing::warn!(
                target: "rustcdc::core::runtime",
                attempt = retries + 1,
                delay_ms,
                error = %error.report(),
                "recoverable source error; reopening the source",
            );

            // The handles go **before** the wait. A PostgreSQL slot is held by its walsender
            // until the socket closes, so the wait is the time the server needs to release it;
            // closing afterwards races that and is refused as "slot is active".
            self.snapshot = None;
            self.stream = None;
            tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
            delay_ms = delay_ms.saturating_mul(2).min(policy.max_delay_ms);
            retries = retries.saturating_add(1);
        }
    }

    async fn read_source_once(&mut self) -> std::result::Result<Vec<Event>, ReadFailure> {
        if self.reopen_source || self.stream.is_none() {
            self.reopen().await?;
        }
        // A handle that failed, or whose future was dropped, may have moved past rows nobody
        // received.
        self.reopen_source = true;

        if let Some(snapshot) = self.snapshot.as_mut() {
            let chunk = snapshot
                .next_chunk(self.config.options.max_buffer_size)
                .await
                .map_err(|error| ReadFailure::Read("runtime.poll.snapshot_chunk", error))?;
            if !chunk.is_empty() {
                return Ok(chunk);
            }
            self.hand_off_to_stream().await?;
        }

        let Some(stream) = self.stream.as_mut() else {
            return Err(ReadFailure::Reopen(Error::StateError(
                "the source opened without a stream".into(),
            )));
        };
        let polled = stream
            .next_events(self.config.options.max_poll_wait_ms)
            .await;
        // Before the result is looked at: an error drops the stream, and the slot state it
        // sampled is what an operator needs meanwhile.
        self.capture_slot_state();
        polled.map_err(|error| ReadFailure::Read("runtime.poll.stream_events", error))
    }

    /// The snapshot is exhausted: every row of it is acknowledged, because a poll returns the
    /// outstanding batch before it reads on.
    async fn hand_off_to_stream(&mut self) -> std::result::Result<(), ReadFailure> {
        // The handoff confirms the snapshot's position to the source, which must not learn of
        // one that is not durable here.
        self.flush_checkpoint()
            .await
            .map_err(ReadFailure::Checkpoint)?;
        let (Some(snapshot), Some(stream)) = (self.snapshot.as_mut(), self.stream.as_mut()) else {
            return Ok(());
        };
        self.source
            .perform_handoff(snapshot.as_mut(), stream.as_mut())
            .await
            .map_err(|error| ReadFailure::Read("runtime.poll.handoff", error))?;
        // From here on the checkpoint is a stream position. A snapshot of empty tables wrote
        // none at all, and would otherwise be followed by a start at a later head.
        if let Some(position) = snapshot.stream_start() {
            self.save_stream_start(position.as_ref())
                .await
                .map_err(ReadFailure::Checkpoint)?;
        }
        self.snapshot = None;
        self.note_quiet_position()
            .map_err(ReadFailure::Checkpoint)?;
        self.handoff_complete = true;
        Ok(())
    }
}

/// Whether a failed reopen is one no retry can fix, so the loop returns it now.
///
/// A slot the source invalidated or refused credentials will not clear, and retrying them
/// turns a page into a reconnect loop. A `ConfigError` stays retried: a deferred secret that
/// failed to resolve can resolve on the next attempt.
fn restart_cannot_help(error: &Error) -> bool {
    error
        .source_kind()
        .is_some_and(|kind| !kind.is_recoverable())
        || matches!(error.root_cause(), Error::Unrecoverable(_))
}
