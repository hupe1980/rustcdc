use super::*;
use crate::checkpoint::Checkpoint;

impl CdcRuntime {
    /// Commit an acknowledged batch, advancing the checkpoint.
    ///
    /// Accepts either an [`AckMode`] (returned by [`EventBatch::ack_mode()`]) or a
    /// raw [`AckToken`] directly.
    ///
    /// With the default [`RuntimeOptions::checkpoint_interval`] of zero, the position is
    /// durable and confirmed to the source when this returns. With an interval, it is
    /// accepted and written within the interval, or by [`stop`](Self::stop); a crash in
    /// between replays those events, and loses none.
    ///
    /// When `mode` is [`AckMode::NotRequired`] (empty batch or disabled source) this
    /// is a safe, low-cost no-op. Callers do **not** need to guard the call:
    ///
    /// ```no_run
    /// # use rustcdc::CdcRuntime;
    /// # async fn example(runtime: &mut CdcRuntime) -> rustcdc::Result<()> {
    /// let batch = runtime.poll_event_batch().await?;
    /// // Always correct — no-op for empty batches, commits for non-empty ones.
    /// runtime.commit_ack(batch.ack_mode()).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn commit_ack(&mut self, mode: impl Into<AckMode>) -> Result<()> {
        let token = match mode.into() {
            AckMode::Required(token) => token,
            AckMode::NotRequired => return Ok(()),
        };

        let pending = self.pending_delivery.as_ref().ok_or_else(|| {
            let error = Error::CheckpointError(
                "no in-flight batch is available for acknowledgement".into(),
            );
            self.record_runtime_error("runtime.commit.missing_pending", &error);
            error
        })?;

        if pending.delivery_id != token.delivery_id {
            let error = Error::CheckpointError(
                "ack token does not match the current in-flight delivery".into(),
            );
            self.record_runtime_error("runtime.commit.token_mismatch", &error);
            return Err(error);
        }

        // A token is spent by the commit that accepts it. Without this, committing the
        // same token twice matched the delivery id both times and advanced the
        // checkpoint over the *next* N events — events the caller had never been given.
        if pending.ack_epoch != token.epoch {
            let error = Error::CheckpointError(format!(
                "this ack token has already been committed (token epoch {}, delivery is at \
                 {}). Each token may be committed once; poll again for a fresh one covering \
                 whatever remains uncommitted.",
                token.epoch, pending.ack_epoch
            ));
            self.record_runtime_error("runtime.commit.token_replay", &error);
            return Err(error);
        }

        self.commit_prefix(token.event_count).await
    }

    async fn commit_prefix(&mut self, count: usize) -> Result<()> {
        if count == 0 {
            return Ok(());
        }

        self.config.checkpoint.ensure_active()?;
        let Some(pending) = self
            .pending_delivery
            .as_ref()
            .filter(|pending| count <= pending.events.len() - pending.committed_prefix)
        else {
            return Err(Error::CheckpointError(
                "cannot commit more events than were delivered".into(),
            ));
        };

        // Built before anything is written, so an event without a usable position changes
        // nothing.
        let start = pending.committed_prefix;
        let offset = self
            .prefix_offset(&pending.events[start..start + count])
            .inspect_err(|error| self.record_runtime_error("runtime.commit.position", error))?;
        let committed = self.committed_events.saturating_add(count as u64);
        let writes_snapshot = self.snapshot_checkpoint_due(count)?;

        let started = tokio::time::Instant::now();
        let confirmation_lsn = self.committed_confirmation_lsn(count)?;
        self.observability()
            .tracer
            .trace_checkpoint_barrier("accepting");
        self.observability()
            .tracer
            .trace_checkpoint_barrier("flushing");

        let durable_now = self.checkpoint_due(count as u64);
        // A copy, so a commit dropped part-way leaves the deferred write owed: confirming a
        // position to the source without it would release changes nothing durable covers.
        let mut held = self.deferred.save.clone();
        let mut cadence = Cadence {
            store: &mut *self.config.checkpoint,
            held: &mut held,
            defer: !durable_now,
        };
        // The snapshot's own progress goes first, so a mixed prefix ends at the stream
        // position written after it.
        let snapshot_written = match self.snapshot.as_ref().filter(|_| writes_snapshot) {
            Some(snapshot) => snapshot.checkpoint(&mut cadence, committed).await,
            None => Ok(()),
        };
        // Nothing is marked accepted until the write succeeded, so retrying the identical
        // `commit_ack` after a failure is correct.
        let accepted = match (snapshot_written, offset) {
            (Ok(()), Some(offset)) => cadence
                .save(offset.as_ref(), committed)
                .await
                .map_err(|error| ("runtime.commit.checkpoint", error)),
            (Ok(()), None) => Ok(()),
            (Err(error), _) => Err(("runtime.commit.snapshot_checkpoint", error)),
        };
        self.deferred.save = held;
        if let Err((context, error)) = accepted {
            self.record_runtime_error(context, &error);
            return Err(error);
        }

        // A later position supersedes an earlier one the source has not been told yet.
        let confirmation_lsn = confirmation_lsn.or(self.deferred.confirmation_lsn.take());
        self.deferred.events = self.deferred.events.saturating_add(count as u64);
        self.deferred.confirmation_lsn = confirmation_lsn;
        // When this prefix carried no position of its own, an earlier deferred one is still
        // the latest and is owed now. The events are accepted either way: a failure leaves
        // it deferred for the next poll to retry, as it would be under a longer interval.
        let post_commit_failures = if durable_now {
            match self.flush_deferred().await {
                Ok(failures) => failures,
                Err(error) => {
                    tracing::warn!(
                        target: "rustcdc::core::runtime",
                        error = %error.report(),
                        "checkpoint write failed after the commit was accepted; \
                         retrying on the next poll",
                    );
                    Vec::new()
                }
            }
        } else {
            Vec::new()
        };

        // Build trace ids only when a tracer will actually consume them.
        //
        // Otherwise the default configuration would pay for copies of the batch handed to
        // a `trace_event_end` whose default implementation has an empty body.
        let tracing_enabled = self.observability().tracer.is_enabled();
        let committed_trace_ids: Vec<String> = if tracing_enabled {
            self.pending_delivery
                .as_ref()
                .map(|pending| {
                    let start = pending.committed_prefix;
                    pending.events[start..start + count]
                        .iter()
                        .map(Self::event_trace_id)
                        .collect()
                })
                .unwrap_or_default()
        } else {
            Vec::new()
        };

        self.committed_events = committed;
        self.total_events_committed = self.total_events_committed.saturating_add(count as u64);
        let now_ms = now_millis();
        self.last_commit_at_ms = Some(now_ms);
        self.delivery_failure = None;
        if let Some(pending) = self.pending_delivery.as_mut() {
            pending.committed_prefix += count;
            pending.ack_epoch = pending.ack_epoch.saturating_add(1);
            if pending.committed_prefix >= pending.events.len() {
                self.pending_delivery = None;
            }
        }
        let latency_ms = started.elapsed().as_millis() as u64;
        self.observability()
            .metrics
            .record_checkpoint_committed(count as u64, latency_ms);
        for trace_id in &committed_trace_ids {
            self.observability()
                .tracer
                .trace_event_end(trace_id, "committed");
        }
        self.observability()
            .tracer
            .trace_checkpoint_barrier("committed");
        self.record_replication_lag_metric();

        self.config.checkpoint.ensure_active()?;
        self.apply_post_commit_policy(post_commit_failures, count)
    }

    /// Whether this commit writes the checkpoint now rather than holding it.
    fn checkpoint_due(&self, accepting: u64) -> bool {
        let options = &self.config.options;
        options.checkpoint_interval.is_zero()
            || self
                .stream
                .as_ref()
                .is_some_and(|stream| stream.confirms_at_once())
            || self.deferred.last_durable_at.elapsed() >= options.checkpoint_interval
            || self.deferred.events.saturating_add(accepting) >= options.checkpoint_max_events
    }

    /// Write what earlier commits deferred, and tell the source, if the interval has run
    /// out. Called between polls, so a pipeline that goes quiet still becomes durable.
    pub(super) async fn flush_checkpoint_if_due(&mut self) -> Result<()> {
        if self.deferred.is_empty() || !self.checkpoint_due(0) {
            return Ok(());
        }
        self.flush_checkpoint().await
    }

    /// Write what earlier commits deferred, and tell the source, now.
    ///
    /// On a write failure the deferred position is kept, so the next call retries it.
    pub(super) async fn flush_checkpoint(&mut self) -> Result<()> {
        if self.deferred.is_empty() {
            return Ok(());
        }
        let failures = self.flush_deferred().await?;
        self.apply_post_commit_policy(failures, 0)
    }

    /// Write the deferred position, then confirm it to the source. Returns the
    /// confirmation failures for the caller's policy; a write failure keeps the position
    /// deferred and is the error.
    async fn flush_deferred(&mut self) -> Result<Vec<(&'static str, Error)>> {
        if let Some((offset, committed)) = self.deferred.save.clone() {
            self.config
                .checkpoint
                .save(offset.as_ref(), committed)
                .await
                .inspect_err(|error| {
                    self.record_runtime_error("runtime.commit.checkpoint", error);
                })?;
            self.deferred.save = None;
        }
        self.deferred.events = 0;
        self.deferred.last_durable_at = tokio::time::Instant::now();
        self.config.checkpoint.ensure_active()?;
        let lsn = self.deferred.confirmation_lsn.take();
        if self.config.checkpoint.awaits_external_commit() {
            // A later position supersedes one that is still waiting.
            self.awaiting_external_commit = lsn.or(self.awaiting_external_commit);
            return Ok(Vec::new());
        }
        self.last_checkpoint_saved_at_ms = Some(now_millis());
        Ok(self.confirm_durable_position(lsn).await)
    }

    /// The transaction the last checkpoint was written into has committed.
    ///
    /// Only for a store whose
    /// [`awaits_external_commit`](crate::checkpoint::Checkpoint::awaits_external_commit)
    /// returns `true` — one that writes the checkpoint into the sink's own transaction, so
    /// that both become durable together. Until this is called the source is not told that it
    /// may discard what the checkpoint covers. Call it after the commit succeeded, and not
    /// at all if the transaction was aborted: the source then keeps the changes, and a
    /// restart reads them again. A no-op for every other store.
    ///
    /// # Errors
    ///
    /// As [`commit_ack`](Self::commit_ack), when the source cannot be told and
    /// [`PostCommitSourceConfirmPolicy::FailFast`] is configured.
    pub async fn confirm_external_commit(&mut self) -> Result<()> {
        if !self.config.checkpoint.awaits_external_commit() {
            return Ok(());
        }
        self.config.checkpoint.external_commit_succeeded().await?;
        self.control.answer_stored();
        self.last_checkpoint_saved_at_ms = Some(now_millis());
        let lsn = self.awaiting_external_commit.take();
        let failures = self.confirm_durable_position(lsn).await;
        self.apply_post_commit_policy(failures, 0)
    }

    /// Tell the source a position that is now durable here. Never called for one that is
    /// not: the source may discard what lies before it.
    pub(super) async fn confirm_durable_position(
        &mut self,
        lsn: Option<u64>,
    ) -> Vec<(&'static str, Error)> {
        let mut failures = Vec::new();
        if let Some(lsn) = lsn
            && let Some(stream) = self.stream.as_mut()
        {
            match stream.confirm_lsn(lsn).await {
                Ok(()) => {
                    // Confirmed: any earlier unconfirmed position is now superseded.
                    self.pending_confirmation_lsn = None;
                    self.unconfirmed_stall_polls = 0;
                }
                Err(error) => {
                    // Retain the LSN so the next poll can retry *before* the
                    // idempotency guard suppresses the replayed events. Without
                    // this the runtime stalls silently and forever.
                    self.pending_confirmation_lsn = Some(lsn);
                    self.record_runtime_error("runtime.commit.confirm_lsn", &error);
                    failures.push(("stream confirm_lsn", error));
                }
            }
        } else if let Some(lsn) = lsn {
            // No stream to tell (between a disconnect and the reconnect): the next poll
            // confirms it before anything is replayed.
            self.pending_confirmation_lsn = Some(lsn);
        }
        failures
    }

    pub(super) fn apply_post_commit_policy(
        &self,
        post_commit_failures: Vec<(&'static str, Error)>,
        count: usize,
    ) -> Result<()> {
        if !post_commit_failures.is_empty() {
            let summary = post_commit_failures
                .into_iter()
                .map(|(phase, error)| format!("{phase}: {error}"))
                .collect::<Vec<_>>()
                .join("; ");

            match self.config.options.post_commit_source_confirm_policy {
                PostCommitSourceConfirmPolicy::Continue => {
                    tracing::warn!(
                        target: "rustcdc::core::runtime",
                        committed_count = count,
                        "runtime ack remained successful after durable checkpoint commit despite post-commit failures: {summary}",
                    );
                }
                PostCommitSourceConfirmPolicy::FailFast => {
                    let error = Error::PostCommitConfirmFailed {
                        checkpoint_safe: true,
                        detail: summary.clone(),
                    };
                    self.record_runtime_error(
                        "runtime.commit.post_commit_confirm_fail_fast",
                        &error,
                    );
                    tracing::error!(
                        target: "rustcdc::core::runtime",
                        committed_count = count,
                        "runtime ack failed by policy after durable checkpoint commit due to post-commit failures: {summary}",
                    );
                    return Err(error);
                }
            }
        }

        Ok(())
    }

    fn pending_prefix_contains_snapshot_events(&self, count: usize) -> bool {
        let Some(pending) = self.pending_delivery.as_ref() else {
            return false;
        };

        let start = pending.committed_prefix;
        pending.events[start..start + count]
            .iter()
            .any(|event| event.snapshot.is_some())
    }

    /// Whether this prefix owes a write of a bulk snapshot's own progress.
    fn snapshot_checkpoint_due(&self, count: usize) -> Result<bool> {
        if !self.pending_prefix_contains_snapshot_events(count) {
            return Ok(false);
        }

        // Two kinds of snapshot reach this point, and only one needs a write here.
        //
        // A **bulk** snapshot persists its progress through connector-native state, so its handle
        // must checkpoint explicitly — and a missing handle with snapshot rows pending is a genuine
        // state error worth refusing.
        //
        // The handle's cursor stands behind the last chunk it returned. A chunk delivered in parts
        // may only be recorded with the last of them; a crash before that reads the whole chunk
        // again.
        //
        // An **incremental** snapshot has no handle: the driver *is* the stream. Its chunk cursors
        // ride inside the stream's own offset (see `prefix_offset`), written in one atomic record.
        if self.snapshot.is_none() {
            if self.config.incremental_snapshot.is_some() {
                return Ok(false);
            }
            let error = Error::StateError(
                "snapshot events are pending commit but snapshot handle is unavailable".into(),
            );
            self.record_runtime_error("runtime.commit.snapshot_checkpoint_missing", &error);
            return Err(error);
        }

        let undelivered = self.pending_delivery.as_ref().map_or(0, |pending| {
            pending.events.len() - pending.committed_prefix - count
        });
        Ok(undelivered == 0 && self.pending_source_events.is_empty())
    }

    fn committed_confirmation_lsn(&self, count: usize) -> Result<Option<u64>> {
        let pending = match self.pending_delivery.as_ref() {
            Some(pending) => pending,
            None => return Ok(None),
        };

        let remaining = pending.events.len() - pending.committed_prefix;
        if count == 0 || count > remaining {
            return Ok(None);
        }

        let last_committed = &pending.events[pending.committed_prefix + count - 1];

        #[cfg(feature = "postgres")]
        {
            // Snapshot offsets use cursor syntax (e.g. "public.table:(1,46)") and should not
            // drive replication-slot confirmation.
            if last_committed.snapshot.is_some() {
                return Ok(None);
            }

            let is_postgres_event = last_committed
                .source
                .source_name
                .eq_ignore_ascii_case("postgres");

            if !is_postgres_event
                && !matches!(&self.config.source, RuntimeSourceConfig::Postgres(_))
            {
                return Ok(None);
            }

            if !last_committed.source.offset.contains('/') {
                return Ok(None);
            }

            // Confirm the transaction's end position, not the change's own LSN. Leaving the
            // slot's `confirmed_flush_lsn` inside a transaction makes the server re-send
            // that whole transaction — see `StreamHandle::resume_offset_for`.
            Ok(Some(parse_postgres_lsn(
                &self.resume_offset_for(last_committed),
            )?))
        }

        #[cfg(not(feature = "postgres"))]
        {
            let _ = last_committed;
            Ok(None)
        }
    }
}

/// Routes the commit path's checkpoint writes: to the store when the cadence is due, into
/// memory when it is not.
struct Cadence<'a> {
    store: &'a mut dyn Checkpoint,
    held: &'a mut Option<(Box<dyn Offset>, u64)>,
    defer: bool,
}

#[async_trait::async_trait]
impl Checkpoint for Cadence<'_> {
    fn ensure_active(&self) -> Result<()> {
        self.store.ensure_active()
    }
    async fn save(&mut self, offset: &dyn Offset, committed_event_count: u64) -> Result<()> {
        if self.defer {
            *self.held = Some((offset.clone_box(), committed_event_count));
            return Ok(());
        }
        self.store.save(offset, committed_event_count).await?;
        // A later position, now durable, supersedes whatever was held.
        *self.held = None;
        Ok(())
    }

    async fn load(&self) -> Result<Option<Box<dyn Offset>>> {
        self.store.load().await
    }

    async fn get_committed_count(&self) -> Result<u64> {
        self.store.get_committed_count().await
    }

    fn awaits_external_commit(&self) -> bool {
        self.store.awaits_external_commit()
    }

    async fn external_commit_succeeded(&mut self) -> Result<()> {
        self.store.external_commit_succeeded().await
    }
}
