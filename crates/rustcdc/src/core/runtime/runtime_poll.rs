use super::*;

impl CdcRuntime {
    /// Poll the next batch of events.
    ///
    /// Returns an **empty batch** when nothing is available within the poll budget —
    /// that is normal, and is not end of stream. A non-empty batch carries an
    /// [`AckToken`] that must be passed to [`CdcRuntime::commit_ack`] before the
    /// checkpoint advances.
    ///
    /// An unacknowledged batch is **redelivered** by the next call rather than skipped,
    /// so a consumer that drops one loses nothing.
    ///
    /// # Cancel safety
    ///
    /// Dropping this future loses no events: whatever the source had handed over goes back to
    /// it, by reopening the source from the durable checkpoint on the next poll. That is a
    /// reconnect, so a [`tokio::select!`] whose other arm keeps winning makes no progress,
    /// and events already in the runtime's queue can arrive twice unless the idempotency
    /// guard is configured. `commit_ack` is **not** covered: poll that one to completion.
    ///
    /// Checking a shutdown flag between polls avoids the reconnect and costs at most
    /// `max_poll_wait_ms` of latency:
    ///
    /// ```no_run
    /// # use rustcdc::{CdcRuntime, CancellationToken};
    /// # async fn example(runtime: &mut CdcRuntime, shutdown: CancellationToken) -> rustcdc::Result<()> {
    /// while !shutdown.is_cancelled() {
    ///     let batch = runtime.poll_event_batch().await?;
    ///     // …apply and flush…
    ///     runtime.commit_ack(batch.ack_mode()).await?;
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// [`run_to_completion`](CdcRuntime::run_to_completion) and
    /// [`event_batches_cancellable`](CdcRuntime::event_batches_cancellable) both do exactly
    /// this, so a cancellation token handed to either is already safe.
    ///
    /// # Errors
    ///
    /// - [`Error::Backpressure`] when the commit barrier is full. This is flow control,
    ///   not a failure: acknowledge the outstanding batch and call again.
    /// - [`Error::StateError`] if the runtime is not running.
    /// - Source, transform and checkpoint errors, classified by
    ///   [`Error::kind`].
    pub async fn poll_event_batch(&mut self) -> Result<EventBatch> {
        if self.state != RuntimeState::Running {
            let error = Error::StateError("runtime is not running".into());
            self.record_runtime_error("runtime.poll.state", &error);
            return Err(error);
        }

        self.config.checkpoint.ensure_active()?;
        let outcome = self.poll_event_batch_inner().await;
        self.config.checkpoint.ensure_active()?;
        if let Err(error) = &outcome {
            self.note_source_position_lost(error);
        }

        // Every return, including an error. This answers one question — "is the poll loop
        // turning?" — so an idle source returning empty batches must keep it fresh, and a
        // source failing fast in a retry loop is not a *blocked* loop. Recording it only
        // where events are delivered would make a quiet database read as stalled.
        //
        // `last_delivery_at_ms`, written in `deliver_buffered_batch`, is the separate
        // "when did events last arrive" signal that separates `Healthy` from `Idle`.
        self.last_poll_at_ms = Some(now_millis());

        outcome
    }

    /// The body of [`poll_event_batch`](Self::poll_event_batch).
    ///
    /// Split out so the caller-visible wrapper can stamp `last_poll_at_ms` on every
    /// return path without threading that through a dozen `?`s.
    async fn poll_event_batch_inner(&mut self) -> Result<EventBatch> {
        if let Some(batch) = self.current_pending_batch() {
            return Ok(batch);
        }

        // Apply anything an admin task queued through `control_handle()`, and republish
        // live progress for its `&self` readers. Between polls is the only safe point:
        // servicing control operations as a `select!` arm alongside the source poll would
        // cancel it, and a cancelled poll reopens the source.
        self.service_control_commands().await?;

        // An interval that ran out while the pipeline was quiet: nothing else would write it.
        self.flush_checkpoint_if_due().await?;

        // Retry a source confirmation that failed after a durable commit, BEFORE any
        // new events are polled and passed through the idempotency guard.
        //
        // Ordering is the whole point: the source is still replaying events the runtime
        // already committed, and the guard would suppress all of them, producing an
        // empty batch and a silent no-progress loop. Confirming first stops the replay
        // at the source, so there is nothing to suppress.
        self.retry_pending_confirmation().await?;

        if !self.buffered_events.is_empty() {
            return Ok(self.deliver_buffered_batch());
        }

        if !self.pending_source_events.is_empty() {
            let batch = self.flush_pending_source_events()?;
            if !batch.is_empty() {
                return Ok(batch);
            }
            // An empty batch here means every queued event was withheld to keep a
            // transaction whole under `PreserveTransactions`. Returning would re-cut the
            // same events on the next poll and never ask the source for more — the rest of
            // the transaction could never arrive, and the pipeline would wedge. Falling
            // through to the source is what lets it complete.
            tracing::debug!(
                target: "rustcdc::core::runtime",
                withheld = self.pending_source_events.len(),
                "withholding a partial transaction; polling the source for the remainder",
            );
        }

        if !self.injected_events.is_empty() {
            // Taken off the queue only once staged: these have no source to be read from again.
            let chunk: Vec<Event> = self
                .injected_events
                .iter()
                .take(self.config.options.max_buffer_size)
                .cloned()
                .collect();
            let taken = chunk.len();
            self.stage_source_events(chunk).await?;
            self.injected_events.drain(..taken);
            return self.flush_pending_source_events();
        }

        let events = self.read_source().await?;
        if !events.is_empty() {
            self.stage_source_events(events).await?;
        }
        self.reopen_source = false;
        let batch = self.flush_pending_source_events()?;
        if batch.is_empty() {
            self.checkpoint_quiet_position().await?;
        }
        Ok(batch)
    }

    /// Take events from the source's hands into the delivery queue.
    ///
    /// A failure, or a poll dropped in here, leaves nothing that outlasts the events: they are
    /// read again, so nothing may remember having seen them.
    async fn stage_source_events(&mut self, events: Vec<Event>) -> Result<()> {
        // Recorded durably before the events announcing them are queued, so a consumer can
        // never see a schema change the history lacks.
        self.record_schema_change_events(&events).await?;
        // Before transforms, which may change what a duplicate is recognised by.
        let (events, fingerprints) = self.filter_idempotent_events(events)?;
        let events = self.apply_transforms(events).await?;
        self.queued_fingerprints.extend(fingerprints);
        self.pending_source_events.extend(events);
        Ok(())
    }

    /// Expose the runtime as a batch stream that yields non-empty deliveries.
    ///
    /// Empty polls are absorbed rather than yielded, so the stream only produces
    /// batches a consumer can act on.
    pub fn event_batches(&mut self) -> BoxStream<'_, Result<EventBatch>> {
        stream::unfold(self, |runtime| async move {
            loop {
                match runtime.poll_event_batch().await {
                    Ok(batch) if batch.is_empty() => {
                        // Yield to the scheduler before looping.
                        //
                        // A source that returns empty *synchronously* — a disabled
                        // source, or any handle that does not honour
                        // `max_poll_wait_ms` — turns this into an async fn that never
                        // awaits, which starves its tokio worker thread and can wedge
                        // an entire single-threaded runtime. `yield_now` costs nothing
                        // on the normal path, where the source poll already awaited.
                        tokio::task::yield_now().await;
                        continue;
                    }
                    Ok(batch) => return Some((Ok(batch), runtime)),
                    Err(error) => return Some((Err(error), runtime)),
                }
            }
        })
        .boxed()
    }

    pub(super) async fn apply_transforms(&mut self, events: Vec<Event>) -> Result<Vec<Event>> {
        if self.transform_pipeline.is_empty() || events.is_empty() {
            return Ok(events);
        }

        // Fast path: run the whole batch through each stage in turn.
        //
        // Driven one event at a time, `#[async_trait]` would box a future per stage per
        // event — O(events × stages) heap allocations on the hottest path in the library,
        // to await work that never yields. Batching also lets a stage amortise per-batch
        // setup.
        //
        // `Halt` is the default, and under it a failure aborts the batch anyway, so there
        // is nothing to attribute per event.
        if self.config.options.transform_error_policy == TransformErrorPolicy::Halt {
            let mut batch = events;
            return match self.transform_pipeline.apply_batch(&mut batch).await {
                Ok(()) => Ok(batch),
                Err(error) => {
                    self.record_runtime_error("runtime.transform.halt", &error);
                    Err(error)
                }
            };
        }

        // `Skip` needs per-event attribution: which event failed, so it can be counted,
        // logged with its offset, and handed to the dead-letter handler. That is
        // inherently per-event work, and `Skip` already clones each event for the DLQ, so
        // there is no fast path to lose here.
        let has_dlq = self.config.options.dead_letter_handler.is_some();
        let mut out = Vec::with_capacity(events.len());
        for event in events {
            let table = event.table.clone();
            let offset = event.source.offset.clone();
            // Only preserve a DLQ copy when a handler is configured — avoids a
            // full Event clone (including before/after JSON Values) on the common path.
            let dlq_copy = has_dlq.then(|| event.clone());
            match self.transform_pipeline.apply(event).await {
                Ok(Some(event)) => out.push(event),
                Ok(None) => {}
                // A stage that is wrong fails on every event of the table: skipping them one
                // by one would skip the table.
                Err(error) if matches!(error.root_cause(), Error::ConfigError(_)) => {
                    self.record_runtime_error("runtime.transform.halt", &error);
                    return Err(error);
                }
                Err(error) => {
                    // The checkpoint will advance past this event, so it is
                    // unrecoverable. Count it — this is the metric the docs
                    // promised and the crate never emitted.
                    self.total_events_skipped = self.total_events_skipped.saturating_add(1);
                    self.record_runtime_error("runtime.transform.skip", &error);
                    tracing::warn!(
                        target: "rustcdc::core::runtime",
                        table = %table,
                        offset = %offset,
                        error = %error.report(),
                        "runtime transform error; skipping event",
                    );
                    if let Some((handler, original)) = self
                        .config
                        .options
                        .dead_letter_handler
                        .as_ref()
                        .zip(dlq_copy)
                    {
                        handler(original, error);
                    }
                    continue;
                }
            }
        }
        Ok(out)
    }

    /// Retry a source confirmation that failed after a durable checkpoint commit.
    ///
    /// Succeeds silently when there is nothing pending. When the retry itself fails
    /// the LSN is retained and the caller continues — a single transient failure must
    /// not take the pipeline down. Escalation to a hard error happens in
    /// [`Self::filter_idempotent_events`], once the failure has demonstrably produced
    /// a no-progress loop.
    async fn retry_pending_confirmation(&mut self) -> Result<()> {
        let Some(lsn) = self.pending_confirmation_lsn else {
            return Ok(());
        };
        let Some(stream) = self.stream.as_mut() else {
            return Ok(());
        };

        self.config.checkpoint.ensure_active()?;
        match stream.confirm_lsn(lsn).await {
            Ok(()) => {
                tracing::info!(
                    target: "rustcdc::core::runtime",
                    lsn,
                    "runtime confirmed a previously failed source position; \
                     replay of already-committed events will stop",
                );
                self.pending_confirmation_lsn = None;
                self.unconfirmed_stall_polls = 0;
            }
            Err(error) => {
                self.record_runtime_error("runtime.poll.confirm_lsn_retry", &error);
                tracing::warn!(
                    target: "rustcdc::core::runtime",
                    lsn,
                    error = %error.report(),
                    "runtime could not confirm a durably committed source position; \
                     the source will keep replaying committed events",
                );
            }
        }
        Ok(())
    }

    /// Drop the events already seen or queued. Returns the fingerprints of those left, which
    /// the guard learns only when the queue they join has been delivered.
    fn filter_idempotent_events(
        &mut self,
        events: Vec<Event>,
    ) -> Result<(Vec<Event>, Fingerprints)> {
        let Some(guard) = self.idempotency_guard.as_mut() else {
            return Ok((events, Fingerprints::default()));
        };
        let mut fingerprints = Fingerprints::with_capacity(events.len());

        let input_len = events.len();
        let mut out = Vec::with_capacity(input_len);
        for event in events {
            if guard.is_new(&event, &self.queued_fingerprints, &mut fingerprints)? {
                out.push(event);
            } else {
                self.total_events_deduplicated = self.total_events_deduplicated.saturating_add(1);
            }
        }

        // Detect the no-progress loop: the source delivered events, the guard
        // suppressed every one of them, and a durably committed position remains
        // unconfirmed. Left alone this returns empty batches forever while every
        // health signal reports green, and on PostgreSQL the slot pins WAL on the
        // primary until the disk fills.
        if input_len > 0 && out.is_empty() && self.pending_confirmation_lsn.is_some() {
            self.unconfirmed_stall_polls = self.unconfirmed_stall_polls.saturating_add(1);
            if self.unconfirmed_stall_polls >= UNCONFIRMED_STALL_POLL_LIMIT {
                let lsn = self.pending_confirmation_lsn.unwrap_or_default();
                let error = Error::Unrecoverable(format!(
                    "runtime is not making progress: source position {lsn} was durably \
                     checkpointed but could not be confirmed to the source, so the source \
                     keeps replaying already-committed events and the idempotency guard \
                     suppresses all of them. {} consecutive polls produced no deliverable \
                     events. Operator action required: restore connectivity to the source \
                     so the position can be confirmed (for PostgreSQL this is \
                     pg_replication_slot_advance — check the slot still exists and the \
                     role retains REPLICATION). Until then the source retains its log \
                     (on PostgreSQL, WAL on the primary).",
                    self.unconfirmed_stall_polls
                ));
                self.record_runtime_error("runtime.poll.unconfirmed_stall", &error);
                return Err(error);
            }
        } else if !out.is_empty() {
            self.unconfirmed_stall_polls = 0;
        }

        Ok((out, fingerprints))
    }

    fn flush_pending_source_events(&mut self) -> Result<EventBatch> {
        if self.pending_source_events.is_empty() {
            self.record_delivered_fingerprints();
            return Ok(EventBatch::empty());
        }

        let available = self
            .config
            .options
            .max_buffer_size
            .saturating_sub(self.commit_barrier.pending_count());

        if available == 0 {
            // Backpressure is flow control, not a failure. Classifying it as
            // `StateError` made it `ErrorKind::Terminal` — documented as "a permanent
            // problem that retrying will not resolve" — so an embedder following the
            // crate's own retry guidance would shut down on routine buffer pressure.
            let error = Error::Backpressure(
                "runtime commit barrier is full; acknowledge the outstanding batch with \
                 commit_ack() before polling again. This is normal flow control: the same \
                 poll succeeds once in-flight events are committed."
                    .into(),
            );
            self.record_runtime_error("runtime.poll.buffer_full", &error);
            return Err(error);
        }

        // Cut the batch on the byte budget as well as the event count: `max_event_bytes`
        // is how an operator protects a downstream with a hard message-size limit.
        let max_bytes = self.config.options.max_event_bytes;
        let mut chunk = Vec::with_capacity(available.min(self.pending_source_events.len()));
        let mut chunk_bytes = 0usize;

        while chunk.len() < available {
            let Some(event) = self.pending_source_events.pop_front() else {
                break;
            };

            if let Some(limit) = max_bytes {
                let event_bytes = event.estimated_serialized_bytes();
                // Always deliver at least one event, even if it alone exceeds the
                // budget. Refusing would stall the pipeline permanently on a single
                // oversized row with no way for the caller to make progress; the batch
                // simply ends up over budget and the caller can see why.
                if !chunk.is_empty() && chunk_bytes.saturating_add(event_bytes) > limit {
                    self.pending_source_events.push_front(event);
                    break;
                }
                chunk_bytes = chunk_bytes.saturating_add(event_bytes);
            }

            chunk.push(event);
        }

        self.trim_to_transaction_boundary(&mut chunk);
        let batch = self.buffer_and_deliver(chunk)?;
        self.record_delivered_fingerprints();
        Ok(batch)
    }

    /// Nothing that was read is still queued, so everything read counts as seen.
    fn record_delivered_fingerprints(&mut self) {
        if self.pending_source_events.is_empty()
            && let Some(guard) = self.idempotency_guard.as_mut()
        {
            guard.record(std::mem::take(&mut self.queued_fingerprints));
        }
    }

    /// Withhold a trailing partial transaction from `chunk` under
    /// [`TransactionBoundaryPolicy::PreserveTransactions`].
    ///
    /// A batch is cut on buffer capacity, byte budget, or simply on what the source has
    /// delivered so far — none of which knows anything about transactions. This holds back
    /// the trailing run of events belonging to a transaction that is not yet known to have
    /// ended, so every delivered batch ends on a boundary.
    ///
    /// # Knowing that a transaction ended
    ///
    /// Two signals count as proof, and nothing else does:
    ///
    /// 1. The last event says so — `event_index + 1 == total_events`. Streaming decoders
    ///    usually cannot fill `total_events` in, so this is the weaker signal.
    /// 2. The **next** event belongs to a different transaction. Seeing the next transaction
    ///    begin is how a log-based source proves the previous one is complete.
    ///
    /// Absence of proof is not proof: an empty queue behind the cut means the rest has not
    /// arrived yet, not that there is no rest.
    ///
    /// # Why this cannot wedge
    ///
    /// Holding back could stall delivery if a transaction never completes. It is bounded by
    /// the batch limits: once a single unfinished transaction fills the batch, by count or by
    /// bytes, it is delivered split with a WARN naming the transaction. A permanent silent
    /// stall is strictly worse than the split this policy exists to avoid.
    pub(super) fn trim_to_transaction_boundary(&mut self, chunk: &mut Vec<Event>) {
        if self.config.options.transaction_boundary
            != TransactionBoundaryPolicy::PreserveTransactions
        {
            return;
        }

        // An event with no transaction metadata — a snapshot row, or a connector that does
        // not report boundaries — is its own boundary and is never withheld.
        let Some(last_tx) = chunk
            .last()
            .and_then(|event| event.transaction.as_ref())
            .map(|tx| tx.tx_id)
        else {
            return;
        };

        // Signal 1: the transaction declared its size and this is the final event.
        if chunk
            .last()
            .and_then(|event| event.transaction.as_ref())
            .is_some_and(|tx| {
                tx.total_events
                    .is_some_and(|total| tx.event_index.saturating_add(1) >= total)
            })
        {
            return;
        }

        let same_tx = |event: &Event| {
            event
                .transaction
                .as_ref()
                .is_some_and(|tx| tx.tx_id == last_tx)
        };

        // Signal 2: the event behind the cut belongs to another transaction. Only the first
        // one counts: a later transaction further back says nothing about the rest of this
        // one queued in between.
        let next_is_same = self.pending_source_events.front().map(same_tx);
        if next_is_same == Some(false) {
            return;
        }

        match chunk.iter().rposition(|event| !same_tx(event)) {
            Some(index) => {
                // Push the trailing partial transaction back, preserving order.
                for event in chunk.drain(index + 1..).rev() {
                    self.pending_source_events.push_front(event);
                }
            }
            None => {
                // The whole chunk is one transaction with no end in sight. Hold it back
                // and wait — unless it already fills the batch (more of it is queued behind a
                // limit), in which case waiting would be a permanent stall.
                if next_is_same == Some(true) || chunk.len() >= self.config.options.max_buffer_size
                {
                    tracing::warn!(
                        target: "rustcdc::core::runtime",
                        tx_id = last_tx,
                        max_buffer_size = self.config.options.max_buffer_size,
                        max_event_bytes = self.config.options.max_event_bytes,
                        "transaction does not fit in one batch; delivering it split despite \
                         TransactionBoundaryPolicy::PreserveTransactions. Raise \
                         max_buffer_size and max_event_bytes above the largest transaction this source produces \
                         to restore the guarantee.",
                    );
                    return;
                }
                for event in chunk.drain(..).rev() {
                    self.pending_source_events.push_front(event);
                }
            }
        }
    }

    /// Register `events` with the commit barrier and deliver them.
    ///
    /// An event that cannot be accepted ends the batch in front of it: it and everything
    /// behind it return to the queue, so the error is reported at that event for as long as
    /// it stays, and nothing around it is lost.
    pub(super) fn buffer_and_deliver(&mut self, events: Vec<Event>) -> Result<EventBatch> {
        let mut events = events.into_iter();
        while let Some(event) = events.next() {
            match self.accept_event(&event) {
                Ok(true) => self.buffered_events.push_back(event),
                Ok(false) => {}
                Err(error) => {
                    for event in std::iter::once(event).chain(events).rev() {
                        self.pending_source_events.push_front(event);
                    }
                    if self.buffered_events.is_empty() {
                        return Err(error);
                    }
                    break;
                }
            }
        }
        Ok(self.deliver_buffered_batch())
    }

    /// Register one event with the commit barrier. `false` means it was quarantined.
    fn accept_event(&mut self, event: &Event) -> Result<bool> {
        if self.config.options.validate_events
            && let Err(error) = event.validate_or_error()
        {
            // Validation runs upstream of every sink, so under `Halt` a permanently invalid
            // event is unreachable by the dead-letter handler *and* unskippable: the source
            // position cannot advance past an event that was never accepted. `Quarantine` is
            // the way out.
            if self.config.options.validation_error_policy != ValidationErrorPolicy::Quarantine {
                self.record_runtime_error("runtime.validation.halt", &error);
                return Err(error);
            }

            self.total_events_skipped = self.total_events_skipped.saturating_add(1);
            self.record_runtime_error("runtime.validation.quarantine", &error);
            tracing::warn!(
                target: "rustcdc::core::runtime",
                table = %event.table,
                offset = %event.source.offset,
                error = %error.report(),
                "event failed envelope validation; quarantining and advancing past it",
            );
            // Config validation guarantees the handler exists under this policy.
            if let Some(handler) = self.config.options.dead_letter_handler.as_ref() {
                handler(event.clone(), error);
            }
            return Ok(false);
        }
        if event.snapshot.is_some() {
            // A snapshot row carries a chunk cursor, not a log position, so it has no offset of
            // its own. Ask the stream handle for one: during an incremental snapshot that
            // offset carries the chunk cursors, and without it a restart re-reads every table
            // from row zero. Rows of a bulk snapshot stay non-persistent — their progress is
            // persisted by `SnapshotHandle::checkpoint`, and a per-event offset here would
            // clobber it.
            match self
                .stream
                .as_ref()
                .filter(|_| self.snapshot.is_none())
                .and_then(|stream| stream.position_offset())
            {
                Some(offset) => self.commit_barrier.add_boxed_event(offset)?,
                None => self.commit_barrier.add_non_persistent_event()?,
            }
        } else {
            let offset = self.build_checkpoint_offset(event)?;
            self.commit_barrier.add_event(offset)?;
        }
        Ok(true)
    }

    /// The offset string this event must be checkpointed at.
    ///
    /// An event's own [`SourceMetadata::offset`](crate::core::SourceMetadata) identifies the
    /// *change*; the position a restart resumes from is the first position **not** consumed,
    /// and for a log whose decoder filters at transaction granularity those are different.
    /// [`StreamHandle::resume_offset_for`] lets the connector say so; connectors that do not
    /// override it get their own offset, which is what the trait's default means.
    pub(super) fn resume_offset_for(&self, event: &Event) -> String {
        self.stream
            .as_ref()
            .and_then(|stream| stream.resume_offset_for(event))
            .unwrap_or_else(|| event.source.offset.clone())
    }

    /// How far into its transaction the checkpoint at `event` is; see
    /// [`StreamHandle::resume_within`].
    #[cfg(any(feature = "postgres", feature = "mysql"))]
    fn resume_within(&self, event: &Event) -> Option<crate::checkpoint::TransactionResume> {
        self.stream
            .as_ref()
            .and_then(|stream| stream.resume_within(event))
    }

    fn build_checkpoint_offset(&self, event: &Event) -> Result<GenericOffset> {
        let source_type = self
            .source_type()
            .unwrap_or(event.source.source_name.as_str());

        // Incremental-snapshot chunk cursors must become durable in the *same* write
        // as the stream position they were captured against — two separately written
        // records could disagree after a crash between them.
        let incremental_snapshot = self
            .stream
            .as_ref()
            .and_then(|stream| stream.incremental_snapshot_state());

        #[cfg(feature = "postgres")]
        if let RuntimeSourceConfig::Postgres(config) = &self.config.source {
            // The transaction's end position, not the change's own LSN — see
            // `Self::resume_offset_for`. Checkpointing the change LSN made
            // `START_REPLICATION` replay that whole transaction on every restart.
            let lsn = parse_postgres_lsn(&self.resume_offset_for(event))?;
            let slot_name = config.replication_slot_name.clone();
            let offset = PostgresOffset::new(lsn, slot_name)
                .with_incremental_snapshot(incremental_snapshot)
                .with_transaction(self.resume_within(event));
            return Ok(GenericOffset::new(
                "postgres",
                offset
                    .encode()
                    .map_err(|error| Error::CheckpointError(error.to_string()))?,
            ));
        }

        #[cfg(feature = "mysql")]
        let mysql_family = {
            let mysql_family = matches!(&self.config.source, RuntimeSourceConfig::Mysql(_));
            #[cfg(feature = "mariadb")]
            let mysql_family =
                mysql_family || matches!(&self.config.source, RuntimeSourceConfig::MariaDb(_));
            mysql_family
        };

        #[cfg(feature = "mysql")]
        if mysql_family {
            let (binlog_file, binlog_pos, gtid) =
                parse_mysql_stream_offset(&self.resume_offset_for(event))?;
            // Carry the flavor so the checkpoint lands in the right file — a MariaDB
            // stream writing checkpoint_mysql.json finds nothing on restart and
            // silently resumes from the current binlog position.
            let flavor = self
                .config
                .source
                .source_type()
                .unwrap_or("mysql")
                .to_string();
            let offset = MysqlOffset::new(flavor, binlog_file, binlog_pos, gtid)
                .with_incremental_snapshot(incremental_snapshot)
                .with_transaction(self.resume_within(event));
            return Ok(GenericOffset::new(
                source_type.to_string(),
                offset
                    .encode()
                    .map_err(|error| Error::CheckpointError(error.to_string()))?,
            ));
        }

        #[cfg(feature = "sqlserver")]
        if matches!(&self.config.source, RuntimeSourceConfig::SqlServer(_)) {
            let offset = crate::checkpoint::SqlServerOffset::new(self.resume_offset_for(event))
                .with_incremental_snapshot(incremental_snapshot);
            return Ok(GenericOffset::new(
                "sqlserver",
                offset
                    .encode()
                    .map_err(|error| Error::CheckpointError(error.to_string()))?,
            ));
        }

        let _ = incremental_snapshot;
        // A source this runtime does not know: persist the handle's resume position
        // **verbatim**, which is what the `Source` docs promise and what `Offset::encode`
        // requires ("whatever `encode` produces has to be decodable back into a resumable
        // position by the connector that wrote it").
        //
        // Two things this must not do. JSON-encoding the string would hand a connector
        // whose offset is `42` back `"42"` on restart — quotes and all. And reading
        // `event.source.offset` directly would ignore `StreamHandle::resume_offset_for`,
        // which the trait documents as what the runtime checkpoints: a connector whose log
        // filters at transaction granularity would get a duplicate on every restart.
        //
        // The default returns `None` and falls back to the event's own offset, so a
        // connector that does not override it is unaffected.
        Ok(GenericOffset::new(
            source_type.to_string(),
            self.resume_offset_for(event).into_bytes(),
        ))
    }

    fn current_pending_batch(&self) -> Option<EventBatch> {
        let pending = self.pending_delivery.as_ref()?;
        let uncommitted_len = pending.events.len() - pending.committed_prefix;
        // Share the buffer and carry an offset rather than copying the suffix — a
        // redelivered batch is re-derived on every poll until it is acknowledged.
        Some(EventBatch {
            events: Arc::clone(&pending.events),
            offset: pending.committed_prefix,
            ack_token: Some(AckToken {
                delivery_id: pending.delivery_id,
                event_count: uncommitted_len,
                epoch: pending.ack_epoch,
            }),
        })
    }

    fn deliver_buffered_batch(&mut self) -> EventBatch {
        let mut events = Vec::new();
        while events.len() < self.config.options.max_buffer_size {
            let Some(event) = self.buffered_events.pop_front() else {
                break;
            };
            events.push(event);
        }

        if events.is_empty() {
            return EventBatch::empty();
        }

        let now_ms = now_millis();
        self.total_events_polled = self.total_events_polled.saturating_add(events.len() as u64);
        // "Events actually arrived", not "a poll happened" — the poll timestamp is
        // stamped by `poll_event_batch` on every return, empty batches included. Keeping
        // the two apart is what lets `derive_health` tell a quiet source (`Idle`) from a
        // poll loop that has stopped turning (`Stalled`).
        self.last_delivery_at_ms = Some(now_ms);
        // `event_trace_id` costs two String allocations per event; skip it entirely
        // when the tracer discards what it is given (the default).
        let tracing_enabled = self.observability().tracer.is_enabled();
        for event in &events {
            if tracing_enabled {
                self.observability()
                    .tracer
                    .trace_event_start(&Self::event_trace_id(event));
            }
            let source_ts = normalize_source_timestamp_ms(event.source.timestamp).min(now_ms);
            let latency_ms = now_ms.saturating_sub(source_ts);
            self.observability()
                .metrics
                .record_event_processed(event.op, latency_ms);
            // Trace level so production is not flooded; enable it per-target to debug.
            tracing::trace!(
                target: "rustcdc::core::runtime",
                table = %event.table,
                op = %event.op,
                offset = %event.source.offset,
                tx_id = event.transaction.as_ref().map(|tx| tx.tx_id),
                event_index = event.transaction.as_ref().map(|tx| tx.event_index),
                source_ts,
                latency_ms,
                "event delivered to caller",
            );
        }
        if let Some(latest_source_ts) = events
            .iter()
            .map(|event| normalize_source_timestamp_ms(event.source.timestamp))
            .max()
        {
            self.last_source_event_ts_ms = Some(
                self.last_source_event_ts_ms
                    .map_or(latest_source_ts, |previous| previous.max(latest_source_ts)),
            );
        }
        self.record_replication_lag_metric();

        let delivery_id = self.next_delivery_id;
        self.next_delivery_id = self.next_delivery_id.saturating_add(1);
        self.delivered_not_committed = self.delivered_not_committed.saturating_add(events.len());
        let event_count = events.len();
        let events = Arc::new(events);
        self.pending_delivery = Some(PendingDelivery {
            delivery_id,
            events: Arc::clone(&events),
            committed_prefix: 0,
            ack_epoch: 0,
        });

        EventBatch {
            events,
            // A fresh delivery starts at the head of its own buffer.
            offset: 0,
            ack_token: Some(AckToken {
                delivery_id,
                event_count,
                epoch: 0,
            }),
        }
    }

    /// Inject a test event directly into the runtime buffer.
    pub fn enqueue_event(&mut self, event: Event) -> Result<()> {
        let queued_events = self.buffered_events.len() + self.injected_events.len();
        if queued_events >= self.config.options.max_buffer_size {
            // Flow control, not a failure — same reasoning as the commit-barrier
            // guard in `flush_pending_source_events`.
            return Err(Error::Backpressure(
                "runtime buffer is full; poll and acknowledge the buffered events before \
                 enqueuing more"
                    .into(),
            ));
        }

        self.injected_events.push_back(event);
        Ok(())
    }

    /// Parse and persist a DDL statement, then emit a canonical `schema_change` event.
    ///
    /// Returns `Ok(None)` when the statement is not a supported DDL command.
    pub async fn capture_ddl_statement(
        &mut self,
        dialect: DdlDialect,
        statement: &str,
        source_name: &str,
        offset: String,
        ts_ms: u64,
    ) -> Result<Option<Event>> {
        let Some(parsed) = parse_ddl_statement(dialect, statement) else {
            return Ok(None);
        };

        let mut captured = parsed.into_captured();
        captured.ts = ts_ms;

        let schema_version = match captured.to_schema_event() {
            Some(schema_event) => {
                let version = self
                    .config
                    .schema_history
                    .record_ddl(&offset, schema_event)
                    .await?;
                if let Some(retention) = self.config.options.schema_history_retention {
                    self.config
                        .schema_history
                        .apply_retention(retention)
                        .await?;
                }
                Some(version)
            }
            None => None,
        };

        let mut event = captured.to_event(source_name, offset, ts_ms);
        if let Some(version) = schema_version
            && let Some(after) = event.after.as_mut().and_then(|value| value.as_object_mut())
        {
            after.insert("schema_version".into(), serde_json::json!(version));
        }

        self.enqueue_event(event.clone())?;
        Ok(Some(event))
    }

    /// Record connector-emitted schema-change events into the durable schema history.
    ///
    /// The connectors synthesize `Operation::SchemaChange` events and hand them to the runtime like
    /// any other event, so this is the one place where all of them converge. The DDL is durably
    /// recorded *before* the event that announces it is enqueued for delivery, so a consumer can
    /// never observe a schema change the history does not already contain.
    ///
    /// Rows record their shape here too, in batch order with the statements; see
    /// [`record_row_shape`](Self::record_row_shape).
    ///
    /// # Why a rejected entry does not stop the pipeline
    ///
    /// [`CapturedDdl::history_identity`] makes recording idempotent under replay. What remains is
    /// a history that cannot accept the statement: an `ALTER TABLE` diff for a table the store has
    /// never seen, as an `InMemorySchemaHistory` after any restart. Propagating that would fail
    /// identically on every restart. The event is self-describing and still reaches the consumer,
    /// so the loss is a gap in an auxiliary index: it is logged at ERROR with the remedy, and
    /// capture continues.
    ///
    /// A store that is *broken* rather than merely inconsistent — an I/O failure, a lost owner
    /// lease — still propagates.
    pub(crate) async fn record_schema_change_events(&mut self, events: &[Event]) -> Result<()> {
        for event in events {
            if !event.op.is_schema_change() {
                self.record_row_shape(event).await?;
                continue;
            }
            let Some(after) = event.after.as_ref() else {
                continue;
            };
            let Some(captured) = crate::ddl_capture::CapturedDdl::from_event_payload(after) else {
                // Not a shape we can turn into a schema-history entry (for example a
                // synthetic relation-change event with no parseable statement). The
                // event still reaches the consumer; only the history entry is skipped.
                continue;
            };
            let Some(schema_event) = captured.to_schema_event() else {
                continue;
            };
            // The statement moves the history's latest schema; the next row compares
            // against that rather than against what this cache last saw.
            self.forget_recorded_shape(&captured.schema, &captured.table);

            match self
                .config
                .schema_history
                .record_ddl(
                    &captured.history_identity(&event.source.offset),
                    schema_event,
                )
                .await
            {
                Ok(_) => {}
                Err(error @ Error::SchemaError(_)) => {
                    self.record_runtime_error("runtime.schema_history.rejected", &error);
                    tracing::error!(
                        target: "rustcdc::core::runtime",
                        table = %event.table,
                        offset = %event.source.offset,
                        error = %error.report(),
                        "schema history rejected a captured DDL statement; capture continues \
                         and the event still reaches the consumer, but the history now has a \
                         gap. A durable SchemaHistory (FileSchemaHistory) that survived the \
                         restart is the usual fix — an in-memory store cannot apply an ALTER \
                         diff to a table it no longer remembers.",
                    );
                    continue;
                }
                Err(error) => return Err(error),
            }
            if let Some(retention) = self.config.options.schema_history_retention {
                self.config
                    .schema_history
                    .apply_retention(retention)
                    .await?;
            }
        }
        Ok(())
    }

    /// Returns an async stream of [`EventBatch`] values that stops when `token` is cancelled.
    ///
    /// Each item yielded from the stream must be acknowledged via [`CdcRuntime::commit_ack`]
    /// before the next poll to preserve at-least-once delivery guarantees.
    ///
    /// The stream terminates with the cancellation signal; no error is emitted for normal
    /// cancellation. The runtime remains in `Running` state after the stream ends — call
    /// [`CdcRuntime::stop`] or [`CdcRuntime::drain_and_stop`] to shut down cleanly.
    ///
    /// # Cancellation is observed between polls
    ///
    /// The token is checked before each poll rather than raced against one. A `select!`
    /// would silently discard a batch the source had already handed over whenever the token
    /// fired mid-poll — see
    /// [`poll_event_batch`](CdcRuntime::poll_event_batch)'s cancel-safety note. Termination
    /// therefore takes up to `max_poll_wait_ms`, which is the budget a poll already returns
    /// within.
    pub fn event_batches_cancellable(
        &mut self,
        token: tokio_util::sync::CancellationToken,
    ) -> impl futures_util::Stream<Item = Result<EventBatch>> + '_ {
        futures_util::stream::unfold((self, token), |(runtime, token)| async move {
            if token.is_cancelled() {
                return None;
            }
            let result = runtime.poll_event_batch().await;
            Some((result, (runtime, token)))
        })
    }
}
