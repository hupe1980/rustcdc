use super::*;

impl CdcRuntime {
    /// Start the runtime and initialize source handles.
    ///
    /// A start that fails because the source invalidated its replication slot leaves the
    /// runtime reporting [`StallCause::SourcePositionLost`], so a caller that keeps the
    /// process up to report it has the verdict to report.
    pub async fn start(&mut self) -> Result<()> {
        let outcome = self.start_inner().await;
        if let Err(error) = &outcome {
            self.note_source_position_lost(error);
        }
        outcome
    }

    async fn start_inner(&mut self) -> Result<()> {
        match self.state {
            RuntimeState::Idle | RuntimeState::Stopped => {}
            RuntimeState::Running => {
                let error = Error::StateError("runtime already started".into());
                self.record_runtime_error("runtime.start.state", &error);
                return Err(error);
            }
            RuntimeState::Stopping => {
                let error = Error::StateError("runtime is currently stopping".into());
                self.record_runtime_error("runtime.start.state", &error);
                return Err(error);
            }
        }

        if self.config.options.schema_history_retention.is_none() {
            // Warn rather than refuse to start. Schema history grows only in response to
            // actual DDL on captured tables, which is rare in most deployments — refusing
            // to start over an unbounded-growth risk that may never materialize is
            // disproportionate.
            tracing::warn!(
                target: "rustcdc::core::runtime",
                "no schema_history_retention policy configured; schema history will grow \
                 without bound in DDL-heavy deployments. Configure \
                 RuntimeOptions::with_schema_history_retention() to bound it.",
            );
        }

        let committed_event_count = self
            .config
            .checkpoint
            .get_committed_count()
            .await
            .inspect_err(|error| {
                self.record_runtime_error("runtime.start.committed_count", error)
            })?;
        self.commit_barrier
            .hydrate_committed_event_count(committed_event_count)
            .inspect_err(|error| {
                self.record_runtime_error("runtime.start.barrier_hydrate", error)
            })?;

        // What an earlier run of this runtime remembered describes events it may have handed
        // back unacknowledged. Suppressing those as duplicates now would lose them.
        self.idempotency_guard = Self::build_idempotency_guard(&self.config.options)?;
        self.queued_fingerprints.clear();
        self.recorded_shapes.clear();
        self.pending_confirmation_lsn = None;
        self.awaiting_external_commit = None;
        self.unconfirmed_stall_polls = 0;

        if matches!(self.source, RuntimeSource::Disabled) {
            self.state = RuntimeState::Running;
            self.observability().tracer.trace_checkpoint_barrier("open");
            self.reset_run_counters();
            return Ok(());
        }

        if self.config.incremental_snapshot.is_some() && !self.config.snapshot_tables.is_empty() {
            return Err(Error::ConfigError(
                "cannot configure both snapshot_tables and incremental_snapshot; choose one startup mode"
                    .into(),
            ));
        }

        let checkpoint = self.config.checkpoint.load().await?;
        self.source
            .connect()
            .await
            .inspect_err(|error| self.record_runtime_error("runtime.start.connect", error))?;
        Box::pin(self.open_source(checkpoint)).await?;

        self.state = RuntimeState::Running;
        self.observability().tracer.trace_checkpoint_barrier("open");
        self.reset_run_counters();
        Ok(())
    }

    /// Zero the per-run counters and timestamps `start()` reports against.
    ///
    /// One function rather than three copies: the copies had drifted, and the drift was
    /// silent. `total_events_skipped` was reset by none of them, so a restarted runtime
    /// reported skips from a previous run, and the `Disabled` source path set no
    /// `started_at_ms` at all — leaving `uptime_ms` at zero forever on the one
    /// configuration used by every embedder testing against a custom source.
    fn reset_run_counters(&mut self) {
        self.started_at_ms = Some(now_millis());
        self.last_poll_at_ms = None;
        self.last_delivery_at_ms = None;
        self.last_source_event_ts_ms = None;
        self.last_commit_at_ms = None;
        self.delivery_failure = None;
        self.source_position_lost = None;
        self.last_slot_wal_status = None;
        self.last_slot_safe_wal_size_bytes = None;
        self.last_slot_decoding = None;
        self.total_events_polled = 0;
        self.total_events_committed = 0;
        self.total_events_deduplicated = 0;
        self.total_events_skipped = 0;
    }

    /// Drive the whole pipeline into the registered sink until `shutdown` is cancelled.
    ///
    /// ```text
    /// poll a batch → send each event → flush the sink → acknowledge
    /// ```
    ///
    /// Flushing **before** acknowledging is what makes at-least-once hold: the other way round, a
    /// crash in the gap advances the durable checkpoint past events the sink never accepted, and
    /// nothing replays them.
    ///
    /// Register the sink with [`CdcRuntime::register_sink`] and
    /// [`start`](CdcRuntime::start) the runtime first.
    ///
    /// # Returns
    ///
    /// The number of events delivered and acknowledged, once `shutdown` is cancelled. The runtime
    /// is still `Running` and the sink still registered — call
    /// [`stop`](CdcRuntime::stop) to shut down and close the sink.
    ///
    /// Cancellation is observed **between** polls, never in the middle of one, because a cancelled
    /// [`poll_event_batch`](CdcRuntime::poll_event_batch) costs a reconnect and the acknowledgement
    /// after it must not be cancelled at all. Shutdown therefore takes up to `max_poll_wait_ms`,
    /// the budget the poll returns within.
    ///
    /// # Errors
    ///
    /// Returns on the first error from the source, a transform, the sink, or the checkpoint. A
    /// batch that failed mid-delivery is **not** acknowledged, so it is redelivered by the next
    /// poll — retrying is calling this again. Because that batch is left in flight,
    /// [`stop`](CdcRuntime::stop) refuses until it is acknowledged;
    /// [`force_stop`](CdcRuntime::force_stop) hands it back instead.
    ///
    /// # When to write the loop yourself
    ///
    /// When the write has to be coordinated with something the runtime cannot see — your own
    /// database transaction, a two-phase commit, per-branch error handling across a fan-out.
    /// [`poll_event_batch`](CdcRuntime::poll_event_batch) and
    /// [`commit_ack`](CdcRuntime::commit_ack) remain the supported way to do that.
    ///
    /// # Flush frequency
    ///
    /// Every batch is flushed. The acknowledgement cannot outrun the flush, so a rarer flush would
    /// mean a growing redelivery window. To batch more, raise [`RuntimeOptions::max_buffer_size`].
    pub async fn run_to_completion(
        &mut self,
        shutdown: tokio_util::sync::CancellationToken,
    ) -> Result<u64> {
        // Moved out for the duration of the run so the loop can hold `&mut sink` and
        // `&mut self` at once, and put back afterwards so `stop()` still closes it.
        let slot = self.registered_sink.take().ok_or_else(|| {
            Error::ConfigError(
                "run_to_completion needs a sink to deliver to; call \
                 CdcRuntime::register_sink(...) before start(), or drive \
                 poll_event_batch/commit_ack yourself"
                    .into(),
            )
        })?;
        let mut sink = slot
            .into_inner()
            .unwrap_or_else(std::sync::PoisonError::into_inner);

        let result = self.run_sink_loop(&mut sink, shutdown).await;
        self.registered_sink = Some(std::sync::Mutex::new(sink));
        result
    }

    async fn run_sink_loop(
        &mut self,
        sink: &mut BoxedSink,
        shutdown: tokio_util::sync::CancellationToken,
    ) -> Result<u64> {
        use crate::sink::SinkAdapter as _;

        let sink_name = sink.name().to_string();
        let mut delivered = 0u64;

        loop {
            // Checked between polls, never raced against one: a cancelled poll reopens the
            // source, and this runtime may go on polling.
            //
            // Shutdown latency is therefore bounded by `max_poll_wait_ms`, which is the
            // budget the poll already promises to return within.
            if shutdown.is_cancelled() {
                // What was acknowledged under a checkpoint interval is made durable on
                // the way out, not left for the next start to replay.
                self.flush_checkpoint().await?;
                break;
            }

            let batch = self.poll_event_batch().await?;

            if batch.is_empty() {
                // `poll_event_batch` already waited out `max_poll_wait_ms`, so this is
                // not a spin — but a source that returns empty synchronously would make
                // it one, and `event_batches()` has the same guard for the same reason.
                tokio::task::yield_now().await;
                continue;
            }

            let count = batch.len();
            sink.begin_batch().await.inspect_err(|error| {
                self.record_runtime_error("runtime.run.sink_begin_batch", error);
            })?;
            for event in batch.events() {
                sink.send(event).await.inspect_err(|error| {
                    self.record_runtime_error("runtime.run.sink_send", error);
                    tracing::error!(
                        target: "rustcdc::core::runtime",
                        sink = %sink_name,
                        table = %event.table,
                        offset = %event.source.offset,
                        error = %error.report(),
                        "sink rejected an event; the batch is not acknowledged and will be \
                         redelivered",
                    );
                })?;
            }

            // Durable at the sink *before* the checkpoint moves; the other order loses data.
            sink.flush().await.inspect_err(|error| {
                self.record_runtime_error("runtime.run.sink_flush", error);
                tracing::error!(
                    target: "rustcdc::core::runtime",
                    sink = %sink_name,
                    events = count,
                    error = %error.report(),
                    "sink flush failed; the batch is not acknowledged and will be redelivered",
                );
            })?;

            sink.end_batch();
            self.commit_ack(batch.ack_mode()).await?;
            delivered = delivered.saturating_add(count as u64);
        }

        Ok(delivered)
    }

    /// Stop the runtime.
    ///
    /// This is safe-by-default and will fail if there are uncommitted in-memory
    /// events. Callers must acknowledge deliveries first, or use `force_stop()`
    /// to explicitly drain pending events.
    pub async fn stop(&mut self) -> Result<Vec<Event>> {
        match self.state {
            RuntimeState::Idle | RuntimeState::Stopped => {
                self.state = RuntimeState::Stopped;
                return Ok(Vec::new());
            }
            RuntimeState::Stopping => {
                let error = Error::StateError("runtime already stopping".into());
                self.record_runtime_error("runtime.stop.state", &error);
                return Err(error);
            }
            RuntimeState::Running => {}
        }

        let pending_events = self
            .commit_barrier
            .pending_count()
            .saturating_add(self.injected_events.len())
            .saturating_add(self.pending_source_events.len());
        if pending_events > 0 {
            let error = Error::StateError(format!(
                "runtime has {pending_events} uncommitted events; commit acknowledgements before stop or call force_stop()"
            ));
            self.record_runtime_error("runtime.stop.uncommitted", &error);
            return Err(error);
        }

        // Acknowledged under a checkpoint interval but not yet written: owed before the
        // source is closed. A failure leaves the runtime running, so `stop` can be retried.
        self.flush_checkpoint().await?;

        self.state = RuntimeState::Stopping;
        self.delivered_not_committed = 0;
        self.pending_delivery = None;
        self.source.close().await;

        self.snapshot = None;
        self.stream = None;
        self.awaiting_external_commit = None;
        self.started_at_ms = None;
        self.last_source_event_ts_ms = None;
        self.observability()
            .tracer
            .trace_checkpoint_barrier("stopped");
        self.state = RuntimeState::Stopped;

        if let Some(mutex) = self.registered_sink.take() {
            let mut sink = mutex
                .into_inner()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let result = if let Some(timeout_ms) = self.config.options.sink_close_timeout_ms {
                sink.close_with_timeout(timeout_ms).await
            } else {
                sink.close().await
            };
            if let Err(ref e) = result {
                self.observability()
                    .metrics
                    .record_error(e, "runtime.stop.sink_close");
            }
            result?;
        }

        Ok(Vec::new())
    }

    /// Force stop the runtime and drain all pending in-memory events.
    ///
    /// This is intended for emergency shutdown paths where replay/duplication
    /// handling is delegated to the embedder.
    pub async fn force_stop(&mut self) -> Result<Vec<Event>> {
        match self.state {
            RuntimeState::Idle | RuntimeState::Stopped => {
                self.state = RuntimeState::Stopped;
                return Ok(Vec::new());
            }
            RuntimeState::Stopping => {
                let error = Error::StateError("runtime already stopping".into());
                self.record_runtime_error("runtime.force_stop.state", &error);
                return Err(error);
            }
            RuntimeState::Running => {}
        }

        // The acknowledged events are not the uncommitted ones this discards; their
        // position is still owed. Best effort: a forced stop must not be refused.
        if let Err(error) = self.flush_checkpoint().await {
            tracing::warn!(
                target: "rustcdc::core::runtime",
                error = %error.report(),
                "force_stop could not write the deferred checkpoint; a restart replays what \
                 was acknowledged since the last write",
            );
        }
        self.state = RuntimeState::Stopping;
        // Drained in **delivery order**, which is the order `poll_event_batch` would have
        // produced them in: the in-flight delivery first, then what is buffered behind
        // it, then what has been read from the source but not cut into a batch, and the
        // injected queue last — `poll_event_batch` only reaches it once the source queues
        // are empty. Returning them in any other order hands the embedder a stream it
        // cannot apply, which for CDC means the older value of a row landing last.
        let mut drained: Vec<Event> = Vec::new();
        if let Some(pending) = self.pending_delivery.take() {
            // Only re-drain events that were not yet committed.
            drained.extend(pending.events[pending.committed_prefix..].iter().cloned());
        }
        drained.extend(self.buffered_events.drain(..));
        drained.extend(self.pending_source_events.drain(..));
        drained.extend(std::mem::take(&mut self.injected_events));
        self.commit_barrier.clear_pending();
        let drained_event_count = drained.len();
        for event in &drained {
            self.observability()
                .tracer
                .trace_event_end(&Self::event_trace_id(event), "force_stopped");
        }
        tracing::warn!(
            target: "rustcdc::core::runtime",
            shutdown_mode = "forced",
            drained_events = drained_event_count,
            "force_stop called; uncommitted events discarded — embedder must handle replay/deduplication"
        );
        self.delivered_not_committed = 0;
        self.source.close().await;

        self.snapshot = None;
        self.stream = None;
        self.awaiting_external_commit = None;
        self.started_at_ms = None;
        self.last_source_event_ts_ms = None;
        self.observability()
            .tracer
            .trace_checkpoint_barrier("stopped");
        self.state = RuntimeState::Stopped;

        if let Some(mutex) = self.registered_sink.take() {
            let mut sink = mutex
                .into_inner()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let result = if let Some(timeout_ms) = self.config.options.sink_close_timeout_ms {
                sink.close_with_timeout(timeout_ms).await
            } else {
                sink.close().await
            };
            if let Err(ref e) = result {
                self.observability()
                    .metrics
                    .record_error(e, "runtime.force_stop.sink_close");
            }
            result?;
        }

        Ok(drained)
    }

    /// Drain buffered in-flight events, acknowledge them, then stop the runtime cleanly.
    ///
    /// This is a convenience shortcut for the common shutdown pattern:
    ///
    /// ```ignore
    /// while let Ok(batch) = runtime.poll_event_batch().await {
    ///     if batch.is_empty() { break; }
    ///     runtime.commit_ack(batch.ack_mode()).await?;
    /// }
    /// runtime.stop().await?;
    /// ```
    ///
    /// # Termination semantics
    ///
    /// `drain_and_stop` terminates on the **first empty batch** returned by
    /// `poll_event_batch()`. For a finite source (e.g. a snapshot or a mock),
    /// this drains all buffered events. For a **continuous live-replication
    /// stream**, the source will appear empty as soon as the internal buffer
    /// drains — which may happen quickly even while the upstream database is
    /// still producing writes. In that case `drain_and_stop` stops after the
    /// current buffer is consumed, not after the stream is logically
    /// exhausted.
    ///
    /// For continuous streams, prefer calling [`CdcRuntime::stop()`] after your consumer
    /// loop signals shutdown, or use [`CdcRuntime::force_stop()`] if you need an
    /// unconditional immediate halt.
    ///
    /// Returns the drained events, in delivery order, after committing them.
    ///
    /// # You must consume the returned events
    ///
    /// `drain_and_stop` acknowledges each batch it polls, which advances the durable
    /// checkpoint (and, for connectors that support it, the source-side confirmation
    /// such as the PostgreSQL replication slot) **past** those events. They will not
    /// be replayed on restart. Returning them is therefore the only way they reach a
    /// consumer — dropping the returned `Vec` is unrecoverable data loss.
    ///
    /// If you do not intend to process the drained events, call
    /// [`CdcRuntime::stop()`] instead, which refuses to stop while events are
    /// uncommitted, or [`CdcRuntime::force_stop()`], which discards them explicitly.
    #[must_use = "drain_and_stop commits the returned events; dropping them loses data permanently"]
    pub async fn drain_and_stop(&mut self) -> Result<Vec<Event>> {
        let mut drained: Vec<Event> = Vec::new();
        loop {
            let batch = self.poll_event_batch().await?;
            if batch.is_empty() {
                break;
            }
            let ack = batch.ack_mode();
            drained.extend(batch.into_events());
            self.commit_ack(ack).await?;
        }
        self.stop().await?;
        Ok(drained)
    }
}
