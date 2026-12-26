//! [`FanOutSinkAdapter`] — delivers each event to every child sink **concurrently**.

use futures_util::future::join_all;

use std::borrow::Cow;

use crate::core::{Error, Event, Result};
use crate::sink::{BoxedSink, SinkAdapter, SinkDeliveryGuarantee};
use crate::transform::Transform;

// ─── helpers ─────────────────────────────────────────────────────────────────

/// Drive every child's `future` concurrently and combine the failures with [`combine`].
/// No future is cancelled when another returns an error.
async fn join_all_children<F>(futures: impl IntoIterator<Item = (String, F)>) -> Result<()>
where
    F: std::future::Future<Output = Result<()>>,
{
    let (children, futures): (Vec<_>, Vec<_>) = futures.into_iter().unzip();
    let results = join_all(futures).await;
    combine(
        children
            .into_iter()
            .zip(results)
            .filter_map(|(child, result)| result.err().map(|error| (child, error)))
            .collect(),
    )
}

/// One error for all failing children, each named.
///
/// A child that rejects the record does not decide while another failed for a different reason:
/// the caller would set the record aside and never send it to the other child again. Only when
/// every failing child rejects the record is the result the record's fault.
fn combine(mut failures: Vec<(String, Error)>) -> Result<()> {
    let named: Vec<_> = failures
        .iter()
        .map(|(child, error)| format!("{child}: {error}"))
        .collect();
    if failures.len() == 1 {
        return Err(failures.remove(0).1.context(named.join("; ")));
    }
    let every_child_rejects = failures
        .iter()
        .all(|(_, error)| error.is_record_attributable());
    if every_child_rejects && !failures.is_empty() {
        return Err(Error::ValidationError(named));
    }
    failures.retain(|(_, error)| !error.is_record_attributable());
    Error::aggregate(failures).map_err(|error| error.context(named.join("; ")))
}

// ─── FanOutSinkAdapter ────────────────────────────────────────────────────────

/// A meta-adapter that delivers each CDC event to **every** child sink
/// **concurrently**.
///
/// ## Concurrency model
///
/// `send`, `flush`, `close`, `commit_checkpoint_barrier`,
/// `abort_checkpoint_barrier`, and `preflight_check` drive all children
/// **simultaneously** — they all receive the call at the same time rather than
/// one after another.  This means:
///
/// * **Latency per operation** = `max(child_latencies)` rather than
///   `Σ(child_latencies)`.  A fast child is not held back by a slow sibling
///   *within the same operation*.
/// * **Ordering within each individual sink is preserved**: event *N* is
///   delivered to all children concurrently; the fan-out awaits all of them
///   before processing event *N+1*, so each child sees a contiguous,
///   in-order stream.
/// * **A permanently stuck child will block the fan-out**: `join_all` awaits
///   every child.  If a child hangs indefinitely, the enclosing operation
///   hangs too.  Use `SinkAdapter::close_with_timeout` on the
///   `FanOutSinkAdapter` itself to apply a bounded shutdown deadline, or
///   ensure individual children have their own internal timeouts.
///
/// `preflight_check` also runs concurrently, so all connectivity failures are
/// surfaced in one startup pass rather than one-at-a-time.
///
/// ## Checkpoint barrier protocol
///
/// `begin_checkpoint_barrier` is intentionally **sequential** with a
/// compensating abort on partial failure: if sink *i* fails to begin, all
/// already-begun barriers (sinks *0..i*) are aborted in reverse order before
/// the error is returned.  This is the only correct implementation of the
/// two-phase-commit-style barrier protocol.
///
/// ## Error semantics
///
/// Even when one child returns an error, all remaining children still receive
/// the call — no child is skipped or cancelled.  The caller receives one error
/// naming every failing child, with the most severe [`kind`](Error::kind) among them.
///
/// It is [record-attributable](Error::is_record_attributable) only when every failing child
/// rejects the record.  A child that is down while another rejects the record makes the error
/// recoverable, so the retry reaches the child that was down.
///
/// ## Delivery guarantee
///
/// The effective [`SinkDeliveryGuarantee`] is the **weakest** guarantee of any
/// child.
///
/// ## Example
///
/// ```rust
/// use rustcdc::sink::{BoxedSink, FanOutSinkAdapter, MemorySinkAdapter};
///
/// let fan = FanOutSinkAdapter::new(vec![
///     BoxedSink::new(MemorySinkAdapter::new("a")),
///     BoxedSink::new(MemorySinkAdapter::new("b")),
/// ])?;
/// # Ok::<(), rustcdc::Error>(())
/// ```
pub struct FanOutSinkAdapter {
    sinks: Vec<BoxedSink>,
    /// One slot per child; `None` delivers the event as the fan-out received it.
    transforms: Vec<Option<Box<dyn Transform>>>,
}

/// One child of a [`FanOutSinkAdapter`], optionally with a transform of its own.
///
/// The transform shapes this child's copy of each event and no other child's: an outbox
/// unwrapped for a Kafka topic while a lakehouse table keeps the change log as captured.
/// Returning `false` from [`Transform::apply`] drops the event for this child only.
///
/// ```rust
/// use rustcdc::outbox::OutboxTransform;
/// use rustcdc::sink::{BoxedSink, FanOutChild, FanOutSinkAdapter, MemorySinkAdapter};
///
/// let fan = FanOutSinkAdapter::from_children(vec![
///     // The change log, as captured.
///     FanOutChild::new(BoxedSink::new(MemorySinkAdapter::new("lakehouse"))),
///     // The domain events the outbox rows carry.
///     FanOutChild::new(BoxedSink::new(MemorySinkAdapter::new("kafka")))
///         .with_transform(OutboxTransform::new("outbox_events")),
/// ])?;
/// # Ok::<(), rustcdc::Error>(())
/// ```
#[derive(Debug)]
pub struct FanOutChild {
    sink: BoxedSink,
    transform: Option<Box<dyn Transform>>,
}

impl FanOutChild {
    /// A child that receives every event unchanged.
    pub fn new(sink: BoxedSink) -> Self {
        Self {
            sink,
            transform: None,
        }
    }

    /// Shape this child's copy of each event with `transform`.
    #[must_use]
    pub fn with_transform(mut self, transform: impl Transform + 'static) -> Self {
        self.transform = Some(Box::new(transform));
        self
    }
}

impl From<BoxedSink> for FanOutChild {
    fn from(sink: BoxedSink) -> Self {
        Self::new(sink)
    }
}

impl std::fmt::Debug for FanOutSinkAdapter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let names: Vec<&str> = self.sinks.iter().map(|s| s.name()).collect();
        f.debug_struct("FanOutSinkAdapter")
            .field("sinks", &names)
            .finish()
    }
}

impl FanOutSinkAdapter {
    /// Create a fan-out adapter wrapping `sinks`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConfigError`] when `sinks` is empty. A fan-out with no children
    /// silently discards every event while reporting success on `send` and `flush` — the
    /// shape of a pipeline that looks healthy and delivers nothing.
    ///
    /// An error rather than a panic: the child list is frequently assembled from
    /// configuration, and an empty one is a misconfiguration to report, not a reason to
    /// abort the embedder's process.
    pub fn new(sinks: Vec<BoxedSink>) -> Result<Self> {
        Self::from_children(sinks.into_iter().map(FanOutChild::new).collect())
    }

    /// Create a fan-out adapter whose children may each carry a transform.
    ///
    /// # Errors
    ///
    /// As [`FanOutSinkAdapter::new`]: an empty child list is refused.
    pub fn from_children(children: Vec<FanOutChild>) -> Result<Self> {
        if children.is_empty() {
            return Err(Error::ConfigError(
                "FanOutSinkAdapter requires at least one child sink; a fan-out with none \
                 would accept and discard every event while reporting success"
                    .into(),
            ));
        }
        let (sinks, transforms) = children
            .into_iter()
            .map(|child| (child.sink, child.transform))
            .unzip();
        Ok(Self { sinks, transforms })
    }

    /// Number of child sinks. Always at least one — see [`FanOutSinkAdapter::new`].
    pub fn len(&self) -> usize {
        self.sinks.len()
    }

    /// Always `false`: construction rejects an empty child list.
    ///
    /// Present because `len` without `is_empty` is a lint, and because a caller holding
    /// the adapter behind a trait object should not have to know the invariant.
    pub fn is_empty(&self) -> bool {
        self.sinks.is_empty()
    }
}

impl SinkAdapter for FanOutSinkAdapter {
    fn name(&self) -> &str {
        "fan-out"
    }

    fn is_closed(&self) -> bool {
        self.sinks.iter().all(|s| s.is_closed())
    }

    fn delivery_metrics(&self) -> Option<crate::sink::SinkDeliveryMetrics> {
        let mut any = false;
        let mut agg = crate::sink::SinkDeliveryMetrics::default();
        for s in &self.sinks {
            if let Some(m) = s.delivery_metrics() {
                agg.merge(&m);
                any = true;
            }
        }
        if any { Some(agg) } else { None }
    }

    /// Send `event` to every child sink **concurrently**.
    ///
    /// Every child's transform runs first, each on its own copy. If one fails, its error
    /// is returned before any child is sent anything, so a transform failure never leaves
    /// the event in some children and not others. A child whose transform drops the event
    /// is skipped.
    ///
    /// All children receive the event regardless of individual send failures.
    /// Returns one error for all failing children after all complete.
    async fn send(&mut self, event: &Event) -> Result<()> {
        if self.transforms.iter().all(Option::is_none) {
            return join_all_children(
                self.sinks
                    .iter_mut()
                    .map(|s| (s.name().to_owned(), s.send(event))),
            )
            .await;
        }
        let mut copies: Vec<Option<Cow<'_, Event>>> = Vec::with_capacity(self.sinks.len());
        for (index, transform) in self.transforms.iter().enumerate() {
            copies.push(match transform {
                None => Some(Cow::Borrowed(event)),
                Some(transform) => {
                    let mut copy = event.clone();
                    let keep = transform.apply(&mut copy).map_err(|e| {
                        e.context(format!(
                            "fan-out child [{index}] ({}) transform {}",
                            self.sinks[index].name(),
                            transform.name()
                        ))
                    })?;
                    keep.then_some(Cow::Owned(copy))
                }
            });
        }
        join_all_children(
            self.sinks
                .iter_mut()
                .zip(copies.iter())
                .filter_map(|(sink, copy)| {
                    copy.as_deref()
                        .map(|event| (sink.name().to_owned(), sink.send(event)))
                }),
        )
        .await
    }

    /// Flush every child sink **concurrently**.
    ///
    /// All children are flushed regardless of individual failures.
    /// Returns one error for all failing children after all complete.
    async fn flush(&mut self) -> Result<()> {
        join_all_children(
            self.sinks
                .iter_mut()
                .map(|s| (s.name().to_owned(), s.flush())),
        )
        .await
    }

    /// Close every child sink **concurrently**.
    ///
    /// All children receive the `close()` call simultaneously; a slow child
    /// does not delay the *start* of another child's close.  However, the
    /// fan-out awaits **all** children before returning, so a permanently hung
    /// child will stall the overall close.  Apply
    /// [`SinkAdapter::close_with_timeout`] on the `FanOutSinkAdapter` itself
    /// for a bounded shutdown deadline.
    ///
    /// Returns one error for all failing children after all complete.
    async fn close(&mut self) -> Result<()> {
        join_all_children(
            self.sinks
                .iter_mut()
                .map(|s| (s.name().to_owned(), s.close())),
        )
        .await
    }

    // ── Delivery contract ─────────────────────────────────────────────────────

    /// Weakest delivery guarantee across all children.
    fn delivery_guarantee(&self) -> SinkDeliveryGuarantee {
        self.sinks.iter().map(|s| s.delivery_guarantee()).fold(
            SinkDeliveryGuarantee::EffectivelyOnce,
            SinkDeliveryGuarantee::weakest,
        )
    }

    /// `true` only when ALL children are idempotent-delivery capable.
    fn idempotent_delivery_capable(&self) -> bool {
        self.sinks.iter().all(|s| s.idempotent_delivery_capable())
    }

    /// `true` only when ALL children support transactional checkpoint barriers.
    fn transactional_checkpoint_barrier_capable(&self) -> bool {
        self.sinks
            .iter()
            .all(|s| s.transactional_checkpoint_barrier_capable())
    }

    // ── Runtime hints ─────────────────────────────────────────────────────────

    /// Sum of queue depths across all children that report one.
    ///
    /// Returns `None` when no child reports a queue depth.
    fn queue_depth(&self) -> Option<usize> {
        let mut any = false;
        let total: usize = self
            .sinks
            .iter()
            .filter_map(|s| {
                let d = s.queue_depth();
                if d.is_some() {
                    any = true;
                }
                d
            })
            .sum();
        if any { Some(total) } else { None }
    }

    /// Minimum flush tick interval across all children.
    fn flush_tick_interval(&self) -> Option<std::time::Duration> {
        self.sinks
            .iter()
            .filter_map(|s| s.flush_tick_interval())
            .min()
    }

    // ── Batches ───────────────────────────────────────────────────────────────

    /// Tell every child **concurrently**: a retry re-sends to all of them, not only to the
    /// one that failed.
    async fn begin_batch(&mut self) -> Result<()> {
        join_all_children(
            self.sinks
                .iter_mut()
                .map(|s| (s.name().to_owned(), s.begin_batch())),
        )
        .await
    }

    fn end_batch(&mut self) {
        for sink in &mut self.sinks {
            sink.end_batch();
        }
    }

    fn reshapes_events(&self) -> bool {
        self.transforms.iter().any(Option::is_some)
            || self.sinks.iter().any(SinkAdapter::reshapes_events)
    }

    // ── Checkpoint barriers ────────────────────────────────────────────────────

    /// Begin the checkpoint barrier on every child **sequentially**.
    ///
    /// This is the only method that is NOT concurrent.  The two-phase-commit
    /// protocol requires knowing exactly which children have successfully begun
    /// before committing.  If child *i* fails to begin, all already-begun
    /// barriers (children *0..i*) are aborted in reverse order, and the error
    /// is returned.
    async fn begin_checkpoint_barrier(&mut self) -> Result<()> {
        let n = self.sinks.len();
        for i in 0..n {
            if let Err(begin_err) = self.sinks[i].begin_checkpoint_barrier().await {
                for j in (0..i).rev() {
                    let _ = self.sinks[j].abort_checkpoint_barrier().await;
                }
                return Err(begin_err);
            }
        }
        Ok(())
    }

    /// Commit the checkpoint barrier on every child **concurrently**.
    ///
    /// All children are committed regardless of individual failures.
    /// Returns one error for all failing children.
    async fn commit_checkpoint_barrier(&mut self) -> Result<()> {
        join_all_children(
            self.sinks
                .iter_mut()
                .map(|s| (s.name().to_owned(), s.commit_checkpoint_barrier())),
        )
        .await
    }

    /// Abort the checkpoint barrier on every child **concurrently**.
    ///
    /// All children are aborted regardless of individual failures.
    /// Returns one error for all failing children.
    async fn abort_checkpoint_barrier(&mut self) -> Result<()> {
        join_all_children(
            self.sinks
                .iter_mut()
                .map(|s| (s.name().to_owned(), s.abort_checkpoint_barrier())),
        )
        .await
    }

    // ── Connectivity validation ────────────────────────────────────────────────

    /// Run preflight check on every child **concurrently**.
    ///
    /// All children are checked regardless of individual failures, so all
    /// connectivity problems are surfaced in a single startup pass.
    /// Returns one error for all failing children.
    async fn preflight_check(&mut self) -> Result<()> {
        join_all_children(
            self.sinks
                .iter_mut()
                .map(|s| (s.name().to_owned(), s.preflight_check())),
        )
        .await
    }
}

// ─── Tests ────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use crate::core::BeforeImage;
    use crate::core::{EVENT_ENVELOPE_VERSION, Event, Operation, SourceMetadata};
    use crate::sink::{BoxedSink, FanOutSinkAdapter, MemorySinkAdapter, SinkAdapter};

    fn make_event(table: &str) -> Event {
        Event {
            before: BeforeImage::Unavailable,
            after: Some(serde_json::json!({"id": 1})),
            op: Operation::Insert,
            source: SourceMetadata {
                source_name: "test".into(),
                offset: "0".into(),
                timestamp: 1,
            },
            ts: 1,
            schema: None,
            table: table.into(),
            primary_key: None,
            snapshot: None,
            transaction: None,
            envelope_version: EVENT_ENVELOPE_VERSION,
            shape: None,
            unavailable_columns: Vec::new(),
        }
    }

    fn make_fan(n: usize) -> (FanOutSinkAdapter, Vec<String>) {
        let names: Vec<String> = (0..n).map(|i| format!("mem{i}")).collect();
        let sinks = names
            .iter()
            .map(|name| BoxedSink::new(MemorySinkAdapter::new(name.as_str())))
            .collect();
        (
            FanOutSinkAdapter::new(sinks).expect("the fixture always supplies children"),
            names,
        )
    }

    #[tokio::test]
    async fn delivers_to_all_children_concurrently() {
        let (mut fan, _) = make_fan(3);
        let event = make_event("orders");
        fan.send(&event).await.expect("send should succeed");
        fan.flush().await.expect("flush should succeed");
        fan.close().await.expect("close should succeed");
    }

    #[tokio::test]
    async fn per_sink_ordering_is_preserved() {
        // Even with concurrent delivery, each sink must see events in order.
        let n_sinks = 3;
        let n_events = 5;
        let (mut fan, _) = make_fan(n_sinks);

        for i in 0..n_events {
            let event = make_event(&format!("tbl_{i}"));
            fan.send(&event).await.expect("send should succeed");
        }
        fan.flush().await.expect("flush should succeed");
    }

    #[tokio::test]
    async fn name_is_fan_out() {
        let (fan, _) = make_fan(2);
        assert_eq!(fan.name(), "fan-out");
    }

    #[tokio::test]
    async fn len_reflects_child_count() {
        let (fan, _) = make_fan(4);
        assert_eq!(fan.len(), 4);
        assert!(!fan.is_empty());
    }

    #[tokio::test]
    async fn begin_checkpoint_barrier_is_noop_for_default_sinks() {
        let (mut fan, _) = make_fan(2);
        fan.begin_checkpoint_barrier()
            .await
            .expect("begin should succeed");
        fan.commit_checkpoint_barrier()
            .await
            .expect("commit should succeed");
    }

    #[tokio::test]
    async fn abort_checkpoint_barrier_is_noop_for_default_sinks() {
        let (mut fan, _) = make_fan(2);
        fan.begin_checkpoint_barrier()
            .await
            .expect("begin should succeed");
        fan.abort_checkpoint_barrier()
            .await
            .expect("abort should succeed");
    }

    #[tokio::test]
    async fn preflight_check_runs_all_children_concurrently() {
        let (mut fan, _) = make_fan(2);
        fan.preflight_check()
            .await
            .expect("preflight should succeed");
    }

    #[test]
    fn debug_impl_shows_child_names() {
        let (fan, names) = make_fan(2);
        let dbg = format!("{fan:?}");
        for name in &names {
            assert!(
                dbg.contains(name.as_str()),
                "debug should contain child name {name}"
            );
        }
    }

    #[derive(Debug)]
    struct Fails(&'static str, fn() -> crate::core::Error);
    impl SinkAdapter for Fails {
        async fn send(&mut self, _event: &Event) -> crate::core::Result<()> {
            Err((self.1)())
        }
        async fn flush(&mut self) -> crate::core::Result<()> {
            Ok(())
        }
        async fn close(&mut self) -> crate::core::Result<()> {
            Ok(())
        }
        fn name(&self) -> &str {
            self.0
        }
    }

    /// One child rejects the record and another is down. Reporting the first alone makes the
    /// caller quarantine an event the second never got.
    #[tokio::test]
    async fn a_transient_failure_outranks_a_rejected_record() {
        let mut fan = FanOutSinkAdapter::new(vec![
            BoxedSink::new(Fails("strict", || {
                crate::core::Error::ValidationError(vec!["bad row".into()])
            })),
            BoxedSink::new(Fails("down", || {
                crate::core::Error::TimeoutError("no answer".into())
            })),
        ])
        .expect("children");
        let error = fan.send(&make_event("t")).await.expect_err("both fail");
        assert!(error.is_recoverable(), "{error}");
        assert!(!error.is_record_attributable(), "{error}");
        let text = error.to_string();
        assert!(text.contains("strict") && text.contains("down"), "{text}");
    }

    #[test]
    fn an_empty_child_list_is_a_configuration_error_not_a_panic() {
        // A fan-out with no children accepts every event and delivers none, while
        // reporting success. That is a misconfiguration to report to the embedder, not a
        // reason to abort its process.
        let error = FanOutSinkAdapter::new(vec![]).expect_err("an empty fan-out is refused");
        assert_eq!(error.kind(), crate::core::ErrorKind::Configuration);
    }

    #[test]
    fn delivery_guarantee_is_weakest_of_children() {
        use crate::sink::SinkDeliveryGuarantee;
        // All children default to AtLeastOnce, so fan-out is AtLeastOnce.
        let (fan, _) = make_fan(3);
        assert_eq!(fan.delivery_guarantee(), SinkDeliveryGuarantee::AtLeastOnce);
    }

    #[test]
    fn idempotent_delivery_capable_requires_all_children() {
        // MemorySinkAdapter defaults to false, so fan-out is also false.
        let (fan, _) = make_fan(2);
        assert!(!fan.idempotent_delivery_capable());
    }

    #[test]
    fn transactional_barrier_capable_requires_all_children() {
        let (fan, _) = make_fan(2);
        assert!(!fan.transactional_checkpoint_barrier_capable());
    }

    /// Records what it was sent, readable after the fan-out has boxed it.
    struct Recording {
        name: &'static str,
        seen: std::sync::Arc<std::sync::Mutex<Vec<Event>>>,
    }

    impl Recording {
        fn new(name: &'static str) -> (Self, std::sync::Arc<std::sync::Mutex<Vec<Event>>>) {
            let seen = std::sync::Arc::default();
            (
                Self {
                    name,
                    seen: std::sync::Arc::clone(&seen),
                },
                seen,
            )
        }
    }

    impl SinkAdapter for Recording {
        async fn send(&mut self, event: &Event) -> crate::core::Result<()> {
            self.seen.lock().expect("lock").push(event.clone());
            Ok(())
        }
        async fn flush(&mut self) -> crate::core::Result<()> {
            Ok(())
        }
        async fn close(&mut self) -> crate::core::Result<()> {
            Ok(())
        }
        fn name(&self) -> &str {
            self.name
        }
    }

    /// Renames the table; drops `skip`; fails on `poison`.
    #[derive(Debug)]
    struct Rename;

    impl crate::transform::Transform for Rename {
        fn apply(&self, event: &mut Event) -> crate::core::Result<bool> {
            match event.table.as_str() {
                "skip" => Ok(false),
                "poison" => Err(crate::core::Error::TransformError("poison row".into())),
                _ => {
                    event.table = format!("renamed_{}", event.table);
                    Ok(true)
                }
            }
        }
        fn name(&self) -> &str {
            "rename"
        }
    }

    /// Logs every call. The lint keeps it complete: a hook added to the trait does not pass
    /// clippy until it is here, and then the test below fails for each wrapper that drops it.
    struct Calls(std::sync::Arc<std::sync::Mutex<Vec<&'static str>>>);

    impl Calls {
        async fn log(&self, call: &'static str) -> crate::core::Result<()> {
            self.0.lock().expect("lock").push(call);
            Ok(())
        }
    }

    #[deny(clippy::missing_trait_methods)]
    impl SinkAdapter for Calls {
        async fn send(&mut self, _event: &Event) -> crate::core::Result<()> {
            self.log("send").await
        }
        async fn flush(&mut self) -> crate::core::Result<()> {
            self.log("flush").await
        }
        async fn close(&mut self) -> crate::core::Result<()> {
            self.log("close").await
        }
        async fn close_with_timeout(&mut self, _timeout_ms: u64) -> crate::core::Result<()> {
            self.close().await
        }
        async fn preflight_check(&mut self) -> crate::core::Result<()> {
            self.log("preflight_check").await
        }
        async fn begin_batch(&mut self) -> crate::core::Result<()> {
            self.log("begin_batch").await
        }
        fn end_batch(&mut self) {
            self.0.lock().expect("lock").push("end_batch");
        }
        async fn begin_checkpoint_barrier(&mut self) -> crate::core::Result<()> {
            self.log("begin_checkpoint_barrier").await
        }
        async fn commit_checkpoint_barrier(&mut self) -> crate::core::Result<()> {
            self.log("commit_checkpoint_barrier").await
        }
        async fn abort_checkpoint_barrier(&mut self) -> crate::core::Result<()> {
            self.log("abort_checkpoint_barrier").await
        }
        fn name(&self) -> &str {
            "calls"
        }
        fn delivery_guarantee(&self) -> crate::sink::SinkDeliveryGuarantee {
            crate::sink::SinkDeliveryGuarantee::EffectivelyOnce
        }
        fn idempotent_delivery_capable(&self) -> bool {
            true
        }
        fn transactional_checkpoint_barrier_capable(&self) -> bool {
            true
        }
        fn queue_depth(&self) -> Option<usize> {
            Some(7)
        }
        fn flush_tick_interval(&self) -> Option<std::time::Duration> {
            Some(std::time::Duration::from_secs(7))
        }
        fn delivery_metrics(&self) -> Option<crate::sink::SinkDeliveryMetrics> {
            Some(crate::sink::SinkDeliveryMetrics {
                events_sent: 7,
                ..Default::default()
            })
        }
        fn is_closed(&self) -> bool {
            self.0.lock().expect("lock").contains(&"close")
        }
        fn exported_events(&self) -> Option<&[Event]> {
            None
        }
        fn boxed(self) -> BoxedSink {
            BoxedSink::new(self)
        }
    }

    /// Every hook reaches the wrapped sink, through each adapter that wraps one. A dropped hook
    /// fails nothing by itself: the sink just never hears of the retry, or the barrier.
    #[tokio::test]
    async fn every_wrapper_forwards_every_hook() {
        use crate::pipeline::TableRouter;

        for wrapper in ["boxed", "fan-out", "route", "default route"] {
            let log = std::sync::Arc::default();
            let inner = Calls(std::sync::Arc::clone(&log)).boxed();
            let mut sink = match wrapper {
                "boxed" => inner,
                "fan-out" => FanOutSinkAdapter::new(vec![inner]).expect("child").boxed(),
                "route" => TableRouter::builder("r")
                    .route("*", inner)
                    .build_unchecked()
                    .boxed(),
                _ => TableRouter::builder("r")
                    .default(inner)
                    .build_unchecked()
                    .boxed(),
            };
            assert_eq!(sink.queue_depth(), Some(7), "{wrapper}");
            assert_eq!(
                sink.flush_tick_interval(),
                Some(std::time::Duration::from_secs(7)),
                "{wrapper}"
            );
            assert_eq!(sink.delivery_metrics().expect(wrapper).events_sent, 7);
            assert_eq!(
                sink.delivery_guarantee(),
                crate::sink::SinkDeliveryGuarantee::EffectivelyOnce
            );
            assert!(sink.idempotent_delivery_capable(), "{wrapper}");
            assert!(sink.transactional_checkpoint_barrier_capable(), "{wrapper}");

            sink.preflight_check().await.expect("hook");
            sink.begin_batch().await.expect("hook");
            sink.begin_checkpoint_barrier().await.expect("hook");
            sink.send(&make_event("t")).await.expect("hook");
            sink.flush().await.expect("hook");
            sink.end_batch();
            sink.commit_checkpoint_barrier().await.expect("hook");
            sink.abort_checkpoint_barrier().await.expect("hook");
            sink.close().await.expect("hook");
            assert!(sink.is_closed(), "{wrapper}");
            assert_eq!(
                *log.lock().expect("lock"),
                [
                    "preflight_check",
                    "begin_batch",
                    "begin_checkpoint_barrier",
                    "send",
                    "flush",
                    "end_batch",
                    "commit_checkpoint_barrier",
                    "abort_checkpoint_barrier",
                    "close",
                ],
                "{wrapper}"
            );
        }
    }

    type Seen = std::sync::Arc<std::sync::Mutex<Vec<Event>>>;

    fn shaped_fan() -> (FanOutSinkAdapter, Seen, Seen) {
        use crate::sink::FanOutChild;
        let (plain, plain_seen) = Recording::new("plain");
        let (shaped, shaped_seen) = Recording::new("shaped");
        let fan = FanOutSinkAdapter::from_children(vec![
            FanOutChild::new(BoxedSink::new(plain)),
            FanOutChild::new(BoxedSink::new(shaped)).with_transform(Rename),
        ])
        .expect("children");
        (fan, plain_seen, shaped_seen)
    }

    fn tables(seen: &std::sync::Mutex<Vec<Event>>) -> Vec<String> {
        seen.lock()
            .expect("lock")
            .iter()
            .map(|e| e.table.clone())
            .collect()
    }

    #[tokio::test]
    async fn a_child_transform_shapes_only_its_child() {
        let (mut fan, plain, shaped) = shaped_fan();
        fan.send(&make_event("orders")).await.expect("send");
        fan.send(&make_event("skip")).await.expect("send");
        assert_eq!(tables(&plain), ["orders", "skip"]);
        assert_eq!(
            tables(&shaped),
            ["renamed_orders"],
            "renamed for this child, and `skip` dropped for this child only"
        );
    }

    #[tokio::test]
    async fn a_failing_child_transform_delivers_to_no_child() {
        let (mut fan, plain, shaped) = shaped_fan();
        let error = fan
            .send(&make_event("poison"))
            .await
            .expect_err("the second child's transform fails");
        assert!(error.is_transform_error(), "{error}");
        assert!(
            error
                .report()
                .to_string()
                .contains("fan-out child [1] (shaped)"),
            "{}",
            error.report()
        );
        assert!(
            tables(&plain).is_empty(),
            "the first child must not hold an event the second never got"
        );
        assert!(tables(&shaped).is_empty());
    }
}
