+++
title = "Sink adapter SDK"
description = "Write a custom rustcdc sink: the SinkAdapter trait's required and optional methods, the conformance suite, fan-out, routing and the barrier hooks."
weight = 60
+++

A custom rustcdc sink is a type that implements `SinkAdapter`: four required methods — `send`,
`flush`, `close`, `name` — plus optional capability hooks, checked with the conformance suite in
`rustcdc::testkit`. The runtime owns ordering and acknowledgement; the sink owns delivery.

## What does the `SinkAdapter` trait require?

`SinkAdapter` uses native `async fn` in traits; implementations write plain `async fn` methods,
no `#[async_trait]`.

Required methods:
- `send(&mut self, event: &Event) -> Result<()>`: accept one canonical event.
- `flush(&mut self) -> Result<()>`: durably flush buffered sends.
- `close(&mut self) -> Result<()>`: graceful shutdown.
- `name(&self) -> &str`: stable adapter identifier.

Optional capability methods (all default to no-op / `false`):
- `delivery_guarantee() -> SinkDeliveryGuarantee`: advertise `AtLeastOnce`, `AtLeastOnceIdempotent`, or `EffectivelyOnce`.
- `idempotent_delivery_capable() -> bool`: whether retrying the same event is idempotent.
- `transactional_checkpoint_barrier_capable() -> bool`: whether the adapter implements the full barrier protocol.
- `queue_depth() -> Option<usize>`: current in-memory buffer depth for back-pressure observation.
- `flush_tick_interval() -> Option<Duration>`: hint for periodic time-based flushing.
- `begin_checkpoint_barrier / commit_checkpoint_barrier / abort_checkpoint_barrier`: two-phase-commit-style barrier protocol for effectively-once delivery.
- `preflight_check()`: connectivity validation called once at startup.
- `close_with_timeout(ms)`: pre-built graceful close with timeout (no override needed).
- `exported_events() -> Option<&[Event]>`: for in-memory/test adapters; enables conformance assertions.
- `delivery_metrics() -> Option<SinkDeliveryMetrics>`: snapshot of delivery counters (`events_sent`, `events_errored`, `events_retried`, `last_delivered_offset`) for admin endpoints and Prometheus scrapers. `SinkDeliveryMetrics::merge()` is provided for composed sinks.
- `is_closed() -> bool`: closed-state hook used by conformance suite; defaults to `false`.

Behavioral expectations:
- Preserve event ordering per `send` call sequence.
- Return structured errors instead of panicking.
- Treat `flush` as a durability boundary.
- Reject sends after `close` with a state error.

## How do I implement a sink?

1. Implement a concrete sink type that stores connection/client state.
2. Implement `SinkAdapter` on that type (only `send`, `flush`, `close`, `name` are required).
3. Ensure idempotent `close` behavior.
4. Redact credentials from logs and debug output.
5. Surface recoverable versus unrecoverable errors using `rustcdc::Error` variants.
6. Override `delivery_guarantee` if your sink can offer stronger-than-default guarantees.
7. Override `delivery_metrics` to expose per-sink counters to admin/observability endpoints.
8. Use `your_sink.boxed()` (or `BoxedSink::new(your_sink)`) when you need type-erased storage or `FanOutSinkAdapter` / `TableRouter<BoxedSink>` composition.

Recommended pattern:
- `send`: enqueue and optionally batch.
- `flush`: commit batch to external sink.
- `close`: call `flush`, then release resources.

## How do I verify a sink against the conformance suite?

Use `AdapterGoldenFixture`, `BasicAdapterConformance`, and `AdapterConformanceSuite` from `testkit`:

- `single_event`: validates basic acceptance path.
- `batch_send`: validates batch handling and flush behavior.
- `ordering`: validates stable send order.
- `crash_recovery`: validates close semantics after sends.

Minimum validation loop:
1. Build fixture sequences with `AdapterGoldenFixture::{single_event,batch,ordering,crash_recovery}`.
2. Run `AdapterConformanceSuite::run_all()` against your adapter and fixture.
3. Assert all returned `TestResult` values are `passed = true`.
4. Add adapter-specific fault tests (network loss, sink timeout, partial flush failure).

Quick smoke harness:

```rust
use rustcdc::testkit::{AdapterConformanceSuite, AdapterGoldenFixture};
use rustcdc::{Event, MemorySinkAdapter, Operation, SourceMetadata};
use serde_json::json;

async fn validate_adapter() -> rustcdc::Result<()> {
    // The builder, not a struct literal: a literal breaks whenever the envelope gains a field.
    let fixture = AdapterGoldenFixture::single_event(
        Event::builder("items", Operation::Insert)
            .after(json!({"id": 1}))
            .source(SourceMetadata::new("test", "1", 1))
            .ts(1)
            .schema("public")
            .primary_key(["id"])
            .build(),
    );
    let suite = AdapterConformanceSuite::new();
    let mut adapter = MemorySinkAdapter::default();

    let results = suite.run_all(&mut adapter, &fixture).await?;
    assert!(results.iter().all(|result| result.passed));
    Ok(())
}
```

## How do I fan out to or route between several sinks?

Type-erase a sink with `boxed()`, then compose:

```rust,no_run
use rustcdc::sink::{BoxedSink, FanOutSinkAdapter, MemorySinkAdapter, SinkAdapter};
use rustcdc::pipeline::HeterogeneousTableRouter;

// Type-erase any SinkAdapter (two equivalent spellings):
let boxed: BoxedSink = MemorySinkAdapter::new("mem").boxed();
let boxed2: BoxedSink = BoxedSink::new(MemorySinkAdapter::new("mem2"));

// Fan out to multiple sinks concurrently:
// An empty child list is refused: a fan-out with no children accepts every event,
// delivers none, and reports success.
let fan = FanOutSinkAdapter::new(vec![
    MemorySinkAdapter::new("a").boxed(),
    MemorySinkAdapter::new("b").boxed(),
])
.expect("at least one child");
// fan.send(event) drives all children concurrently; latency = max(children)

// Route events by table name to heterogeneous sinks:
let router = HeterogeneousTableRouter::builder("demo")
    .route("public.orders", MemorySinkAdapter::new("orders").boxed())
    .route("public.audit", MemorySinkAdapter::new("audit").boxed())
    .default(MemorySinkAdapter::new("fallback").boxed())
    .build()
    .expect("valid patterns");
```

## Notes

- The four required methods (`send`, `flush`, `close`, `name`) are the minimum viable implementation.
- All optional capability methods have no-op defaults; override only what your sink actually supports.
- Retry policies and delivery semantics are the responsibility of the embedding application.
- `MemorySinkAdapter` is exported from the crate root for convenience in tests.

## How does the `EffectivelyOnce` barrier protocol work?

`SinkDeliveryGuarantee::EffectivelyOnce` is the strongest guarantee a sink can advertise. It
requires the sink to take part in a **two-phase checkpoint barrier**, so the checkpoint and the
sink's transactional target (a database, a Kafka topic with transactions) advance together.

The sink commits first, then the checkpoint: the checkpoint never passes an event the sink has
not committed.

> **Limit.** The two commits are not atomic. A crash after `commit_checkpoint_barrier` and before
> `commit_ack` replays the batch on restart. Effectively-once holds only if the sink records the
> source position in its own transaction and skips what it already committed, as the Kafka and
> Iceberg sinks do. Without that, the guarantee is at-least-once.

### Responsibility split

> **Important:** The runtime never calls `begin_checkpoint_barrier`, `commit_checkpoint_barrier`
> or `abort_checkpoint_barrier`. They are hooks the **embedder** drives around `commit_ack`.

The **embedder** is responsible for:
- Calling `sink.begin_checkpoint_barrier()` before the batch's first `send()`.
- Calling `sink.commit_checkpoint_barrier()` after the last `send()`, and `runtime.commit_ack(...)`
  only after it succeeds.
- Calling `sink.abort_checkpoint_barrier()` on any error before the sink commits.

The **sink** is responsible for:
- Opening a transaction (or writing to a transactional staging area) on `begin_checkpoint_barrier`.
- Making all `send()` calls part of that transaction during the window.
- Committing the transaction, with the batch's source position in it, on `commit_checkpoint_barrier`.
- Rolling back on `abort_checkpoint_barrier`.

### Minimal implementation skeleton

```rust,no_run
use rustcdc::sink::{SinkAdapter, SinkDeliveryGuarantee};
use rustcdc::{Event, Result};

/// A sink that writes to a transactional target and participates in the
/// checkpoint barrier protocol to provide EffectivelyOnce delivery.
pub struct TransactionalSink {
    name: String,
    pending: Vec<Event>,
    in_barrier: bool,
    closed: bool,
}

impl TransactionalSink {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            pending: Vec::new(),
            in_barrier: false,
            closed: false,
        }
    }

    async fn begin_transaction(&mut self) -> Result<()> {
        // Open a database transaction, Kafka transaction, etc.
        self.in_barrier = true;
        Ok(())
    }

    async fn commit_transaction(&mut self) -> Result<()> {
        // Commit all pending events atomically with the checkpoint.
        self.pending.clear();
        self.in_barrier = false;
        Ok(())
    }

    async fn rollback_transaction(&mut self) -> Result<()> {
        self.pending.clear();
        self.in_barrier = false;
        Ok(())
    }
}

impl SinkAdapter for TransactionalSink {
    async fn send(&mut self, event: &Event) -> Result<()> {
        // Buffer into the open transaction.
        self.pending.push(event.clone());
        Ok(())
    }

    async fn flush(&mut self) -> Result<()> {
        // Flush pending events within the current transaction (no commit yet).
        Ok(())
    }

    async fn close(&mut self) -> Result<()> {
        if self.in_barrier {
            self.rollback_transaction().await?;
        }
        self.closed = true;
        Ok(())
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn delivery_guarantee(&self) -> SinkDeliveryGuarantee {
        SinkDeliveryGuarantee::EffectivelyOnce
    }

    fn transactional_checkpoint_barrier_capable(&self) -> bool {
        true
    }

    fn is_closed(&self) -> bool {
        self.closed
    }

    async fn begin_checkpoint_barrier(&mut self) -> Result<()> {
        self.begin_transaction().await
    }

    async fn commit_checkpoint_barrier(&mut self) -> Result<()> {
        self.commit_transaction().await
    }

    async fn abort_checkpoint_barrier(&mut self) -> Result<()> {
        self.rollback_transaction().await
    }
}
```

### Embedder-side barrier orchestration

```rust,no_run
# use rustcdc::{CdcRuntime, sink::SinkAdapter};
async fn run(mut runtime: CdcRuntime, mut sink: impl SinkAdapter) -> rustcdc::Result<()> {
    loop {
        let batch = runtime.poll_event_batch().await?;
        if batch.is_empty() {
            break;
        }
        sink.begin_checkpoint_barrier().await?;
        let sent = async {
            for event in batch.events() {
                sink.send(event).await?;
            }
            sink.commit_checkpoint_barrier().await
        }
        .await;
        if let Err(error) = sent {
            sink.abort_checkpoint_barrier().await?;
            return Err(error);
        }
        // Only now may the checkpoint pass these events.
        runtime.commit_ack(batch.ack_mode()).await?;
    }
    sink.close().await?;
    Ok(())
}
```
