+++
title = "Sink adapter SDK"
description = "Write a custom rustcdc sink in Rust: the four SinkAdapter methods, retries, the conformance suite, fan-out, table routing and effectively-once delivery."
weight = 60
+++

A custom rustcdc sink is a type that implements `SinkAdapter`: four required methods, plus optional
ones for what your destination can do. Register it with `CdcRuntime::register_sink`, or call it from
[your own loop](@/docs/embedding.md#4-poll-apply-acknowledge). The library ships `StdoutSink`,
`FileJsonlSink`, `FanOutSinkAdapter` and `MemorySinkAdapter` (for tests).

## What does the `SinkAdapter` trait require?

Write plain `async fn` methods; the trait needs no `#[async_trait]`.

| Required method | Contract |
|---|---|
| `send(&mut self, event: &Event) -> Result<()>` | Accept one event, in order. May buffer |
| `flush(&mut self) -> Result<()>` | Return only once everything sent is durable. The checkpoint moves after it |
| `close(&mut self) -> Result<()>` | Release resources. May be called twice; a later `send` must fail |
| `name(&self) -> &str` | A stable name |

Return an error, never panic. Use an error whose `kind()` is `Transient` for what a retry can fix.

| Optional method | Called by | Purpose |
|---|---|---|
| `begin_batch`, `end_batch` | Runtime and server | Bounds of a delivery attempt; see [retries](#how-does-a-sink-hear-about-a-retry) |
| `delivery_guarantee`, `idempotent_delivery_capable`, `transactional_checkpoint_barrier_capable` | You | What the sink promises. Default: at least once |
| `delivery_metrics` | You | Counters for your metrics endpoint |
| `begin_checkpoint_barrier`, `commit_…`, `abort_…` | Your loop | [Effectively-once](#how-does-the-effectivelyonce-barrier-protocol-work) |
| `preflight_check`, `flush_tick_interval`, `queue_depth` | The server only | Connectivity check at startup, timed flushes, buffer depth |
| `is_closed`, `exported_events` | Conformance suite | Lets the suite check close and order |

`CdcRuntime` does not call `preflight_check`: call it yourself before `register_sink`.
`close_with_timeout(ms)` is provided.

## How does a sink hear about a retry?

By a second `begin_batch` without an `end_batch` in between: the same events are sent again from the
first one. An attempt is `begin_batch`, then `send` and `flush`, then `end_batch` once everything is
flushed. A healthy sink gets the repeat too when another sink of the pipeline failed.

A sink that keeps state between calls must then:

- discard what it still buffers;
- treat a commit whose answer it did not see as unknown, and ask the destination;
- restart any count it keeps per batch.

A sink that wraps others forwards both calls. `CdcRuntime::run_to_completion` makes them; if you poll
yourself and retry a batch in place, make them too.

## How do I verify a sink against the conformance suite?

Run `AdapterConformanceSuite::run_all` from `rustcdc::testkit`. It needs the `test-harnesses` feature,
which belongs in `[dev-dependencies]`:

```rust
use rustcdc::testkit::{AdapterConformanceSuite, AdapterGoldenFixture};
use rustcdc::{Event, MemorySinkAdapter, Operation, SourceMetadata};
use serde_json::json;

async fn validate_adapter() -> rustcdc::Result<()> {
    let fixture = AdapterGoldenFixture::single_event(
        Event::builder("items", Operation::Insert)
            .after(json!({"id": "1"}))
            .source(SourceMetadata::new("test", "1", 1))
            .ts(1)
            .schema("public")
            .primary_key(["id"])
            .build(),
    );
    let mut adapter = MemorySinkAdapter::default();   // your sink here

    AdapterConformanceSuite::new().run_all(&mut adapter, &fixture).await?;
    Ok(())
}
```

It runs four scenarios (one event, a batch, ordering, and close) and returns an error at the first
failure. To pass, override `is_closed` and refuse `send` after `close`. The suite leaves the sink closed.

*Limit:* it does not test network loss, timeouts or a flush that fails half-way. Test those against your
destination.

## How do I fan out to or route between several sinks?

Type-erase each sink with `boxed()`, then compose:

```rust,no_run
use rustcdc::outbox::OutboxTransform;
use rustcdc::pipeline::HeterogeneousTableRouter;
use rustcdc::sink::{FanOutChild, FanOutSinkAdapter, MemorySinkAdapter, SinkAdapter};

# fn example() -> rustcdc::Result<()> {
// Every child gets every event, concurrently.
let fan = FanOutSinkAdapter::from_children(vec![
    FanOutChild::new(MemorySinkAdapter::new("lake").boxed()),
    // This child's copy goes through a transform first.
    FanOutChild::new(MemorySinkAdapter::new("bus").boxed())
        .with_transform(OutboxTransform::new("outbox_events")),
])?;

// The first matching `schema.table` pattern gets the event.
let router = HeterogeneousTableRouter::builder("demo")
    .route("public.orders", MemorySinkAdapter::new("orders").boxed())
    .route("public.audit_*", MemorySinkAdapter::new("audit").boxed())
    .default(MemorySinkAdapter::new("fallback").boxed())
    .build()?;
# let _ = (fan, router);
# Ok(())
# }
```

When some children reject the record and another fails for its own reason, the fan-out reports the
second failure, so the event is retried. Only when every failing child rejects the record does the
error say so. `SinkAdapter::reshapes_events` tells the caller that a child has its own transforms: an
event such a sink refuses can still hold a value the transform removes.

A fan-out without children is refused. Without a default sink, an event that matches no route is an
error, or is discarded with `drop_unrouted(true)`.

## How does the `EffectivelyOnce` barrier protocol work?

The sink commits its transaction first, with the source position in it; then the checkpoint moves. After a
crash between the two, the batch is replayed and the sink skips what its stored position already covers.

> **Limit.** The two commits are not atomic. Without the stored position, delivery is at least once,
> whatever `delivery_guarantee` returns.

**The runtime never calls the barrier methods**, and `run_to_completion` does not use them. Your loop does:

| Call | When | The sink |
|---|---|---|
| `begin_checkpoint_barrier` | Before the first `send` | Opens a transaction |
| `commit_checkpoint_barrier` | After the last `send` | Commits rows and source position together |
| `abort_checkpoint_barrier` | On any error before the commit | Rolls back |
| `CdcRuntime::commit_ack` | Only after the sink's commit succeeded | |

### Minimal implementation skeleton

```rust,no_run
use rustcdc::sink::{SinkAdapter, SinkDeliveryGuarantee};
use rustcdc::{Error, Event, Result};

#[derive(Default)]
pub struct TransactionalSink {
    pending: Vec<Event>,
    closed: bool,
}

impl SinkAdapter for TransactionalSink {
    async fn send(&mut self, event: &Event) -> Result<()> {
        if self.closed {
            return Err(Error::StateError("sink is closed".into()));
        }
        // Skip an event at or before the position the destination has stored.
        self.pending.push(event.clone());
        Ok(())
    }

    async fn flush(&mut self) -> Result<()> {
        // Write `pending` inside the open transaction; do not commit.
        Ok(())
    }

    async fn close(&mut self) -> Result<()> {
        self.abort_checkpoint_barrier().await?;
        self.closed = true;
        Ok(())
    }

    fn name(&self) -> &str {
        "transactional"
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
        // BEGIN
        Ok(())
    }

    async fn commit_checkpoint_barrier(&mut self) -> Result<()> {
        // Write the rows and the last event's source position, then COMMIT.
        self.pending.clear();
        Ok(())
    }

    async fn abort_checkpoint_barrier(&mut self) -> Result<()> {
        // ROLLBACK
        self.pending.clear();
        Ok(())
    }
}
```

### Embedder-side barrier orchestration

```rust,no_run
# use rustcdc::{CancellationToken, CdcRuntime, sink::SinkAdapter};
async fn run(
    mut runtime: CdcRuntime,
    mut sink: impl SinkAdapter,
    shutdown: CancellationToken,
) -> rustcdc::Result<()> {
    while !shutdown.is_cancelled() {
        let batch = runtime.poll_event_batch().await?;
        if batch.is_empty() {
            continue;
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
        runtime.commit_ack(batch.ack_mode()).await?;
    }
    sink.close().await?;
    Ok(())
}
```
