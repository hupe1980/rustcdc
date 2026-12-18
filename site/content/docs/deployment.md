+++
title = "Deploying an embedded pipeline"
description = "Deploy a pipeline that embeds the rustcdc library: the example container stack, durable checkpoints, backpressure handling, buffer sizing and health probes."
weight = 90
+++

To deploy a pipeline that embeds the rustcdc library, persist its checkpoint on durable storage,
handle `ErrorKind::Backpressure` as flow control, size `max_buffer_size` for your sink, and expose
`admin_snapshot_json()` to your orchestrator's probes. This page covers each, plus the example
container stack. For the `rustcdc` server binary and its image, see [Operations](@/docs/operations.md).

## Run the example container stack {#reference-container-deployment}

`docker/compose.example.yml` starts PostgreSQL with logical replication enabled and the
`pg_to_stdout` example binary, configured through `CDC_RS_*` variables:

```bash
docker compose -f docker/compose.example.yml up --build
```

The example reads `CDC_RS_HOST`, `CDC_RS_PORT`, `CDC_RS_USER`, `CDC_RS_PASSWORD`, `CDC_RS_DB`,
`CDC_RS_SLOT`, `CDC_RS_PUBLICATION`, `CDC_RS_CREATE_SLOT`, `CDC_RS_SNAPSHOT_TABLES`,
`CDC_RS_CHECKPOINT_DIR`, `CDC_RS_MAX_BUFFER_SIZE`, `CDC_RS_POLL_WAIT_MS`,
`CDC_RS_CONN_TIMEOUT_SECS` and `CDC_RS_PLAINTEXT`. They belong to the example, not the library.

## What must be stored durably? {#persistent-storage-requirements}

Persist:

- checkpoint storage
- runtime logs
- optional schema history storage (backend-dependent)

With ephemeral checkpoint storage a restart does not resume where it stopped.

## Production baseline

1. run with explicit resource limits (CPU/memory)
2. persist checkpoints on durable storage
3. configure source credentials via managed secret systems
4. expose runtime health and metrics endpoints through your control plane
5. configure restart policy with backoff
6. validate replay behavior before production cutover

## How does backpressure work? {#backpressure-and-slow-consumer-behavior}

rustcdc uses **cooperative flow control**: the internal event buffer grows until it reaches `max_buffer_size`, at which point the runtime **returns an error** rather than accepting more work.

### How it works

- `poll_event_batch()` returns events from the internal buffer.
- `commit_ack(batch.ack_mode())` signals that the consumer has durably processed the acknowledged batch prefix. The runtime advances the checkpoint and frees buffer capacity.
- If the consumer calls `poll_event_batch()` repeatedly without calling `commit_ack()`, the buffer fills to `max_buffer_size` and the next call returns **`Error::Backpressure`**, whose `ErrorKind` is **`ErrorKind::Backpressure`**.

### Backpressure is not a failure — handle it accordingly

```rust
use rustcdc::{CdcRuntime, ErrorKind};

# async fn example(runtime: &mut CdcRuntime) -> rustcdc::Result<()> {
match runtime.poll_event_batch().await {
    Ok(batch) => {
        // …process, then acknowledge…
        runtime.commit_ack(batch.ack_mode()).await?;
    }
    Err(error) if error.kind() == ErrorKind::Backpressure => {
        // Normal flow control. Acknowledge the outstanding batch, then retry the
        // same call — it will succeed. Do NOT treat this as fatal.
    }
    Err(error) if error.is_recoverable() => { /* transient source issue: retry with backoff */ }
    Err(error) => return Err(error), // genuinely terminal
}
# Ok(())
# }
```

> **Match on `ErrorKind`, not on message text.** Treating routine buffer pressure as
> `Terminal` shuts a healthy pipeline down.

### Limiting batch size in bytes

`RuntimeOptions::max_event_bytes` bounds the **serialized size** of a delivered batch, in
addition to the `max_buffer_size` event count. Set it when the downstream has a hard
message-size limit (Kafka `max.message.bytes`, SQS 256 KB, and so on).

A single event larger than the whole budget is still delivered on its own, so one oversized
row cannot stall the pipeline.

### Tuning guidance

| Scenario | Recommendation |
|----------|---------------|
| Low-latency sink (in-memory, fast local writes) | Default `max_buffer_size = 10_000` is appropriate. |
| Slow remote sink (network I/O, batching) | Increase `max_buffer_size` to absorb burst traffic; ensure `commit_ack()` is called promptly after each durable write. |
| Very slow consumer or bursty source | Combine a large `max_buffer_size` with an external queue (Kafka, SQS) between the runtime and the final sink. |
| Memory-constrained deployment | Reduce `max_buffer_size` and call `commit_ack()` as frequently as possible to keep the buffer shallow. |

> **Important**: Never call `poll_event_batch()` in a tight loop without also calling `commit_ack()`. The runtime cannot advance the checkpoint or reclaim buffer memory until acknowledgement is received. Monitor `buffer_depth` via `admin_snapshot()` to detect a stalled consumer early.

## Rollout checklist

1. validate source connector permissions in target environment
2. verify snapshot and streaming behavior in staging
3. verify checkpoint advancement under steady load
4. execute restart and failover tests
5. confirm downstream sink idempotency policy

## MySQL, MariaDB and SQL Server {#non-postgresql-sources}

The runtime pattern is the same; the source config and prerequisites are in
[Library options](@/docs/config-reference.md) and [Embedded pipelines](@/docs/embedded-operations.md).

At startup the SQL Server connector checks that CDC is enabled on the database
(`is_cdc_enabled`, by default), that the reader has SELECT on CDC metadata when enabled, and that the
server is major version 13 (SQL Server 2016) or later; otherwise it fails with
`Error::SourceError`. The tested releases are on [Supported versions](@/docs/supported-versions.md).

## Related Documentation

- [Embedding the library](@/docs/embedding.md)
- [Library options](@/docs/config-reference.md)
- [Embedded pipelines](@/docs/embedded-operations.md)
- [Troubleshooting](@/docs/troubleshooting.md)

---

## How do I expose a health endpoint? {#http-health-and-admin-endpoint}

The library starts no HTTP server. `CdcRuntime` exposes
`admin_snapshot_json()` which returns a `RuntimeAdminSnapshot` payload as JSON.
Wire it to any HTTP server of your choice.

**Minimal axum example** (add `axum = "0.8"`, `tokio` and `serde_json` to your Cargo.toml):

```rust,ignore
// `ignore`: axum is not a dependency of this crate, so this block cannot be compiled here.
use std::sync::Arc;
use axum::{extract::State, response::IntoResponse, routing::get, Router};
use rustcdc::{CdcRuntime, RuntimeConfig, RuntimeSourceConfig};
use rustcdc::checkpoint::InMemoryCheckpoint;
use rustcdc::schema_history::InMemorySchemaHistory;

type SharedRuntime = Arc<tokio::sync::Mutex<CdcRuntime>>;

async fn health(State(rt): State<SharedRuntime>) -> impl IntoResponse {
    let json = match rt.lock().await.admin_snapshot_json() {
        Ok(payload) => payload,
        Err(error) => {
            return (
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                [("content-type", "application/json")],
                // `json!` rather than `format!`: an error message containing a quote
                // or a newline would make hand-built JSON unparseable, and the one
                // time this branch runs is the one time you need to read it.
                serde_json::json!({ "error": error.to_string() }).to_string(),
            );
        }
    };
    (axum::http::StatusCode::OK, [("content-type", "application/json")], json)
}

#[tokio::main]
async fn main() {
    let checkpoint = InMemoryCheckpoint::default();
    let schema_history = InMemorySchemaHistory::default();
    let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
    let runtime = CdcRuntime::new(config).expect("runtime config should be valid");
    let state: SharedRuntime = Arc::new(tokio::sync::Mutex::new(runtime));

    let app = Router::new()
        .route("/health", get(health))
        .with_state(state.clone());

    // Spawn the HTTP server alongside the CDC runtime.
    tokio::spawn(async move {
        let listener = tokio::net::TcpListener::bind("0.0.0.0:8080").await.unwrap();
        axum::serve(listener, app).await.unwrap();
    });

    // Run the CDC runtime loop in the foreground.
    {
        state.lock().await.start().await.unwrap();
        loop {
            let batch = {
                let mut runtime = state.lock().await;
                runtime.poll_event_batch().await.unwrap()
            };
            state.lock().await.commit_ack(batch.ack_mode()).await.unwrap();
        }
    }
}
```

The `/health` endpoint returns a JSON object such as:

```json
{
    "source_type": "postgres",
    "state": "running",
    "readiness": true,
    "liveness": true,
    "capabilities": {
        "snapshot": true,
        "snapshot_checkpoint_resume": true,
        "handoff": true,
        "ddl_capture": true,
        "heartbeat": true,
        "tls": true,
        "schema_introspection": true
    },
    "buffer_depth": 0,
    "in_flight_events": 0,
    "snapshot_active": false,
    "incremental_snapshot": {
        "snapshot_id": "incremental-1716399000000",
        "paused": false,
        "tables": [
            {
                "table": "public.orders",
                "pk_cursor": ["918433"],
                "is_complete": false,
                "chunks_emitted": 184,
                "rows_emitted": 918433
            }
        ]
    },
    "stream_active": true,
    "handoff_complete": true,
    "total_events_polled": 42817,
    "total_events_committed": 42817,
    "total_events_deduplicated": 0,
    "started_at_ms": 1716400000000,
    "last_poll_at_ms": 1716400000421,
    "last_commit_at_ms": 1716400000440,
    "checkpoint_age_ms": 12,
    "replication_lag_ms": 4
}
```

Liveness probes should check for a `200` response and `"liveness": true`.
Readiness probes should additionally assert `"readiness": true` and may enforce
`"state": "running"` for stricter rollout policies.
