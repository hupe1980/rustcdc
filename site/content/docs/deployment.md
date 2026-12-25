+++
title = "Deploying an embedded pipeline"
description = "Deploy an application that embeds the rustcdc library: durable checkpoints, bounded memory, health probes and a container example to start from."
weight = 90
+++

To deploy an application that embeds the rustcdc library, keep its checkpoint on durable storage, size
`max_buffer_size` for your sink, and publish `admin_snapshot_json()` to your orchestrator's probes. For the
`rustcdc` server binary and its image, see [Operations](@/docs/operations.md).

## Run the example container stack {#reference-container-deployment}

`docker/compose.example.yml` starts PostgreSQL and the `pg_to_stdout` example, which prints every change:

```bash
docker compose -f docker/compose.example.yml up --build
```

The `CDC_RS_*` variables in that file belong to the example, not to the library.

## What must be stored durably? {#persistent-storage-requirements}

| Data | If it is lost |
|---|---|
| Checkpoint | PostgreSQL continues from the slot. MySQL, MariaDB and SQL Server start at the current position and skip every change since |
| Schema history | Rows are unaffected, because each carries its shape. Point-in-time schema lookups start over |

`FileCheckpoint` takes an exclusive lease on its directory, so run one instance per checkpoint and stop the
old one before the new one starts (`strategy: Recreate` on Kubernetes).

## How does backpressure work? {#backpressure-and-slow-consumer-behavior}

The runtime holds one unacknowledged batch. Until you call `commit_ack`, `poll_event_batch()` returns that
batch again and does not read the source, so a slow sink slows capture instead of filling memory. The
source keeps its log in the meantime: watch
[its retention](@/docs/embedded-operations.md#metric-alerting-and-monitoring).

`Error::Backpressure` means the buffer is full, for example after too many `enqueue_event` calls. It is not
a failure:

```rust
use rustcdc::{CdcRuntime, ErrorKind};

# async fn example(runtime: &mut CdcRuntime) -> rustcdc::Result<()> {
match runtime.poll_event_batch().await {
    Ok(batch) => {
        // …apply and flush, then acknowledge…
        runtime.commit_ack(batch.ack_mode()).await?;
    }
    // Acknowledge what is outstanding, then poll again.
    Err(error) if error.kind() == ErrorKind::Backpressure => {}
    Err(error) if error.is_recoverable() => { /* retry with backoff */ }
    Err(error) => return Err(error),
}
# Ok(())
# }
```

| Goal | Setting |
|---|---|
| Fewer, larger writes | Raise `max_buffer_size` (10 000 events) |
| Less memory, smaller replay after a crash | Lower `max_buffer_size` |
| A destination with a size limit per write | Set `RuntimeOptions::max_event_bytes`. A single larger event is still delivered, alone |

## How do I expose a health endpoint? {#http-health-and-admin-endpoint}

Serve `CdcRuntime::admin_snapshot_json()` from any HTTP server; the library starts none. Publish it from the
loop: a handler that locks the runtime waits as long as the current poll, up to `max_poll_wait_ms`.

```rust,ignore
// `ignore`: axum is not a dependency of this crate.
use std::time::{Duration, Instant};
use axum::{Router, extract::State, http::StatusCode, response::IntoResponse, routing::get};
use tokio::sync::watch;

type Status = (Instant, String);

/// 503 once the loop has not turned for a minute, whatever the last snapshot said.
async fn health(State(status): State<watch::Receiver<Status>>) -> impl IntoResponse {
    let (at, json) = status.borrow().clone();
    let code = if at.elapsed() < Duration::from_secs(60) {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (code, [("content-type", "application/json")], json)
}

async fn run(mut runtime: rustcdc::CdcRuntime) -> Result<(), Box<dyn std::error::Error>> {
    runtime.start().await?;
    let (publish, status) = watch::channel((Instant::now(), runtime.admin_snapshot_json()?));

    let app = Router::new().route("/health", get(health)).with_state(status);
    let listener = tokio::net::TcpListener::bind("0.0.0.0:8080").await?;
    tokio::spawn(async move { axum::serve(listener, app).await });

    loop {
        let batch = runtime.poll_event_batch().await?;
        // …apply and flush…
        runtime.commit_ack(batch.ack_mode()).await?;
        publish.send_replace((Instant::now(), runtime.admin_snapshot_json()?));
    }
}
```

The fields a probe needs (the snapshot has more, all described on
[`RuntimeAdminSnapshot`](https://docs.rs/rustcdc/latest/rustcdc/core/struct.RuntimeAdminSnapshot.html)):

| Field | Use |
|---|---|
| `liveness` | `false` once the runtime has stopped |
| `readiness` | `true` while running with an open source and a position the source accepts |
| `health` | The [verdict](@/docs/embedded-operations.md#health-verdict-idle-vs-stalled). Alert on `Stalled` |
| `incremental_snapshot` | Per-table progress of a running snapshot |

`admin_metrics_prometheus()` renders the metrics for a `/metrics` route the same way.

## Production checklist

1. Resolve credentials with a deferred `SecretString`, not a literal.
2. Handle `SIGTERM`: stop polling, then call `stop()`.
3. Restart on failure with a backoff.
4. Kill the process under load in staging, and check that the sink handles the replayed events.
5. Alert on the [health verdict](@/docs/embedded-operations.md#recommended-alert-thresholds).

## MySQL, MariaDB and SQL Server {#non-postgresql-sources}

Only the source config and the server settings differ. See the connector pages for
[MySQL and MariaDB](@/docs/connectors/mysql.md) and [SQL Server](@/docs/connectors/sqlserver.md), and
[Library options](@/docs/config-reference.md) for the fields.
