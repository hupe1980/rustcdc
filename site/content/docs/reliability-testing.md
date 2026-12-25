+++
title = "Reliability testing"
description = "How rustcdc is tested for data loss and duplicates: recovery tests, fault injection, process-kill crash suites, sink conformance and measured latency."
weight = 130
+++

rustcdc is tested for lost and duplicated events by interrupting it, killing it, and resuming it against real
databases. This page says what each suite proves, what it does not, and how to run it.

## Which layers are there?

| Layer | Proves | Does not cover |
|---|---|---|
| Recovery: `runtime_recovery` | Every written row arrives when the runtime is interrupted at any point where it holds events | Positions a real connector reports |
| Fault injection: `rustcdc::fault_injection` | Correct state after failed checkpoint writes and source errors | A real process kill |
| Process kill: `runtime_*_process_crash_integration` | A worker killed with `SIGKILL` resumes against a real database | |
| Resume position: container suites below | The stored position can be resumed from, in the configurations that make this hard | Configurations not listed |
| Sink conformance: `rustcdc::testkit` | A sink adapter handles single events, batches, order and crash recovery | The sink's real server |

### Resume-position suites

| Suite | Configuration | Asserts |
|---|---|---|
| `mysql_binlog_compression_integration` | MySQL with `binlog_transaction_compression = ON`, file and position | A stream resumed from inside a compressed transaction receives what follows |
| `mysql_binlog_semantics_integration` | MyISAM, XA, tagged GTIDs, another server's checkpoint, writers during the snapshot | Every way a transaction ends is delivered or refused; snapshot and stream together have every row |
| `sqlserver_window_truncation_integration` | Two capture instances, `max_events_per_poll = 5` | No row is lost when a poll ends at different positions per instance |
| `sqlserver_change_semantics_integration` | A time zone other than UTC, two tables in one transaction, `(max)` columns | A restart inside a transaction loses and repeats nothing |
| `postgres_snapshot_integration` | Incremental snapshot | A restart resumes at a chunk boundary |

`source::postgres::wire::tests` covers what a real server cannot be made to do: messages split across TCP writes, a
refused TLS upgrade, and a server that goes silent. It needs no Docker.

## How are faults and crashes injected?

The `test-harnesses` feature provides these for your own tests:

| Type | Use |
|---|---|
| `FaultInjectingSource`, `SourceFault` | Source errors |
| `FaultInjectingCheckpoint`, `CheckpointFault` | Failed checkpoint writes |
| `CrashSimulationValidator` | Crash and restart around the commit |
| `DataLossValidator`, `DataLossReport` | Finds missing events in a captured stream |

## How is a sink adapter checked?

Implement `SinkAdapter` and run `AdapterConformanceSuite::run_all` from `rustcdc::testkit`. It runs the scenarios
`single_event`, `batch_send`, `ordering` and `crash_recovery`. Add a test of your own that delivers the same event twice.
`BasicAdapterConformance` and `MemorySinkAdapter` are reference implementations.

## How do I run the suites locally?

```bash
cargo test -p rustcdc --all-features --test runtime_recovery
cargo test -p rustcdc --all-features --test fault_injection_soak_matrix
cargo test -p rustcdc --all-features --test data_loss_detection
cargo test -p rustcdc --features postgres --lib wire::tests

# Container suites need Docker. Build every crash worker first.
cargo build -p crash-workers --features postgres,mysql,mariadb,sqlserver
CDC_RS_RUN_DOCKER_TESTS=1 cargo test -p rustcdc --all-features \
  --test runtime_postgres_process_crash_integration -- --test-threads=1
CDC_RS_RUN_DOCKER_TESTS=1 cargo test -p rustcdc --all-features \
  --test sqlserver_window_truncation_integration -- --test-threads=1

# Server suites
RUSTCDC_INTEGRATION=1 cargo test -p rustcdc-server --all-features \
  --test integration_postgres -- --test-threads=1
```

**Without the environment variable these suites skip and report `ok` in 0.00 s.** Check the duration.

## Feature gate: `test-harnesses`

The feature is for tests only, and a release build with it does not compile:

```rust
#[cfg(all(
    feature = "test-harnesses",
    not(debug_assertions),
    not(rustcdc_optimised_test_harnesses)
))]
compile_error!("...");
```

`cargo xtask bench` sets the exception for benchmarks. **Limit:** the guard checks `debug_assertions`, so an optimised
profile with `debug-assertions = true` passes it.

## Measured performance

Compare the ratios, not the absolute numbers: these are single-machine measurements. For PostgreSQL to Kafka, see
[throughput and latency](@/docs/performance.md).

### Latency and throughput

`postgres_latency_evidence`, PostgreSQL 16 in Docker over loopback:

| WAL transport | p50 | p95 | p99 | max | throughput |
|---|---|---|---|---|---|
| `StreamingReplication` (default) | 27.8 ms | 51.1 ms | 53.5 ms | 68.5 ms | **815 events/s** |
| `SqlPeek` | **12.7 ms** | 19.1 ms | 31.2 ms | 42.5 ms | 434 events/s |

Streaming carries about twice the throughput. Polling has the lower median on this workload.

### Capture time with WAL behind the slot

`postgres_wal_transport_backlog_evidence`, with WAL between the slot's `restart_lsn` and the end of the WAL:

| WAL transport | 146 MiB behind | 292 MiB behind |
|---|---|---|
| `StreamingReplication` | 58 ms | 39 ms |
| `SqlPeek` | 218 ms | 209 ms |

`SqlPeek` took 4 to 5 times as long. Not measured: WAL that is no longer in the page cache.

```bash
CDC_RS_RUN_DOCKER_TESTS=1 cargo test -p rustcdc --features postgres \
  --test postgres_latency_evidence --test postgres_wal_transport_backlog_evidence -- --nocapture
```

## How are benchmarks run?

`scripts/ci-benchmark-gate.sh` runs Criterion microbenchmarks of transforms and codecs. They show regressions in
in-process work, not pipeline throughput. To compare two commits, set a baseline:

```bash
BENCHMARK_STRICT=1 \
BENCHMARK_MAX_REGRESSION_PERCENT=5 \
BENCHMARK_BASELINE_COMMIT="$(git rev-parse HEAD)" \
BENCHMARK_BASELINE_ARTIFACT="commit:$(git rev-parse HEAD)" \
CRITERION_BASELINE="ci-baseline" \
bash scripts/ci-benchmark-gate.sh
```

### End-to-end runtime throughput

`cargo xtask bench -p rustcdc --bench runtime_throughput` drives the whole runtime with a synthetic source, without
database or broker. On an Apple M-series machine with an SSD and one Tokio worker:

| Checkpoint store | Events per acknowledgement | Throughput |
|---|---|---|
| `InMemoryCheckpoint` | 1024 | ~1.33 M events/s |
| `InMemoryCheckpoint` | 64 | ~1.17 M events/s |
| `FileCheckpoint` | 1024 | ~90 K events/s |
| `FileCheckpoint` | 64 | ~6.5 K events/s |

A durable commit costs two `fsync` calls, so with a file checkpoint the number of events per acknowledgement decides the
throughput. Measure on your own storage.

### What does the integration matrix prove?

`bash scripts/run_full_integration_matrix_evidence.sh` runs the container suites for every database, the reliability
suites and the latency gate, and writes `target/integration-full-matrix-evidence.txt`. A suite whose image could not be
pulled is listed as skipped and fails the run. `ALLOW_IMAGE_PULL_SKIPS=1` accepts a partial run for local work.
