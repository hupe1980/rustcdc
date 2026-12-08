+++
title = "Reliability testing"
description = "How rustcdc is tested for data loss and duplication: deterministic replay goldens, fault injection, process-kill crash suites and adapter conformance."
weight = 130
+++

rustcdc's reliability is tested in four layers: deterministic replay of recorded source
traffic against golden output, fault injection and process-kill crash suites around the commit
barrier, a conformance suite every sink adapter must pass, and container suites that assert on
each source's resume position in the configuration where it breaks. This page says what each
layer catches, where it is blind, and how to run it.

## Which layers are there?



1. Deterministic replay (`rustcdc::deterministic_replay`) for protocol-level regression checks.
2. Fault injection (`rustcdc::fault_injection`) for crash and error-path validation.
3. Adapter conformance harness (`rustcdc::testkit`) for sink lifecycle contract checks.

### A fourth layer: resume-coordinate suites

The three layers above supply the source's resume coordinate themselves, so none of them can
see a checkpoint recording a position the source cannot resume from, or one running ahead of
its rows — both silent failures. These suites assert on the coordinate itself, against a real
server, in the configuration where it goes wrong:

| Suite | Configuration it needs | What it asserts |
|---|---|---|
| `mysql_binlog_compression_integration` | MySQL, `binlog_transaction_compression = ON`, file+position (not GTID) | Every event carries a resumable binlog position, and a stream resumed from one captured inside a compressed transaction receives what follows it |
| `sqlserver_window_truncation_integration` | SQL Server, **two** capture instances, `max_events_per_poll = 5` | No row is lost when an LSN window truncates at different positions per capture instance |
| `postgres_snapshot_integration` (`…resumes_at_the_chunk_boundary_after_a_restart`) | PostgreSQL, incremental snapshot | A restart resumes at a chunk boundary rather than skipping or restarting the table |

Alongside them, `source::postgres::wire::tests` drives the replication client against an
**in-process fake server** over loopback. That covers the cases a real server cannot be asked
for: the TLS handshake (the containers run `ssl = off`), a message deliberately split across two
TCP writes so a poll budget expires mid-frame, a server that declines the TLS upgrade, and a
server that accepts the connection and then goes silent. No Docker needed.

The rule for writing new ones: **the configuration is the test.** Each row above fails only
under a *non-default* option or cardinality — two capture instances, compression on, a chunk
that spans polls. When adding a resume path, find the option your suite holds at its most
permissive value and pin the other one.

## How does deterministic replay work?

Deterministic replay checks that recorded source traffic still decodes to the same canonical
events after a parser or envelope change.

### Key types

- `Fixture`, `FixtureMetadata`, `FixtureVersioning`
- `ReplaySession`, `ReplayResult`, `ReplayEvent`
- `semantic_diff`, `EventDiff`, `DiffLevel`

### Workflow

1. Capture protocol-level fixtures from real source traffic.
2. Replay fixtures into canonical events with `ReplaySession`.
3. Compare against golden output using semantic diff.
4. Fail CI on high-severity semantic drift.

### Producing and regenerating goldens

A golden is the recorded answer for a fixture, generated from the replay engine itself:

```bash
UPDATE_GOLDENS=1 cargo test -p rustcdc --all-features --test deterministic_replay_golden_fixtures
```

Two rules keep that from being circular.

**Regenerate only when the fixture or the envelope changed on purpose**, never to make a failing
test pass: re-blessing a regression makes the suite defend it. The diff of the golden files is
this suite's review surface.

**A golden must record every field the envelope serializes.** `Event` fields carry
`#[serde(default)]`, so a golden missing a field would still load with a default and pass
whenever the default happens to be right. The loader compares each golden's keys with what the
event serializes and fails with "golden is stale, regenerate". Fields with
`skip_serializing_if` may be absent when empty, so the comparison is per event.

Envelope validation also runs **before** the regeneration branch, so a malformed event cannot
be blessed in the first place.

### Why a semantic diff?

Raw JSON would fail every fixture on wall-clock timestamps; the semantic diff ignores fields
that differ every run and compares the rest.

### What it compares — and why the list matters more than it looks

`semantic_diff` is the **only** comparison the golden-fixture suite performs, so this list is
what a golden can catch.

**Compared** — every field that is a deterministic function of the replayed input: `op`, `table`,
`schema`, `source.source_name`, `source.offset`, `before`, `after`, `before_is_key_only`,
`unavailable_columns`, `before_unavailable_columns`, `primary_key`, `envelope_version`,
`transaction`, and the chunk position within `snapshot`.

**Not compared**, each for a stated reason rather than by omission:

| Field | Why |
|---|---|
| `ts`, `source.timestamp` | Wall-clock at capture; differs every run by construction |
| `snapshot.snapshot_id` | Embeds the millisecond the snapshot began, so it differs per run while carrying no correctness meaning of its own |

Every `Event` field belongs in one of those two lists.
`every_deterministic_field_is_actually_compared` asserts each compared field produces a diff
when mutated, and `per_run_varying_fields_stay_ignored` asserts the other two do not.

### A comparison is only as good as what the fixtures can express

Comparing a field is necessary but not sufficient: a field the replay engine fills with a
constant is equal on both sides by construction. The fixture payload therefore carries
`before_is_key_only`, `unavailable_columns` and `before_unavailable_columns`, and
`postgres_unchanged_toast_v1` covers both cases in one file: a TOASTed column that was *not*
modified (absent from `after`, named in `unavailable_columns`, key-only before-image) and one
that *was* (present in `after`, absent from `before`, named in `before_unavailable_columns`). The second is why the two lists are never
merged — merging them marks a genuinely changed column as unwritable and silently drops the
update.

Absent fields mean "complete payload", so a fixture without them is read as complete. A wrong
*shape* is rejected rather than ignored, because a silently-dropped `unavailable_columns` would
record a golden asserting the opposite of what its author wrote.

### Fixture integrity is checked on the path that loads files

`Fixture::validate` checks that a fixture has messages, that their sequence numbers are contiguous
from zero, that `message_count` agrees with the array, and that every payload has the shape its
message type requires. `ReplaySession::new` runs it, so nothing replays unvalidated.

`message_count` is a checksum against truncation: the fixtures are hand-maintained JSON, and a
lost message would otherwise shrink the replay and the golden together without notice.

It counts **messages**, not events: an aborted transaction discards its buffered events, so
the two differ. The check runs on every load path — `new`, `from_path` and `from_json` —
because a number verified on only one of them is a number most fixtures never verify.

`Fixture::new` returns `Result` rather than asserting, so a fixture-building tool reports a
problem instead of aborting.

### Every replayed event is validated, not just compared

A golden recorded from a malformed envelope would be defended forever, because both sides share
the malformation. Each replayed event is therefore run through `Event::validate()` before
comparison, which enforces the partial-payload rules: a column may not be both listed as
unavailable and present in the payload, and a key-only before-image may not also carry
unavailable columns.

## How are faults and crashes injected?

Fault injection reaches paths a live system rarely hits: checkpoint write failures, source
errors and simulated crashes around the commit boundary.

### Key components

- `FaultInjectingSource`, `SourceFault`
- `FaultInjectingCheckpoint`, `CheckpointFault`
- `CrashSimulationValidator`, `CrashSimulationResult`, `CrashSimulationState`
- `DataLossValidator`, `DataLossReport`

### Scenarios worth covering

1. Inject transient checkpoint save failures and verify recovery with no silent data loss.
2. Inject source stream errors and verify retry policy behavior.
3. Simulate crash/restart cycles around commit boundaries and validate replay correctness.

### Synthetic and process-kill suites

- Synthetic coverage: `tests/crash_recovery_model.rs`, `tests/data_loss_detection.rs`
- Live connector/process-kill coverage: `tests/runtime_postgres_process_crash_integration.rs`, `tests/runtime_mysql_process_crash_integration.rs`, `tests/runtime_mariadb_process_crash_integration.rs`, `tests/runtime_sqlserver_process_crash_integration.rs`
- Live process-kill suites require Docker and the `CDC_RS_RUN_DOCKER_TESTS=1` gate.

### What each kind proves

Synthetic suites check state transitions and recovery invariants under modelled faults; they do
not replace a real process kill. The process-kill suites `SIGKILL` a worker process and restart
it. A crash-recovery claim needs both.

## How is a sink adapter checked?

`rustcdc::testkit` provides a reference `SinkAdapter` contract test suite.

### Key types

- `SinkAdapter`
- `AdapterConformanceSuite`
- `BasicAdapterConformance`
- `MemorySinkAdapter`

The conformance suite runs all baseline scenarios (`single_event`, `batch_send`,
`ordering`, `crash_recovery`) through `AdapterConformanceSuite::run_all`.

### Minimum gate for a new adapter

1. Run the conformance suite with single-event, batch, ordering, and crash-recovery fixtures.
2. Add at least one fixture asserting idempotent handling for duplicate deliveries.
3. Record conformance failures as release blockers.

## How do I run the suites locally?

Fast suites — replay goldens and conformance — belong on every pull request; the fault-injection
soak matrix and long crash simulations suit a nightly run.

```bash
cargo test -p rustcdc --all-features --test deterministic_replay_golden_fixtures
cargo test -p rustcdc --all-features --test fault_injection_soak_matrix
cargo test -p rustcdc --all-features --test data_loss_detection

# Process-kill suites spawn binaries from a separate package: build every worker first.
cargo build -p crash-workers --features postgres,mysql,mariadb,sqlserver
CDC_RS_RUN_DOCKER_TESTS=1 cargo test -p rustcdc --all-features --test runtime_postgres_process_crash_integration -- --test-threads=1

# Resume-coordinate suites
CDC_RS_RUN_DOCKER_TESTS=1 cargo test -p rustcdc --all-features --test mysql_binlog_compression_integration
CDC_RS_RUN_DOCKER_TESTS=1 cargo test -p rustcdc --all-features --test sqlserver_window_truncation_integration
CDC_RS_RUN_DOCKER_TESTS=1 cargo test -p rustcdc --all-features --test postgres_snapshot_integration
CDC_RS_RUN_DOCKER_TESTS=1 cargo test -p rustcdc --all-features --test postgres_wal_transport_parity_integration

# The fake replication server needs no Docker
cargo test -p rustcdc --features postgres --lib wire::tests
```

Without `CDC_RS_RUN_DOCKER_TESTS=1` the container suites skip and report `ok` in 0.00 s; check
the duration.

## Feature gate: `test-harnesses`

The `test-harnesses` feature exposes `rustcdc::testkit`, `CrashSimulationValidator`,
`DataLossValidator`, and related types that are only safe to use in test and
validation environments.

A compile-time guard refuses `test-harnesses` in a release build. Benchmarks that need the
harnesses go through `cargo xtask bench`, which sets the explicit `--cfg` hatch:

```rust
#[cfg(all(
    feature = "test-harnesses",
    not(debug_assertions),
    not(rustcdc_optimised_test_harnesses)
))]
compile_error!("...");
```

> **Limit:** the guard keys on `debug_assertions`. A custom profile that sets
> `debug-assertions = true` in an optimised build (a `[profile.release-dbg]`, say) passes it
> and can ship the harnesses. Audit custom profiles before shipping.

## Measured performance

From `tests/postgres_latency_evidence.rs` and `tests/postgres_wal_transport_backlog_evidence.rs`
on one developer machine (PostgreSQL 16 in Docker, loopback). These are **relative** comparisons
on identical hardware and workload: take the ratio as the signal and re-measure before setting
an SLO.

### Latency and throughput

| WAL transport | p50 | p95 | p99 | max | throughput |
|---|---|---|---|---|---|
| `StreamingReplication` (default) | 27.8 ms | 51.1 ms | 53.5 ms | 68.5 ms | **815 events/s** |
| `SqlPeek` | **12.7 ms** | 19.1 ms | 31.2 ms | 42.5 ms | 434 events/s |

Streaming carries roughly twice the throughput. **Peek shows a lower p50 on this workload**,
because it polls in tight, small batches. It is not a batching artifact: streaming with
`max_events_per_poll = 50` made both metrics worse (p50 50.6 ms, 561 events/s).

### Capture time with WAL behind the slot

Same capture, measured with 146 MiB and 292 MiB of WAL between the slot's `restart_lsn` and the
current end of WAL (the second achieved by holding a transaction open so `restart_lsn` cannot
advance):

| WAL transport | 146 MiB behind | 292 MiB behind |
|---|---|---|
| `StreamingReplication` | 58 ms | 39 ms |
| `SqlPeek` | 218 ms | 209 ms |

**`SqlPeek` is consistently 4–5× slower for identical work**, which is why streaming is the
default.

**Not measured:** whether peek degrades as the WAL behind the slot grows. Each peek re-reads
from the slot's `restart_lsn`, but at these volumes that WAL was in page cache, and doubling the
distance did not slow it. On a server where that WAL is cold the cost is unknown; monitor
`pg_replication_slots.restart_lsn` against `pg_current_wal_lsn()`.

Reproduce:

```bash
CDC_RS_RUN_DOCKER_TESTS=1 cargo test --features postgres \
  --test postgres_latency_evidence --test postgres_wal_transport_backlog_evidence -- --nocapture
```

## How are benchmarks run?

Benchmarks are produced by `scripts/ci-benchmark-gate.sh`. Most are Criterion microbenchmarks
over the transform and codec paths with **no connector I/O**, so they are a regression signal
for in-process work rather than a throughput claim. End-to-end capture latency comes from the
Docker-backed latency harness above.

### End-to-end runtime throughput

One benchmark is not a microbenchmark. `cargo xtask bench -p rustcdc --bench runtime_throughput` drives the **whole
runtime** — source poll, idempotency guard, transform pipeline, sink, ack token, commit
barrier, durable checkpoint write — over a synthetic source, and reports events per second.

Database I/O is excluded: the figure is what the library costs on top of the server and the
sink. The pipeline with a real database and broker is measured on your machine: see
[Performance](@/docs/performance.md).

Representative run — Apple M-series, Darwin, APFS on SSD, `--release`, one Tokio worker:

| Checkpoint store | Events per acknowledgement | Throughput |
|---|---|---|
| `InMemoryCheckpoint` | 1024 | ~1.33 M events/s |
| `InMemoryCheckpoint` | 64 | ~1.17 M events/s |
| `FileCheckpoint` | 1024 | ~90 K events/s |
| `FileCheckpoint` | 64 | ~6.5 K events/s |

**Read the ratio, not the absolutes.** A durable commit is two `fsync`s (the record, then the
directory), so with a file checkpoint the batch size is the throughput knob: roughly 13× more
events per second at 1024 events per acknowledgement than at 64. Tune `max_buffer_size` and how
often the driver calls `commit_ack`. `fsync` is expensive on macOS, cheaper on Linux and worse on
network storage; re-run it on your deployment hardware.

### What does the integration matrix prove?

```bash
bash scripts/run_full_integration_matrix_evidence.sh
```

It runs the container suites across PostgreSQL, MySQL, MariaDB and SQL Server, the reliability
suites and the latency gate, and writes `target/integration-full-matrix-evidence.txt`, the
artifact a release quotes.

**A suite that did not run is not a suite that passed.** An image-pull failure is recorded as
`STATUS: SKIP`, not `FAIL`, but skips are listed by name and **fail the run**:

```text
Skipped suites (image pull failed — these produced NO evidence):
  - mariadb connection
Full integration matrix is INCOMPLETE: 1 suite(s) never ran.
```

`ALLOW_IMAGE_PULL_SKIPS=1` accepts a partial run for local iteration; the report marks it as not
release evidence. CI pre-pulls every image the matrices use, and the policy gate's
`run_relational_image_drift_check` fails the build if that list drifts from the tested versions.

A local run is classified as non-release evidence:

```bash
bash scripts/ci-benchmark-gate.sh
```

Release-grade classification needs commit-pinned metadata and a named Criterion baseline, so a
delta is between two known trees:

```bash
BENCHMARK_STRICT=1 \
BENCHMARK_MAX_REGRESSION_PERCENT=5 \
BENCHMARK_BASELINE_COMMIT="$(git rev-parse HEAD)" \
BENCHMARK_BASELINE_ARTIFACT="commit:$(git rev-parse HEAD)" \
CRITERION_BASELINE="ci-baseline" \
bash scripts/ci-benchmark-gate.sh
```

Use the same `CRITERION_BASELINE` in CI and locally. Regenerate `BENCHMARK_REPORT.md` on a clean
tree before citing a number from it.

## Related documentation

- [API guide](@/docs/api.md)
- [Architecture](@/docs/architecture.md)
- [Embedded pipeline operations](@/docs/embedded-operations.md)
- [Troubleshooting](@/docs/troubleshooting.md)
