<div align="center">

# 🔄 rustcdc-server

**A TOML-configured change data capture server for PostgreSQL, MySQL, MariaDB and SQL Server.**

Stream row changes to Kafka, Apache Iceberg, Snowflake, Databricks, HTTP or files.
Run the binary or container with optional WASM transforms and audit logging.

[![CI](https://github.com/hupe1980/rustcdc/actions/workflows/ci.yml/badge.svg)](https://github.com/hupe1980/rustcdc/actions/workflows/ci.yml)
[![GHCR](https://img.shields.io/badge/ghcr.io-hupe1980%2Frustcdc--server-blue?logo=docker)](https://github.com/hupe1980/rustcdc/pkgs/container/rustcdc-server)
[![Rust 1.97.0+](https://img.shields.io/badge/rust-1.97.0%2B-orange?logo=rust)](https://www.rust-lang.org)
[![License: Apache 2.0 / MIT](https://img.shields.io/badge/license-Apache%202.0%20%2F%20MIT-green)](#-license)

</div>

<a href="../../site/static/console/health-light.webp"><picture>
  <source srcset="../../site/static/console/health-dark.webp" media="(prefers-color-scheme: dark)">
  <img src="../../site/static/console/health-light.webp" alt="The operator console at /ui: one sentence on whether the pipeline is working, and who can fix it when it is not" width="100%">
</picture></a>

---

> [!NOTE]
> `rustcdc-server` is the configured binary; [`rustcdc`](../rustcdc/README.md) is the library
> it is built from, in the same workspace and at the same version. Every command below runs
> from the **repository root**.

---

## ✨ Why rustcdc-server?

| | |
|---|---|
| 🔌 **Four sources, seven sinks** | PostgreSQL · MySQL · MariaDB · SQL Server → stdout · JSONL · HTTP · Kafka · Iceberg · Snowflake · Databricks, plus fan-out to several at once, each child shaped by its own transforms. [Not all are equally proven](#connector-maturity) |
| 🎯 **Explicit delivery contracts** | `at_least_once`, or `effectively_once`: a batch's records and its checkpoint commit together (Kafka transaction, Snowflake offset token, or Iceberg snapshot marker). Configurations that cannot deliver it are rejected at startup. Optional `preserve_transactions` so a sink never commits half a source transaction |
| 🌊 **Non-blocking backfill** | DBLog watermark incremental snapshots interleave with the live stream and resume mid-chunk after a restart; tables can be added to a running pipeline |
| 🧩 **Transforms and codecs** | Masking (redact / HMAC / AES-GCM), field mapping, outbox, routing, sandboxed WASM; JSON, CloudEvents, Avro, Protobuf and Debezium-compatible JSON, with Confluent, Apicurio or AWS Glue registry framing |
| ☠️ **Dead-letter queue** | Opt-in. A poison record is quarantined to a file, a Kafka topic or Amazon SQS with its source offset and cause; an environmental failure (a revoked ACL) halts instead of draining the stream into the DLQ. With `transform_error_policy = "dead_letter"` a failing transform is recorded too — by position, never the unmasked row |
| 🧭 **OpenLineage** | A `[lineage]` section with a job name and a backend URL reports every table read and every destination written to Marquez, DataHub, OpenMetadata or any OpenLineage backend, with column lineage where the columns provably arrived untouched. Sent off the commit path: a dead backend costs lineage events, never throughput. [Lineage](https://hupe1980.github.io/rustcdc/docs/lineage/) |
| 🔭 **Operable** | An operator [console](https://hupe1980.github.io/rustcdc/docs/console/) at `/ui`, Prometheus and OTLP, a health verdict that tells a quiet database from a dead socket and names who can fix a stall, a signed audit trail, and a distroless multi-arch image with SLSA provenance and SBOM |

---

## Connector maturity

Not every connector carries the same evidence, and the difference is worth stating rather
than leaving for you to discover:

**Sources**

Versions: [Supported versions](https://hupe1980.github.io/rustcdc/docs/supported-versions/).

| Connector | End-to-end tested in CI | Against |
|---|---|---|
| PostgreSQL | ✅ | A real server, both WAL transports, resume, TLS enforcement, on-demand snapshots, row filters |
| MySQL | ✅ | A real server, GTID and file+position, resume, primary-key shape |
| MariaDB | ✅ library suites | Connection, end-to-end capture and process-crash replay. No server-binary suite |
| SQL Server | ✅ library suites | Capture, snapshot, handoff, type fidelity and process-crash replay. No server-binary suite |

**Sinks**

| Sink | End-to-end tested in CI | Against |
|---|---|---|
| Kafka | ✅ | **Apache Kafka and Redpanda**, both — ordering through the real router, keyless partitioning, delivery counters |
| stdout · JSONL | ✅ | Covered by the delivery-contract suite, which crash-injects |
| HTTP | ⚠️ unit-tested only | Status-class and retry behaviour against a refused socket; no container suite |
| Iceberg | ✅ REST · ⚠️ S3 Tables | A **REST catalog with authentication** (rustberg) and its warehouse in an **S3-compatible store** (RustFS): create, append across runs, a day-partitioned table, a refused table, a refused key, and a PostgreSQL outbox through the binary into typed tables, killed between commit and checkpoint: each event once. Read back with a table scan. S3 Tables is not run in CI |
| Snowflake | ⚠️ contract-tested | The commit wait, stale-sequencer recovery, resume filtering and NDJSON framing are asserted against a **local fake** of the Snowpipe Streaming API on every build. No account-backed suite |
| Databricks (Zerobus) | ⚠️ contract-tested | The durability wait, failure path, JSON framing and advertised contract are asserted against an in-process fake built from the SDK's **own generated gRPC server trait**, so a contract change stops it compiling. No workspace-backed suite |

Every container suite manages its own broker or database, so a local run and CI execute the
same command against the same fixture, and a test asserts that CI still runs every suite
that exists — an env-gated test nobody runs reports success, which is worse than no test.

**Kafka delivery failures.** The producer queues records in order and the sink waits
for the oldest acknowledgement when `max_pipelined_sends` is full. A permanent
rejection of a queued record halts the batch. The next row never goes to the DLQ
for an earlier failure. At-least-once replay may repeat accepted rows.

**Two brokers, not one.** Redpanda is an independent reimplementation of the Kafka wire
protocol, so a green run against one says nothing about the other — Apache Kafka propagates
new-topic metadata asynchronously and elects a group coordinator lazily, and Redpanda does
neither.

---

## 📚 Documentation

**📖 [hupe1980.github.io/rustcdc/docs](https://hupe1980.github.io/rustcdc/docs/)** — full documentation, searchable.

| Guide | Description |
|---|---|
| [🚀 Getting started](https://hupe1980.github.io/rustcdc/docs/getting-started/) | Up and running in 10 minutes |
| [🗄️ Supported versions](https://hupe1980.github.io/rustcdc/docs/supported-versions/) | The database releases every release is tested against |
| [💡 Core concepts](https://hupe1980.github.io/rustcdc/docs/concepts/) | Event model, delivery contracts, circuit breaker |
| [⚙️ Configuration reference](https://hupe1980.github.io/rustcdc/docs/configuration/) | Every TOML field, with examples |
| [🖥️ Console](https://hupe1980.github.io/rustcdc/docs/console/) | Health, snapshots, activity, shapes and lineage in the browser |
| [🧭 Lineage](https://hupe1980.github.io/rustcdc/docs/lineage/) | OpenLineage events: datasets, column lineage, backends |
| [🛠️ Operations guide](https://hupe1980.github.io/rustcdc/docs/operations/) | CLI, health checks, replay, K8s deployment |
| [📈 Performance](https://hupe1980.github.io/rustcdc/docs/performance/) | [Compare Kafka batch sizes](https://hupe1980.github.io/rustcdc/docs/performance/#trying-a-setting), check partition distribution and reproduce a run |
| [🚨 Runbook](https://hupe1980.github.io/rustcdc/docs/runbook/) | Incident procedures, disaster recovery, upgrade and rollback |
| [🧩 WASM transforms](https://hupe1980.github.io/rustcdc/docs/transforms/) | Rust + AssemblyScript walkthroughs |
| [🔌 PostgreSQL connector](https://hupe1980.github.io/rustcdc/docs/connectors/postgres/) | WAL, replication slots, cloud databases |
| [🔌 MySQL / MariaDB connector](https://hupe1980.github.io/rustcdc/docs/connectors/mysql/) | Binlog, GTID, schema history |
| [🔌 SQL Server connector](https://hupe1980.github.io/rustcdc/docs/connectors/sqlserver/) | CDC change tables, Always On AG |
| [🧪 How defects are prevented](https://hupe1980.github.io/rustcdc/docs/engineering/) | The structural guards in the test suite — what each caught, and where each is blind |

The site is built with [Zola](https://www.getzola.org) from `site/`; edit the Markdown
under `site/content/` and open a pull request.

---

## ⚡ Quick start

### Option A — Runnable demo (fastest)

A self-contained Docker Compose demo that streams PostgreSQL changes to your terminal in under two minutes — no config required:

```bash
git clone https://github.com/hupe1980/rustcdc
cd rustcdc/demo
docker compose up
```

See [demo/README.md](../../demo/README.md) for what to expect and how to explore the admin API.

### Option B — Homebrew

```bash
brew install hupe1980/tap/rustcdc   # macOS Apple Silicon, Linux x86_64 / arm64
rustcdc init --output cdc.toml --profile dev
```

The formula installs the release binary, built with every connector and sink.

### Option C — Docker with your own config

```bash
# Pull the latest multi-arch image
docker pull ghcr.io/hupe1980/rustcdc-server:latest

docker run --rm \
  -e POSTGRES_PASSWORD=mysecret \
  -v "$PWD/config.toml:/etc/rustcdc/config.toml:ro" \
  ghcr.io/hupe1980/rustcdc-server:latest
```

### Option D — Build from source

```bash
# Requires Rust 1.97.0+ and cmake / clang / perl (for aws-lc-sys)
git clone https://github.com/hupe1980/rustcdc
cd rustcdc
cargo build -p rustcdc-server --release --all-features

export POSTGRES_PASSWORD="mysecret"
./target/release/rustcdc run --config-file config.toml
# (Kafka, PostgreSQL and Redis checkpoints need a one-time `rustcdc init-state` first)
```

**Connectors are cargo features.** `--all-features` above builds them all; the *default*
is PostgreSQL alone, and `--features mysql` / `--features sqlserver` add the others.
A connector you leave out is a driver you do not link. Every build links one TLS stack,
whichever connectors it has, and a config naming a connector the binary lacks is rejected at
startup with the feature to rebuild with. The container image is built
`--all-features` and loses nothing.

### Minimal `config.toml`

```toml
api_version = "v1"

[source.postgres]
host        = "localhost"
port        = 5432
user        = "cdc_user"
password    = { env = "POSTGRES_PASSWORD" }
database    = "mydb"
publication_name      = "cdc_pub"
replication_slot_name = "cdc_slot"
table_include_list = ["public.orders", "public.customers"]
table_exclude_list = []
create_replication_slot_if_missing = true   # quickstart only — provision out of band in production
conn_timeout_secs       = 10
stream_poll_interval_ms = 100
max_events_per_poll     = 1000

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "stdout"

[state]
dir = "./state"
```

> 📖 See the [getting started guide](https://hupe1980.github.io/rustcdc/docs/getting-started/) for PostgreSQL setup steps, Docker Compose, and a production checklist.

---

## 🗺️ Architecture

```
┌──────────────────────────────────────────────────────────────────────┐
│                                                                      │
│                            rustcdc-server                            │
│                                                                      │
│   ┌──────────────┐                   ┌──────────────────────────┐    │
│   │  PostgreSQL  │                   │        CDC Source        │    │
│   │    MySQL     │ ─ WAL / binlog ─▶ │                          │    │
│   │   MariaDB    │                   │   snapshot → streaming   │    │
│   │  SQL Server  │                   └──────────────────────────┘    │
│   └──────────────┘                                                   │
│                                                    │                 │
│                                                    ▼                 │
│                                    ┌──────────────────────────────┐  │
│                                    │      Transform Pipeline      │  │
│                                    │                              │  │
│                                    │     native rules + WASM      │  │
│                                    └──────────────────────────────┘  │
│                                                    │                 │
│                                                    ▼                 │
│                                    ┌──────────────────────────────┐  │
│                                    │         Sink Router          │  │
│                                    │                              │  │
│                                    │   table glob → named sinks   │  │
│                                    └──────────────────────────────┘  │
│                                                    │                 │
│                                                    ▼                 │
│     ┌─────────────────────────────────────────────────────────────┐  │
│     │  Kafka · Iceberg · Snowflake · Databricks · HTTP · JSONL ·  │  │
│     │  stdout — one sink, or fan-out to several                   │  │
│     └─────────────────────────────────────────────────────────────┘  │
│                                                                      │
│    ┌────────────────────────────────────────────────────────────┐    │
│    │     State: local FS · Kafka topic · Redis · PostgreSQL     │    │
│    └────────────────────────────────────────────────────────────┘    │
│                                                                      │
│      ┌──────────────┐  ┌────────────────┐  ┌──────────────────────┐  │
│      │   /metrics   │  │  OTLP traces   │  │   Admin API + TLS    │  │
│      │  Prometheus  │  │  gRPC / HTTP   │  │  signed audit trail  │  │
│      └──────────────┘  └────────────────┘  └──────────────────────┘  │
│                                                                      │
└──────────────────────────────────────────────────────────────────────┘
```

---

## 🔌 Sources

| Source | Mechanism | Snapshot | Schema changes |
|---|---|---|---|
| **PostgreSQL** | Logical replication (WAL) | blocking + incremental | pgoutput |
| **MySQL** | Binlog (row-based) | blocking + incremental | Schema history |
| **MariaDB** | Binlog (row-based) | blocking + incremental | Schema history |
| **SQL Server** | CDC change tables | blocking + incremental | Column tracking |

**Incremental snapshots** use the DBLog watermark algorithm: chunks interleave
with the live stream instead of gating it, so capture starts immediately and a
large table does not hold the replication slot open while it is read. Chunk
cursors live inside the connector checkpoint — the same atomic, fsynced,
checksummed write as the stream position — so a restart resumes mid-backfill
rather than re-reading from row zero.

```toml
[incremental_snapshot]
tables     = ["public.orders", "public.customers"]
chunk_size = 5000

# Optional: scope a backfill to some of the rows. The live stream still carries
# every change to the table — this restricts only what the backfill reads.
[incremental_snapshot.table_conditions]
"public.orders" = "t.created_at >= '2026-01-01'"
```

A backfill in flight can be paused, resumed or abandoned through the admin API
without touching the live stream, and its per-table progress is reported on
`/status` and `/metrics`.

**On-demand snapshots.** Tables can be snapshotted on a **running** pipeline —
no restart, no pause of the live stream:

```bash
rustcdc snapshot public.invoices   # presents $RUSTCDC_ADMIN_WRITE_TOKEN
```

This is the equivalent of Debezium's `execute-snapshot` signal without its
prerequisite: there is **no signal table in the source**, so it works against a
read-only role and a read replica. A table already in progress is a no-op, one
already complete is rewound and read again, and every name is resolved against the
catalog before anything is mutated. Requests are durable — an enqueued table
survives a restart. Declare `[incremental_snapshot]` (an empty `tables` list is
enough) to enable it.

**PostgreSQL WAL transport.** `wal_transport = "streaming_replication"` (the
default) reads the slot with `START_REPLICATION ... LOGICAL`, the protocol
`pg_recvlogical` and PostgreSQL's own subscribers use: the server pushes WAL as it
is written, so latency is not bounded by the poll interval. `"sql_peek"` remains
available for a role without `REPLICATION` or a connection that must route through
a pooler.

---

## 📤 Sinks

| Sink | Delivery contracts | Notes |
|---|---|---|
| **stdout** | — | Development / debugging |
| **file_jsonl** | at_least_once | Rotatable, append-only |
| **HTTP** | at_least_once | Batched, configurable retry |
| **Apache Kafka** | at_least_once · effectively_once | Pure-Rust client (krafka), idempotent + transactional producers, pipelined sends with per-record delivery confirmation and per-partition ordering, PK-keyed partitioning with per-table fallback, SASL + mTLS + OIDC |
| **Apache Iceberg** | at_least_once · effectively_once | A typed table per captured table, outbox events typed by JSON Schema, a dead-letter table for rows that do not fit, or one event-log table. REST catalog (OAuth2 token renewal) or S3 Tables, S3/GCS/ADLS storage, the table's own write properties and partition spec, optional snapshot expiry. [Iceberg sink](https://hupe1980.github.io/rustcdc/docs/iceberg/) |
| **Snowflake** | at_least_once · effectively_once | Snowpipe Streaming high-performance REST API; `flush` waits for the channel's offset token |
| **Databricks** (`zerobus`) | at_least_once | Unity Catalog Delta tables via Zerobus Ingest |
| **fan** | weakest child | Delivers each event to every child sink, each through its own `[[sink.sinks.transforms]]`; all must flush before the checkpoint advances |

---

## 📐 Codecs

Set per sink under `[sink.codec]`.

| `type` | Framing | Registry |
|---|---|---|
| `json` *(default)* | Raw JSON; compact-JSON primary key as the message key | — |
| `json_pretty` | Raw JSON, indented — for reading by eye | — |
| `avro` | Plain Avro binary | — |
| `protobuf` | Plain protobuf | — |
| `avro_confluent` | Confluent 5-byte header + Avro | ✅ |
| `json_schema_confluent` | Confluent 5-byte header + JSON, validated on encode | ✅ |
| `protobuf_confluent` | Confluent header + message-index path + protobuf | ✅ |
| `glue_avro` | AWS Glue 18-byte header + Avro | AWS Glue |
| `cloud_events` | CloudEvents 1.0 JSON envelope | — |
| `debezium_json` | Debezium's change-event JSON for PostgreSQL rows — experimental, [proven against Debezium Server](https://hupe1980.github.io/rustcdc/docs/debezium-json/) | — |

Registry-backed codecs speak the **Confluent Schema Registry** API (Confluent
Platform/Cloud, Karapace, Redpanda) or **Apicurio Registry v3**'s native API —
both emit Confluent framing, so consumers do not need to know which produced the
message. Define a registry once under `[registries.<name>]` and reference it with
`registry_ref`. With `auto_register = false` the encoder verifies that the
registered schema is the one it will write: Avro binary is positional and
untagged, so an id resolving to a different schema yields plausible-looking
wrong values rather than an error.

---

## 🎯 Delivery contracts

```toml
delivery_contract = "effectively_once"  # at_least_once | effectively_once
```

| Contract | Guarantee | Kafka | HTTP |
|---|---|---|---|
| `at_least_once` | The checkpoint advances after durable delivery. A crash can replay several batches, even with the default one-second interval. | ✅ | ✅ |
| `effectively_once` | A batch's records and its checkpoint commit together: in one Kafka transaction, or against the position the sink records at the destination (Snowflake's offset token, Iceberg's snapshot marker). A crash keeps both or neither. The Kafka route needs a transactional sink and `state.offset.backend = "kafka_topic"` on the same cluster. It must hold for **every** routed sink; anything that cannot deliver it is rejected at load, naming the sink. [How it works](https://hupe1980.github.io/rustcdc/docs/concepts/#3-delivery-contracts). | ✅ | ❌ |

---

## 🧩 Transforms

Rules run in order, gated by a `when` predicate on table / schema / operation.
Native actions cover the common shapes without leaving the config file:

| Action | What it does |
|---|---|
| `mask` | Redact, truncate, SHA-256, keyed **HMAC-SHA256**, or **AES-256-GCM encrypt/decrypt** fields by dotted path (`emails.*` covers a whole array) |
| `field_mapping` | Copy, rename, set literals, remove — optionally `strict`, so a renamed-away column is an error instead of a silently missing field |
| `outbox` | Unwrap the transactional-outbox pattern: an insert carrying `aggregate_id` / `event_type` / `payload` becomes the domain event it represents, keyed per aggregate |
| `unwrap` / `flatten` | Lift a nested object into the row |
| `filter` / `route` | Drop events, or rewrite `schema` / `table` to fan out |
| `metadata_projection` / `key_shaping` | Materialise source metadata or a deterministic key into the payload |

```toml
[[pipeline.transforms]]
name = "redact_pii"
  [pipeline.transforms.when]
  tables = ["users"]

  [[pipeline.transforms.actions]]
  type = "mask"
    [pipeline.transforms.actions.rules]
    email = { type = "redact", placeholder = "***" }
    ssn   = { type = "hmac_sha256", key = { env = "PII_HMAC_KEY" } }
```

Mask rules match by **exact** path, so a typo or a renamed column disables one
silently and the field keeps flowing in clear text. Every rule carries a hit
counter and the ones that never fired are named in a WARN at shutdown. Masking
keys must be `{ env = "VAR" }` or `{ file = "path" }` references — a literal in
the config file is rejected at load, because it makes every value it masked re-identifiable for as
long as that file exists.

### WASM modules

For anything the native actions do not cover, rustcdc embeds a **WebAssembly sandbox** directly in the transform pipeline. Write your logic in any language that compiles to `.wasm` — the runtime loads the module once at startup and calls it for every event across a pool of parallel instances.

**What you can do:**

| Pattern | Example |
|---|---|
| 🔏 Redact PII | Replace `email`, `ssn`, `card_number` with `***` |
| 🗑️ Drop events | Discard rows from `sessions` or `audit_log` tables |
| ➕ Enrich | Derive fields: `total = qty × unit_price` |
| 🔀 Re-route | Rewrite `schema`/`table` to fan out to different topics |
| 📦 Flatten JSONB | Expand a nested column into top-level fields |

**Supported languages:** Rust · AssemblyScript · TinyGo · C/C++ · any `wasm32-unknown-unknown` target

**Minimal Rust transform:**

```rust
#[no_mangle]
pub extern "C" fn transform(ptr: i32, len: i32) -> i64 {
    let mut event = read_json(ptr, len);
    // redact a field
    event["after"]["email"] = json!("***");
    // return 0 to drop, or packed (out_ptr << 32 | out_len) to emit
    write_json(event)
}
```

**Enable in `cdc.toml`:**

```toml
[pipeline.transform_runtime]
mode = "wasm"

  [pipeline.transform_runtime.wasm]
  module_path        = "/etc/rustcdc/redact_pii.wasm"
  timeout_ms         = 50
  max_memory_bytes   = 8388608   # 8 MiB
  instance_pool_size = 4         # parallel instances
```

Every module runs in a **deterministic sandbox** — no network, no filesystem, no side effects. `timeout_ms` interrupts a call that runs too long, so a runaway transform cannot stall the pipeline.

→ [WASM transforms guide](https://hupe1980.github.io/rustcdc/docs/transforms/)

---

## 🛠️ CLI

For a new config on a development build or offline, run
`rustcdc init --offline --state-dir ./state`. Taplo reads the generated
`rustcdc.schema.json` beside `cdc.toml`. Without `--offline`, both profiles link
to the release tag. For an existing config, run `rustcdc config-schema > rustcdc.schema.json`
beside it and set its first line to `#:schema ./rustcdc.schema.json`.
Run `rustcdc validate-config -c cdc.toml` for policy checks.

```
rustcdc --config-file <FILE> <COMMAND>

  config-schema        Print the embedded v1 editor schema to stdout
  init                 Generate a starter config file (dev/prod profile)
  run                  Start the CDC pipeline
  dry-run              Validate config and connectivity without writing
  init-state           Provision a new Kafka, PostgreSQL or Redis checkpoint
  migrate-state        Migrate state from one backend to another
  validate-config      Parse and validate the config file; exit 0 if valid
  doctor pipeline      Inspect source prerequisites, Kafka destinations and remote offsets
  doctor state         Check PostgreSQL or Redis checkpoint availability
  inspect-checkpoint   Print the current checkpoint offset
  replay               Replay events from a saved JSONL file
  status               Query runtime status via the admin API
  snapshot             Backfill tables on a running instance, without a restart
  webhook-keygen       Mint a Standard Webhooks signing key for the HTTP sink
```

```bash
# Backfill a table added to the publication after the pipeline started.
# No restart, and the live stream is never paused.
rustcdc snapshot public.invoices   # presents $RUSTCDC_ADMIN_WRITE_TOKEN
```

---

For PostgreSQL, MySQL, MariaDB or SQL Server → Kafka or JSONL use `rustcdc doctor pipeline -c cdc.toml --json`.
For JSONL, check `sink.file` for the path and `sink.route` for route coverage. A path
pass leaves write access unverified. Use one writer per regular file in a trusted directory.
For binlog sources, verify full images and metadata, direct global replication
rights and readable coordinates. Check writer sessions and tables hidden from this account separately.
For SQL Server, check metadata grants, selected captures and their minimum LSNs.
[Broker support follows Krafka](../../site/content/docs/supported-versions.md).
Kafka receives expected names derived from selected tables, potentially across multiple databases.
For Kafka and Redpanda, inspect `topics.write` on each destination. The check requests
operations through either broker API. A denial fails the check. If the broker omits
permissions, verify WRITE separately even when visibility passes.
The command returns an ordered array of checks and exits nonzero for any failed, unknown or
unsupported result. It never initializes a producer or creates a slot.
Read each `sink.topic` finding. The default comes first. Each subsequent
`route_index` points into `pipeline.routes` starting at zero. Check
`topics.missing` and `topics.render_errors` together. An unknown selection
cannot establish template coverage. [See the limits](../../site/content/docs/operations.md#doctor-kafka).
For PostgreSQL, inspect `source.tables`, `source.replica_identity` and
`source.projection`. The table summary points to the first unmatched include by
zero-based index. With startup tables, `source.snapshot` checks publication membership,
stream selection and primary keys. Use `snapshot_index` to locate the first mismatch.
Choose either `snapshot_tables` or `[incremental_snapshot]`, even for on-demand use.
A filtered publication needs review even when the filter is intentional.
For failover, inspect `source.failover` on both endpoints. A synchronized standby
copy can pass its local sync checks while `source.slot` blocks capture until promotion.
[Verify the standby separately](../../site/content/docs/operations.md#doctor-failover).
For a planned handover, `postgres_slot_active` means the current consumer still holds
the slot. Wait for release, then recheck. An idle slot alone cannot establish continuity.
Check
[coverage and limits](../../site/content/docs/operations.md#doctor-pipeline) before automating startup.

Run `rustcdc doctor state --config-file cdc.toml --json` before a handover.
[Read the status codes](https://hupe1980.github.io/rustcdc/docs/operations/#doctor-state)
to distinguish an active lease from missing state. The probe never takes ownership.

## 🐳 Docker

```bash
# Latest (multi-arch: linux/amd64 + linux/arm64)
docker pull ghcr.io/hupe1980/rustcdc-server:latest

# Pin to a specific version
docker pull ghcr.io/hupe1980/rustcdc-server:0.28.0
```

Images are built on distroless/cc (no shell, no package manager), signed with SLSA provenance, and include a software bill of materials (SBOM). [See the Dockerfile](../../Dockerfile) for build details.

---

## Load testing

Kafka targets 256 KiB per partition with zero linger. To test a smaller memory
footprint, set `batch_size = 16384` in the Kafka sink. Compare [burst throughput
and p99 latency](https://hupe1980.github.io/rustcdc/docs/performance/#batch-bytes)
at your partition count before choosing a value.

Run `scripts/sustained-load.sh smoke` from the repository root with Docker.
Use the [rate ladder and outage trial](https://hupe1980.github.io/rustcdc/docs/performance/#sustained-load)
to check whether delivery keeps up and how quickly backlog clears after Kafka resumes.
The harness creates private, disposable services and accepts no deployment configuration.
Check `prepare_us_per_row`, `send_us_per_row` and `flush_us_per_row` to see which
stage to investigate first. These times overlap.

## 🔭 Observability

| Signal | How |
|---|---|
| **Prometheus metrics** | `GET /metrics` on the admin port (requires the admin read token) |
| **OTLP traces** | `otlp_endpoint` in `[observability]` (gRPC or HTTP) |
| **OTLP metrics** | Same or separate `otlp_metrics_endpoint` |
| **Structured logs** | `log_format = "json"` → ships to any log aggregator |
| **SLO alert rules** | [monitoring/rustcdc_slo_alerts.yml](../../monitoring/rustcdc_slo_alerts.yml) — `promtool`-validated |
| **OpenAPI** | `GET /openapi.json` (unauthenticated) serves an OpenAPI 3.1 document of the admin API; a test fails the build if it and the router disagree |
| **Kafka OAuth health** | `rustcdc_sink_kafka_oauth_token_fetch_failures_total` and `..._expiry_epoch_ms` — a failing OIDC refresh loop is otherwise indistinguishable from an unreachable broker |

---

## 🔒 Security

- **Ed25519-signed audit trail** — every admin action is signed when `admin.audit_signing_key` is set
- **Token-manifest auth** — rotate tokens without restarting
- **Per-IP rate limiting** — configurable RPS + burst on the admin API
- **IP pseudonymisation** — salted SHA-256 pseudonymisation of actor IPs (on by default)
- **Field-level masking** — keyed HMAC-SHA256 pseudonymisation and AES-256-GCM encryption bound to `table + path`, so a value relocated to another column fails authentication instead of decrypting as authentic
- **Kafka SASL** — PLAIN, SCRAM-SHA-256/512, OAUTHBEARER (with a built-in OIDC `client_credentials` provider whose token every connection shares and which is renewed before it expires), AWS MSK IAM (credentials from the AWS SDK chain, SSO included, shared by every connection and renewed before they expire) — every mechanism composes with TLS, so `sasl_ssl` + SCRAM-SHA-512 (the default on Redpanda Cloud, Aiven and Strimzi) is a supported combination
- **mTLS with hot reload** — client certificates re-read on an interval (KIP-1288), so a rotated cert does not need a restart
- **Secrets are references, never literals** — registry credentials, SASL passwords and masking keys must be `{ env = "VAR" }` or `{ file = "path" }` (a mounted secret); a literal in the config file is rejected at load
- **`GET /config`** — the configuration this instance is *actually* running, after env-var layering and migration, with three independent redaction rules: enumerated paths, secret-looking key names (separator-insensitive, so `x-api-key` matches), and a value-driven URL rule that strips userinfo *and* secret-named query parameters under any key. Held by a property test that generates names rather than listing them
- **Control-plane panic guard** — a panic in any admin handler becomes a logged `500`, not a bare connection reset; the payload never reaches the caller
- **TLS everywhere** — admin API and all outbound connections use rustls (no OpenSSL). A TLS-configured source is TLS on *every* connection, including the replication-slot lag sampler; a server with `ssl = off` fails the connection rather than silently downgrading it
- **No `unsafe` anywhere** — every crate root carries `#![forbid(unsafe_code)]`, which no inner `#[allow]` can override, and [an architecture guard](https://hupe1980.github.io/rustcdc/docs/engineering/) fails the build if one drops it. Tests that need an environment variable get it from `.cargo/config.toml` rather than `std::env::set_var`

---

## 🧪 Development

After editing config types, refresh the embedded editor schema and review the diff.

```bash
cargo test -p rustcdc-server --lib --all-features regenerate_editor_schema -- --ignored
python3 scripts/check-config-schema.py
```

For intentional removals or type changes, copy each reported field path in backticks
into the newest CHANGELOG section and explain how to migrate. The comparison covers
field names and types. Cross-field policy changes need separate loader tests.

```bash
# What CI fails a pull request on, minus Docker: fmt, clippy, tests, policy
cargo xtask gate

# Audit licenses and duplicate dependencies (--all-features matches CI and the
# published image; a narrower run reports the duplicate skips as unnecessary)
cargo deny check --all-features

# Throughput (real batch path; saves/compares a criterion baseline)
cargo xtask bench -p rustcdc-server --bench throughput -- --save-baseline main

# End-to-end against a real PostgreSQL (manages its own container; needs Docker)
RUSTCDC_INTEGRATION=1 cargo test -p rustcdc-server --all-features --test integration_postgres -- --test-threads=1

# Specific suites
cargo test -p rustcdc-server --all-features --test config_roundtrip
cargo test -p rustcdc-server --all-features --test sink_conformance
cargo test -p rustcdc-server --all-features --test wasm_transform
```

---

## 📄 License

Licensed under either of

- [Apache License 2.0](../../LICENSE-APACHE)
- [MIT License](../../LICENSE-MIT)

at your option.
