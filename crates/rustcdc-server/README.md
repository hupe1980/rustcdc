# rustcdc-server

[![CI](https://github.com/hupe1980/rustcdc/actions/workflows/ci.yml/badge.svg)](https://github.com/hupe1980/rustcdc/actions/workflows/ci.yml)
[![GHCR](https://img.shields.io/badge/ghcr.io-hupe1980%2Frustcdc--server-blue?logo=docker)](https://github.com/hupe1980/rustcdc/pkgs/container/rustcdc-server)
[![Rust 1.97.0+](https://img.shields.io/badge/rust-1.97.0%2B-orange?logo=rust)](https://www.rust-lang.org)
[![License: Apache 2.0 / MIT](https://img.shields.io/badge/license-Apache%202.0%20%2F%20MIT-green)](#license)

**A change data capture server configured with one TOML file.** It streams row changes from
PostgreSQL, MySQL, MariaDB and SQL Server to Kafka, Apache Iceberg, Snowflake, Databricks, HTTP or
files. It is one binary, `rustcdc`, or a container image.

<a href="../../site/static/console/health-light.webp"><picture>
  <source srcset="../../site/static/console/health-dark.webp" media="(prefers-color-scheme: dark)">
  <img src="../../site/static/console/health-light.webp" alt="Console health page: whether the pipeline is working, and who can fix it when it is not" width="100%">
</picture></a>

**[Getting started](https://hupe1980.github.io/rustcdc/docs/getting-started/)** ·
**[Configuration](https://hupe1980.github.io/rustcdc/docs/configuration/)** ·
**[Operations](https://hupe1980.github.io/rustcdc/docs/operations/)** ·
**[Runbook](https://hupe1980.github.io/rustcdc/docs/runbook/)**

To write the sink in your own Rust process, use the [library](../rustcdc/README.md).

## Quick start

The [demo](../../demo/README.md) runs with Docker alone, against a seeded PostgreSQL. The first run
builds the server:

```bash
docker compose -f demo/compose.yml up --build
```

For your own database, install the binary (macOS on Apple Silicon, Linux on x86_64 or arm64), or use
`ghcr.io/hupe1980/rustcdc-server:0.30.0` (linux/amd64, linux/arm64):

```bash
brew install hupe1980/tap/rustcdc
```

Write `cdc.toml`, or generate it with `rustcdc init`:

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
create_replication_slot_if_missing = true   # first run only; create the slot yourself in production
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

```bash
export POSTGRES_PASSWORD="mysecret"
rustcdc validate-config   # reads ./cdc.toml, or -c FILE
rustcdc run
```

[Getting started](https://hupe1980.github.io/rustcdc/docs/getting-started/) has the PostgreSQL setup, the Docker command and a production
checklist. Kafka, PostgreSQL and Redis checkpoints need `rustcdc init-state` once.

## Sinks and delivery

| Sink | `at_least_once` | `effectively_once` | Notes |
|---|---|---|---|
| Apache Kafka | yes | yes, transactional | The position must be stored on the same cluster |
| Apache Iceberg | yes | yes | [Typed tables](https://hupe1980.github.io/rustcdc/docs/iceberg/) or one event log |
| Snowflake | yes | yes | Snowpipe Streaming |
| Databricks | yes | no | Unity Catalog Delta tables through Zerobus Ingest (`zerobus`) |
| HTTP | yes | no | Batched, with retries and signed requests |
| JSON Lines files | yes | no | Rotating |
| stdout | yes | no | For development |
| Fan-out | yes | no | Every child must accept a batch before the position moves |

- `at_least_once` can repeat every event since the last saved position after a crash.
- `effectively_once` commits a batch and its position together. The loader refuses it for a sink that
  cannot do it. [How it works, and its limits](https://hupe1980.github.io/rustcdc/docs/concepts/#3-delivery-contracts)

Routes send tables to different sinks. The Kafka and HTTP sinks have a [codec](https://hupe1980.github.io/rustcdc/docs/configuration/): JSON, Avro,
Protobuf or CloudEvents, with Confluent, Apicurio or AWS Glue registries. The
[Debezium-compatible JSON](https://hupe1980.github.io/rustcdc/docs/debezium-json/) codec for PostgreSQL rows is experimental.

## Connector maturity

Versions: [Supported versions](https://hupe1980.github.io/rustcdc/docs/supported-versions/).

| Source | Tested in CI against a real server |
|---|---|
| PostgreSQL | Library and server binary |
| MySQL | Library and server binary |
| MariaDB | Library only |
| SQL Server | Library only |

| Sink | Tested in CI against |
|---|---|
| Kafka | Apache Kafka and Redpanda |
| stdout, JSON Lines | The real output, with injected crashes |
| Iceberg | A REST catalog with an S3-compatible store, including a kill between commit and checkpoint. S3 Tables is not run |
| HTTP | Local receivers in the test process |
| Snowflake | A local fake of the Snowpipe Streaming API; no account |
| Databricks | An in-process fake built from the SDK's gRPC contract; no workspace |

## Snapshots

A blocking snapshot copies tables before streaming. An incremental snapshot reads them in chunks while
changes keep streaming, writes nothing to the source, and continues after a restart. To add a table to a
running server:

```bash
rustcdc snapshot public.invoices   # uses $RUSTCDC_ADMIN_WRITE_TOKEN
```

This needs an `[incremental_snapshot]` section, with `tables = []` for none at startup. On MariaDB, and on MySQL without
GTID mode, a row changed while its chunk is read can arrive with its older value last
([why](https://hupe1980.github.io/rustcdc/docs/architecture/#the-low-watermark-is-not-the-whole-bracket)).

## Transforms

Rules mask, filter, rename, route, flatten and unwrap events, and turn outbox rows into events. A
[WASM module](https://hupe1980.github.io/rustcdc/docs/transforms/) covers the rest.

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

A mask rule with a misspelt column masks nothing. Check it with example events, offline and without the
key:

```bash
rustcdc test tests.toml -c cdc.toml
```

`rustcdc test` compares what each destination would receive with what the file expects. It does not run
WASM modules ([test file format](https://hupe1980.github.io/rustcdc/docs/transforms/#5-testing-transforms)). At runtime,
`rustcdc_transform_rules_unmatched` reports rules that never matched.

## Commands

| Command | What it does |
|---|---|
| `init` | Write a starter configuration (`--profile dev` or `prod`; `--offline` adds the editor schema) |
| `validate-config` | Check the configuration without connecting |
| `test` | Check transforms and routes against example events, offline |
| `doctor pipeline` | Check the live source and destinations without starting capture ([coverage](https://hupe1980.github.io/rustcdc/docs/operations/#doctor-pipeline)) |
| `doctor state` | Check a PostgreSQL or Redis checkpoint without taking its lease |
| `init-state` | Create a new Kafka, PostgreSQL or Redis checkpoint |
| `run` | Start the pipeline |
| `status`, `snapshot` | Ask a running server for its status, or to snapshot tables |
| `dry-run` | Send made-up events to the real sink |
| `replay` | Deliver events from a JSON Lines file |
| `inspect-checkpoint`, `migrate-state` | Read or move saved state |
| `config-schema` | Print the JSON Schema for [your editor](https://hupe1980.github.io/rustcdc/docs/configuration/#editor-schema) |
| `webhook-keygen` | Create a signing key for the HTTP sink |

## Operating it

- **Console** at `/ui`: health, snapshots, activity and lineage. When the pipeline stalls it says who can
  fix it ([console](https://hupe1980.github.io/rustcdc/docs/console/)).
- **Probes** `/livez` and `/readyz`, Prometheus `/metrics`, OTLP traces and metrics,
  [alert rules](../../monitoring/rustcdc_slo_alerts.yml), and [OpenLineage](https://hupe1980.github.io/rustcdc/docs/lineage/) events.
- **Dead-letter queue**, off by default: a file, a Kafka topic or Amazon SQS.
- **Security**: connections use TLS unless you set `plaintext`. An admin address beyond loopback requires
  TLS and tokens. A secret written into the file is refused; use `{ env = "…" }` or `{ file = "…" }`
  ([security](https://hupe1980.github.io/rustcdc/docs/security/)).
- **Image**: distroless, non-root, with SLSA provenance and an SBOM.

## Building from source

You need Rust 1.97.0+, `cmake`, `clang` and `perl`. Run this from the repository root:

```bash
cargo build -p rustcdc-server --release --locked --all-features
```

Connectors are cargo features. The default is PostgreSQL; `--features mysql` (with MariaDB) and
`--features sqlserver` add the others. The console needs `cargo xtask console` first.

After changing a configuration type, regenerate the editor schema and review the difference:

```bash
cargo test -p rustcdc-server --lib --all-features regenerate_editor_schema -- --ignored
python3 scripts/check-config-schema.py
```

For a removed or retyped field, name its reported path in backticks in the newest CHANGELOG section with
the migration.

## License

[MIT](../../LICENSE-MIT) or [Apache-2.0](../../LICENSE-APACHE), at your option.
