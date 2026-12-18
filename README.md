# rustcdc

[![crates.io](https://img.shields.io/crates/v/rustcdc.svg)](https://crates.io/crates/rustcdc)
[![docs.rs](https://img.shields.io/docsrs/rustcdc)](https://docs.rs/rustcdc)
[![CI](https://github.com/hupe1980/rustcdc/actions/workflows/ci.yml/badge.svg)](https://github.com/hupe1980/rustcdc/actions/workflows/ci.yml)
[![Rust 1.97.0+](https://img.shields.io/badge/rust-1.97.0%2B-orange?logo=rust)](https://www.rust-lang.org)
[![License](https://img.shields.io/crates/l/rustcdc.svg)](#license)

**rustcdc streams row changes from PostgreSQL, MySQL, MariaDB and SQL Server.**
Run the CDC server to deliver events to Kafka, Apache Iceberg, Snowflake, Databricks,
HTTP or files. Embed the Rust library to use a custom sink or read from Snowflake.

📖 **[Documentation](https://hupe1980.github.io/rustcdc/)** ·
🚀 **[Server quickstart](https://hupe1980.github.io/rustcdc/docs/getting-started/)** ·
🔧 **[Library guide](https://hupe1980.github.io/rustcdc/docs/embedding/)** ·
📦 **[API reference](https://docs.rs/rustcdc)**

## Two ways to run it

| Component | Use it when you need | Distribution |
|---|---|---|
| [rustcdc-server](crates/rustcdc-server/) | TOML configuration, built-in sinks, metrics and an [operator console](https://hupe1980.github.io/rustcdc/docs/console/) | [Container](https://github.com/hupe1980/rustcdc/pkgs/container/rustcdc-server) |
| [rustcdc](crates/rustcdc/) | Control over polling, delivery and acknowledgements in your Rust process | [Crate](https://crates.io/crates/rustcdc) |

```bash
# The server, against a seeded PostgreSQL, streaming to your terminal
# (the console is at https://localhost:8080/ui)
docker compose -f demo/compose.yml up --build

# The server binary, via Homebrew (macOS Apple Silicon, Linux x86_64 / arm64)
brew install hupe1980/tap/rustcdc

# The library, in your own project
cargo add rustcdc --features postgres
```

The Homebrew formula installs the release binary built with every connector and sink.

The server's [console](https://hupe1980.github.io/rustcdc/docs/console/) at `/ui` answers *is it
working, and if not, who can fix it?* in one sentence:

<p>
<a href="site/static/console/health-light.webp"><picture>
  <source srcset="site/static/console/health-dark.webp" media="(prefers-color-scheme: dark)">
  <img src="site/static/console/health-light.webp" alt="Health: the pipeline is capturing; the source → rustcdc → destination strip, throughput and the last batch" width="49%">
</picture></a>
<a href="site/static/console/stalled-health-light.webp"><picture>
  <source srcset="site/static/console/stalled-health-dark.webp" media="(prefers-color-scheme: dark)">
  <img src="site/static/console/stalled-health-light.webp" alt="A stall: the destination keeps refusing a batch, its hop is lit, and restarting will not help" width="49%">
</picture></a>
</p>

## Edit a server configuration

For a new config on a development build or offline, run
`rustcdc init --offline --state-dir ./state`. Taplo reads the generated
`rustcdc.schema.json` beside `cdc.toml`. Without `--offline`, both profiles link
to the release tag. For an existing config, run `rustcdc config-schema > rustcdc.schema.json`
beside it and set its first line to `#:schema ./rustcdc.schema.json`.
Run `rustcdc validate-config -c cdc.toml` for policy checks.

## Repository layout

| Path | What it is |
|---|---|
| [`crates/rustcdc/`](crates/rustcdc/) | The library. Published to crates.io |
| [`crates/rustcdc-server/`](crates/rustcdc-server/) | The server binary and container image. Not published to crates.io |
| [`crates/crash-workers/`](crates/crash-workers/) | Binaries the process-crash suites spawn as separate processes; a test cannot `SIGKILL` itself |
| [`crates/xtask/`](crates/xtask/) | Repository automation. `cargo xtask <task>` is the one entry point |
| [`site/`](site/) | The documentation site, built with Zola. Server and library guides both live under `/docs/` |
| [`demo/`](demo/) | A self-contained Compose stack running the server against a seeded database |
| [`docker/`](docker/) | The library's example stack and its Dockerfile |
| [`monitoring/`](monitoring/) | Prometheus SLO alert rules, checked against the metrics the server actually emits |
| [`scripts/`](scripts/) | The shell gates `cargo xtask` dispatches to and CI runs |
| [`AGENTS.md`](AGENTS.md) | What a coding agent needs to know before changing this repository: the priorities, the gates to run, and the standing rules |

Every command runs from the repository root. `cargo build` builds both crates;
`-p rustcdc` and `-p rustcdc-server` address one.

## Delivery guarantees

- **`at_least_once`** — a crash can replay everything delivered since the last durable
  checkpoint. Slow operations can extend the default one-second interval. Use a stable
  key to make repeat deliveries safe.
- **`effectively_once`** — a batch's records and its checkpoint commit together: in one
  Kafka transaction, or against a destination-side offset token where the sink offers one.
  A crash keeps both or neither. A configuration that cannot deliver it is rejected at
  startup; [the limits](https://hupe1980.github.io/rustcdc/docs/concepts/#3-delivery-contracts)
  are written down.

For PostgreSQL or Redis checkpoints, initialize each new pipeline once with
`rustcdc init-state --config-file cdc.toml`. Ownership protects checkpoint writes on
one primary. A destination can still receive duplicates after takeover. Read the
[recovery guide](site/content/docs/operations.md#remote-checkpoint-recovery) before switching formats.

Before starting PostgreSQL, MySQL, MariaDB or SQL Server → Kafka or JSONL, run
`rustcdc doctor pipeline --config-file cdc.toml` to [inspect the source, destinations and remote offsets](site/content/docs/operations.md#doctor-pipeline).
For [JSONL files](site/content/docs/operations.md#doctor-file) it inspects path structure without creating output. Check write permissions separately.
For [binlog sources](site/content/docs/operations.md#doctor-binlog) it checks server defaults,
direct replication grants and access to log coordinates. Verify session overrides separately.
For [SQL Server](site/content/docs/operations.md#doctor-sqlserver) it checks CDC metadata, capture selection and readable LSN floors.
For PostgreSQL it identifies unmatched table selectors, missing replica identities and
publication filters that need review. For Kafka it checks the default sink and each route,
including row topics rendered from visible tables. For binlog sources these can span databases.
A missing topic, denied topic WRITE or shadowed route fails the check. On Kafka and
Redpanda, inspect [`topics.write`](site/content/docs/operations.md#doctor-kafka)
for each destination. A visible topic can still have an unknown WRITE grant.
For a PostgreSQL startup snapshot, check
`source.snapshot` for the first table missing from the selected stream or lacking a primary key. The slot check requires an idle, persistent `pgoutput` slot in the selected database
with no observed invalidation. Verify actual delivery and checkpoint continuity separately.

For PostgreSQL 17+ failover, set `failover_slot = true` to require the flag on the
existing slot. Run [failover diagnostics](site/content/docs/operations.md#doctor-failover)
against both endpoints. A primary alone cannot prove the standby has caught up.

Check whether a PostgreSQL or Redis checkpoint is held before a handover with
`rustcdc doctor state --config-file cdc.toml --json`. A [passing check](site/content/docs/operations.md#doctor-state)
does not reserve a lease or verify write access.

## Status

**Pre-1.0.** The public API may still change; minor versions may contain breaking changes,
and each one is listed in [CHANGELOG.md](CHANGELOG.md) with the migration it requires.

Validated by library and server unit tests, compiled documentation samples,
deterministic-replay golden fixtures and container-backed integration suites against real
PostgreSQL, MySQL, MariaDB, SQL Server, Apicurio, Redpanda, Apache Kafka and an Iceberg REST
catalog — every database release inside its vendor's support window
([Supported versions](https://hupe1980.github.io/rustcdc/docs/supported-versions/)).

## Building it

Rust 1.97.0+, and a C toolchain for the server's dependency graph (`cmake`, `clang`,
`perl`, `pkg-config`). Every command runs from the repository root.

```bash
cargo build         # both crates
cargo xtask gate    # what CI fails a pull request on, minus Docker
cargo xtask         # every task, listed
cargo xtask bench   # benchmarks (never plain `cargo bench`)
```

### Test Kafka permissions locally

Choose an unused loopback port and set `RUSTCDC_TEST_BROKER` to `kafka` or `redpanda`.
The suite shares one disposable broker across tests. If the fixture name is taken, choose
another port. Remove only the container started by your run.

```bash
RUSTCDC_INTEGRATION=1 RUSTCDC_TEST_BROKER=kafka RUSTCDC_TEST_KAFKA_PORT=29164 \
  cargo test -p rustcdc-server --all-features --test integration_kafka -- --test-threads=1
```

The example names the container `rustcdc-integration-kafka-29164`. The default port is 19092.

### Measure PostgreSQL to Kafka

Run `cargo xtask pipeline-bench --smoke` with Docker to verify both delivery contracts.
The Kafka data sink targets 256 KiB per partition with zero linger. On the
[one-partition insert benchmark](site/content/docs/performance.md#batch-bytes),
it delivered 26,077–42,757 distinct inserts/s at least once and 27,279–27,749
effectively once. These are local burst rates. For a release build, use
`cargo xtask pipeline-bench`. Save `target/pipeline-bench.json`
before the next run. The [comparison guide](site/content/docs/performance.md#trying-a-setting)
shows how to vary batch bytes and the acknowledgement window while holding partition
count fixed. Compare distinct rows per second alongside p99 latency and duplicates.

To test a fixed arrival rate, run `scripts/sustained-load.sh smoke` from the repository root.
Use [the full matrix](site/content/docs/performance.md#sustained-load) to compare checkpoint
intervals, Kafka batch sizes and recovery while writes continue. Each run keeps its own
evidence under `target/`.

## Security

Report a vulnerability privately, as [SECURITY.md](SECURITY.md) describes.

## License

Licensed under either of:

- MIT license ([LICENSE-MIT](LICENSE-MIT))
- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))

at your option.
