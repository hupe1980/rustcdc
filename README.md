# rustcdc

[![crates.io](https://img.shields.io/crates/v/rustcdc.svg)](https://crates.io/crates/rustcdc)
[![docs.rs](https://img.shields.io/docsrs/rustcdc)](https://docs.rs/rustcdc)
[![CI](https://github.com/hupe1980/rustcdc/actions/workflows/ci.yml/badge.svg)](https://github.com/hupe1980/rustcdc/actions/workflows/ci.yml)
[![Rust 1.97.0+](https://img.shields.io/badge/rust-1.97.0%2B-orange?logo=rust)](https://www.rust-lang.org)
[![License](https://img.shields.io/crates/l/rustcdc.svg)](#license)

**rustcdc is change data capture (CDC) in Rust.** It reads row changes from PostgreSQL, MySQL,
MariaDB and SQL Server and delivers them to Kafka, Apache Iceberg, Snowflake, Databricks, HTTP or
files. It needs no JVM and no Kafka Connect.

**[Documentation](https://hupe1980.github.io/rustcdc/docs/)** ·
**[Get started](https://hupe1980.github.io/rustcdc/docs/getting-started/)** ·
**[Embed the library](https://hupe1980.github.io/rustcdc/docs/embedding/)** ·
**[Compare](https://hupe1980.github.io/rustcdc/docs/library-parity-matrix/)**

| | Use it when | Get it |
|---|---|---|
| [Server](crates/rustcdc-server/) | You want a running pipeline from one TOML file, with metrics and a [console](https://hupe1980.github.io/rustcdc/docs/console/) | [Container](https://github.com/hupe1980/rustcdc/pkgs/container/rustcdc-server) or Homebrew |
| [Library](crates/rustcdc/) | You write the sink in your own Rust process, or read from Snowflake | [Crate](https://crates.io/crates/rustcdc) |

## Try it

See changes from a seeded PostgreSQL in your terminal. This needs only Docker; the first run builds
the server:

```bash
docker compose -f demo/compose.yml up --build
```

Install the server (macOS on Apple Silicon, Linux on x86_64 or arm64) and write a configuration:

```bash
brew install hupe1980/tap/rustcdc
rustcdc init --output cdc.toml --state-dir ./state
rustcdc validate-config -c cdc.toml   # check the file
rustcdc run -c cdc.toml               # start the pipeline
```

Or add the library to a project:

```bash
cargo add rustcdc --features postgres
```

## Test a pipeline before it runs

`rustcdc test` runs example events through your transforms and routes and compares what each
destination would receive. It reads no secret and opens no connection, so it runs in a pull request:

```toml
[[tests]]
name = "an e-mail address never leaves"

  [tests.event]
  table       = "public.customers"
  op          = "insert"
  primary_key = ["id"]
  after       = { id = "1", email = "alice@example.com" }

  [[tests.expect]]
  sink   = "sink"
  masked = ["email"]
```

```bash
rustcdc test tests.toml -c cdc.toml
```

It does not run WASM modules or contact a destination
([more](https://hupe1980.github.io/rustcdc/docs/transforms/#5-testing-transforms)). `rustcdc doctor pipeline -c cdc.toml` checks the live
source and destinations ([what it covers](https://hupe1980.github.io/rustcdc/docs/operations/#doctor-pipeline)).

## What happens after a crash?

- **`at_least_once`** (default): nothing is lost, and every event since the last saved position can
  arrive again. Write with a stable key so that a repeat changes nothing.
- **`effectively_once`**: a batch and its position commit together. This needs transactional Kafka
  with the position on the same cluster, Snowflake or Iceberg. Other configurations are refused at
  startup. [The limits](https://hupe1980.github.io/rustcdc/docs/concepts/#3-delivery-contracts)

When the pipeline stalls, the console says who can fix it and whether a restart would help:

<p>
<a href="site/static/console/health-light.webp"><picture>
  <source srcset="site/static/console/health-dark.webp" media="(prefers-color-scheme: dark)">
  <img src="site/static/console/health-light.webp" alt="Console health page: the pipeline is capturing, with source, rustcdc and destination, throughput and the last batch" width="49%">
</picture></a>
<a href="site/static/console/stalled-health-light.webp"><picture>
  <source srcset="site/static/console/stalled-health-dark.webp" media="(prefers-color-scheme: dark)">
  <img src="site/static/console/stalled-health-light.webp" alt="Console during a stall: the destination refuses a batch and is highlighted, and restarting will not help" width="49%">
</picture></a>
</p>

## Status

**Pre-1.0.** A minor version can contain breaking changes; [CHANGELOG.md](CHANGELOG.md) lists each
with its migration. Container suites run against the PostgreSQL, MySQL LTS, MariaDB LTS and SQL Server
releases in [vendor support](https://hupe1980.github.io/rustcdc/docs/supported-versions/). The Snowflake source and the HTTP, Snowflake and
Databricks sinks are tested against local substitutes, not the real service
([connector maturity](crates/rustcdc-server/#connector-maturity)).

## Development

You need Rust 1.97.0+, `cmake`, `clang`, `perl` and `pkg-config`. Run every command from the repository
root. The container suites need Docker and are described in [AGENTS.md](AGENTS.md).

```bash
cargo build         # library and server
cargo xtask gate    # what CI fails a pull request on, except the container suites
cargo xtask         # list every task
```

| Path | What it is |
|---|---|
| [`crates/`](crates/) | The library, the server, the crash-test workers and `xtask` |
| [`site/`](site/) | The documentation site |
| [`demo/`](demo/) | The Compose demo |
| [`docker/`](docker/) | The library's example stack |
| [`monitoring/`](monitoring/) | Prometheus alert rules |
| [`scripts/`](scripts/) | The gates that `cargo xtask` and CI run |

Report a vulnerability as [SECURITY.md](SECURITY.md) describes.

## License

[MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.
