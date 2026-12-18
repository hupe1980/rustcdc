+++
title = "Getting started"
description = "Install the rustcdc server with Homebrew, Cargo or Docker, configure PostgreSQL logical replication, and stream your first row change in about ten minutes."
weight = 10
+++

> [!TIP]
> To see it working before configuring anything, run the
> [self-contained demo](https://github.com/hupe1980/rustcdc/blob/main/demo/README.md).
> It streams live PostgreSQL changes to your terminal in under two minutes:
> `cd demo && docker compose up`

To start with rustcdc, install the `rustcdc` binary (Homebrew, Cargo or Docker), give a
replication user access to your database, write a `cdc.toml`, and run `rustcdc run`. You need
a database you can enable replication on, and either Rust or Docker. This page uses PostgreSQL
and the stdout sink; the [connector guides](@/docs/connectors/_index.md) cover MySQL, MariaDB and
SQL Server.

## How do I install rustcdc with Homebrew?

On macOS (Apple Silicon) and Linux (x86_64, arm64):

```bash
brew install hupe1980/tap/rustcdc
rustcdc --version
```

The formula installs the release binary built with every connector and sink.

## How do I build the binary from source?

Requires Rust 1.97.0 or later (`rustup update stable`).

```bash
git clone https://github.com/hupe1980/rustcdc
cd rustcdc
cargo build --release --locked
sudo cp target/release/rustcdc /usr/local/bin/
rustcdc --version
```

Building from source needs `cmake`, `clang` and `perl` on the build host — they are
required by `aws-lc-sys`, the cryptography backend used for TLS.

### Which connectors does a build include?

**A source build captures PostgreSQL only.** Connectors are cargo features, and the
default is `postgres`:

| Feature | Connectors | Default |
|---|---|---|
| `postgres` | PostgreSQL logical replication | **yes** |
| `mysql` | MySQL and MariaDB binlog | no |
| `sqlserver` | SQL Server CDC | no |

```bash
# MySQL and MariaDB instead of PostgreSQL
cargo build --release --locked --no-default-features --features mysql

# Everything
cargo build --release --locked --all-features
```

Sinks, codecs and schema registries are always built in. At least one connector is required;
a build with none fails to compile. A connector you leave out is a driver you do not link,
audit or patch, and a config naming a connector the binary lacks is rejected at startup with
the feature to rebuild with.

**The container image is built with `--all-features`** and carries every connector, so
none of this applies if you deploy the image.


## How do I run rustcdc with Docker?

The official image is multi-arch (`linux/amd64`, `linux/arm64`), runs as a
non-root user, and is based on `distroless/cc` — no shell, no package manager.

### Pull

```bash
docker pull ghcr.io/hupe1980/rustcdc-server:latest
```

### Verify

```bash
docker run --rm ghcr.io/hupe1980/rustcdc-server:latest --version
```


## How do I prepare PostgreSQL?

rustcdc reads from the PostgreSQL logical replication stream. You need a replication user,
and — before PostgreSQL 19 — `wal_level = logical`. **On 19 and later, skip step 1**: the default
`wal_level = replica` is enough, and the server enables logical decoding itself when rustcdc
creates its slot, without a restart.

```sql
-- 1. PostgreSQL 18 and earlier only: enable logical replication (requires
--    superuser; needs a server restart if wal_level was not already "logical")
ALTER SYSTEM SET wal_level = logical;
SELECT pg_reload_conf();   -- confirm with: SHOW wal_level;

-- 2. Create a dedicated replication user
CREATE USER cdc_user WITH REPLICATION LOGIN PASSWORD 'changeme';
GRANT SELECT ON ALL TABLES IN SCHEMA public TO cdc_user;

-- 3. Create a publication for the tables you want to capture
CREATE PUBLICATION cdc_pub FOR TABLE public.orders, public.customers;
```

> **Cloud databases:** RDS, Azure Database for PostgreSQL, and Cloud SQL all
> support logical replication — see the
> [PostgreSQL connector guide](@/docs/connectors/postgres.md#4-cloud-databases).


## Create your configuration file

Generate a starter file:

```bash
rustcdc init --output cdc.toml --profile dev
```

For completion and inline diagnostics, [connect your editor](@/docs/configuration.md#editor-schema).
Then edit `cdc.toml` to match your environment. The minimal working config:

```toml
api_version = "v1"

[source.postgres]
host        = "localhost"
port        = 5432
user        = "cdc_user"
password    = { env = "POSTGRES_PASSWORD" }   # never hardcode secrets
database    = "mydb"
publication_name      = "cdc_pub"
replication_slot_name = "cdc_slot"
table_include_list = ["public.orders", "public.customers"]
table_exclude_list = []
conn_timeout_secs       = 10
stream_poll_interval_ms = 100
max_events_per_poll     = 1000

# Quickstart convenience: create the replication slot on first connect.
# In production, provision the slot out of band and set this to false —
# a slot that vanishes mid-life is a data-loss event, and recreating it
# silently would skip everything in between.
create_replication_slot_if_missing = true

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "stdout"   # swap for http, kafka, or iceberg when ready

[state]
dir = "./state"
```

Validate before running:

```bash
rustcdc validate-config --config-file cdc.toml
```


## Start streaming

### Binary

```bash
export POSTGRES_PASSWORD="changeme"

# For a new Kafka, PostgreSQL or Redis checkpoint, initialize once
# rustcdc init-state --config-file cdc.toml

# Start streaming — the slot is created on first connect thanks to
# create_replication_slot_if_missing = true
rustcdc run --config-file cdc.toml
```

### Docker

```bash
docker run --rm \
  -e POSTGRES_PASSWORD="changeme" \
  -v "$PWD/cdc.toml:/etc/rustcdc/config.toml:ro" \
  -v "$PWD/state:/var/lib/rustcdc/state" \
  -p 8080:8080 \
  ghcr.io/hupe1980/rustcdc-server:latest \
  run --config-file /etc/rustcdc/config.toml
```

> **Tip:** add `--network host` (Linux) or configure `host.docker.internal` so
> the container can reach your local Postgres.

### Docker Compose (development)

```yaml
# compose.yml
services:
  postgres:
    image: postgres:19
    environment:
      POSTGRES_PASSWORD: changeme
      POSTGRES_DB: mydb
    command: ["postgres", "-c", "wal_level=logical"]
    ports: ["5432:5432"]

  rustcdc:
    image: ghcr.io/hupe1980/rustcdc-server:latest
    depends_on: [postgres]
    environment:
      POSTGRES_PASSWORD: changeme
    volumes:
      - ./cdc.toml:/etc/rustcdc/config.toml:ro
      - rustcdc-state:/var/lib/rustcdc/state
    ports: ["8080:8080"]
    command: ["run", "--config-file", "/etc/rustcdc/config.toml"]

volumes:
  rustcdc-state:
```

```bash
docker compose up
```


## How do I verify it is working?

Events stream to stdout as JSON lines — the full rustcdc event envelope
(abridged; real events also carry `source`, `ts`, `transaction`, and
`envelope_version`):

```json
{"before":null,"after":{"id":42,"amount":"99.99","status":"pending"},"op":"insert",
 "schema":"public","table":"orders","primary_key":["id"],"before_is_key_only":false}
```

Check the admin API (available on port 8080). With the dev profile, `/healthz`,
`/livez`, and `/readyz` need no token; `/status` and `/metrics` always require a
read token — set `[admin] read_token = { env = "RUSTCDC_ADMIN_READ_TOKEN" }` and export the
variable before starting:

```bash
# Liveness / readiness (no token needed with the dev profile)
curl http://localhost:8080/livez
curl http://localhost:8080/readyz

# Pipeline status and Prometheus metrics (read token required)
export RUSTCDC_ADMIN_READ_TOKEN="my-dev-read-token"   # the variable [admin] read_token refers to
curl -H "Authorization: Bearer $RUSTCDC_ADMIN_READ_TOKEN" http://localhost:8080/status
curl -H "Authorization: Bearer $RUSTCDC_ADMIN_READ_TOKEN" http://localhost:8080/metrics
```

Or open `http://localhost:8080/ui` for the [console](@/docs/console.md). The image and the
Homebrew binary include it; a build from source needs `cargo xtask console` first.


## How do I transform events? (optional)

rustcdc can modify, filter or enrich every event before it reaches the sink, in one of two
ways.

**Native rules** — declared in TOML, no code:

```toml
# Drop audit-log events and stamp provenance metadata onto customer events
[[pipeline.transforms]]
name = "drop-audit-log"

  [[pipeline.transforms.actions]]
  type = "filter"
  include_tables = ["customers", "orders"]   # everything else is dropped

[[pipeline.transforms]]
name = "stamp-metadata"

  [pipeline.transforms.when]
  tables = ["customers"]
  ops    = ["insert", "update", "read"]

  [[pipeline.transforms.actions]]
  type         = "metadata_projection"
  target_field = "_meta"
  fields       = ["source_name", "offset", "table", "operation"]
```

Native actions: `unwrap`, `flatten`, `filter`, `route`, `metadata_projection`,
`key_shaping`, `mask` (redact, hash or encrypt fields), `field_mapping` and `outbox`
([transform rules](@/docs/configuration.md#transform-rules)).

**WASM module** — arbitrary logic compiled to `wasm32` from Rust, AssemblyScript or another
language, for anything native rules cannot express:

```toml
[pipeline.transform_runtime]
mode = "wasm"

  [pipeline.transform_runtime.wasm]
  module_path        = "/etc/rustcdc/my_transform.wasm"
  timeout_ms         = 50
  max_memory_bytes   = 8388608
  instance_pool_size = 4
```

→ [Writing WASM transforms](@/docs/transforms.md) for build steps, patterns, testing,
and Kubernetes deployment.


## What to change before production

- [ ] **Sink** — swap `stdout` for `kafka`, `http`, `iceberg` or another sink
  ([sink configuration](@/docs/configuration.md#3-sink-sink-sinks))
- [ ] **Kafka topic layout** — one topic, or `topic = "cdc.${schema}.${table}"` for one per
  table. Create them first; rustcdc does not
  ([topic naming](@/docs/configuration.md#topic-naming))
- [ ] **Delivery contract** — set `delivery_contract = "at_least_once"` (default)
  or `"effectively_once"` for Kafka or Iceberg
  ([delivery contracts](@/docs/concepts.md#3-delivery-contracts))
- [ ] **State backend** — replace `local_fs` with `kafka_topic`, `redis`, or
  `postgresql` for HA ([state backends](@/docs/configuration.md#4-state-backends-state))
- [ ] **Secrets** — all passwords via `{ env = "VAR" }` or `{ file = "path" }`, never inline
- [ ] **Audit trail** — enable signing and IP pseudonymisation
  ([security hardening](@/docs/configuration.md#7-admin-api-admin))
- [ ] **Health probes** — wire `/livez` and `/readyz` to your orchestrator
  ([admin API](@/docs/configuration.md#7-admin-api-admin))
- [ ] **SLO alerts** — deploy `monitoring/rustcdc_slo_alerts.yml` to Prometheus


## Next steps

| Guide | What it covers |
|---|---|
| [PostgreSQL connector](@/docs/connectors/postgres.md) | Publications, slots, replica identity, RDS/Azure/GCP, HA failover |
| [MySQL / MariaDB connector](@/docs/connectors/mysql.md) | `binlog_format`, `server_id`, grants, GTID |
| [SQL Server connector](@/docs/connectors/sqlserver.md) | `sp_cdc_enable_db`, permissions, polling interval |
| [Core concepts](@/docs/concepts.md) | Event model, pipeline lifecycle, delivery contracts, circuit breaker |
| [Configuration reference](@/docs/configuration.md) | Every TOML field with defaults and examples |
| [Console](@/docs/console.md) | Health, snapshots and activity in the browser |
| [Operations guide](@/docs/operations.md) | Replay, migrate-state, graceful shutdown, performance tuning |
| [Performance](@/docs/performance.md) | Measured throughput and latency, and how to reproduce it |
| [Writing WASM transforms](@/docs/transforms.md) | Write custom transforms in Rust, AssemblyScript, or any WASM language |
