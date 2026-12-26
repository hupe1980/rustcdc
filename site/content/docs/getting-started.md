+++
title = "Getting started"
description = "Install the rustcdc server with Homebrew, Docker or Cargo, prepare PostgreSQL logical replication, write cdc.toml and stream your first row change."
weight = 5

[extra]
seo_title = "Get started with PostgreSQL CDC in Rust"
+++

Four steps: install the `rustcdc` binary, prepare the database, write a `cdc.toml`, and run
`rustcdc run`. This page captures from PostgreSQL and prints events to the terminal. The
[connector guides](@/docs/connectors/_index.md) cover MySQL, MariaDB and SQL Server.

> [!TIP]
> To see events first, run the
> [demo](https://github.com/hupe1980/rustcdc/blob/main/demo/README.md). It needs only Docker and
> starts a seeded PostgreSQL. The first run builds the server.

## How do I install rustcdc?

### Homebrew

For macOS on Apple Silicon and Linux on x86_64 or arm64, with every connector and sink:

```bash
brew install hupe1980/tap/rustcdc
rustcdc --version
```

### Docker

The image runs on `linux/amd64` and `linux/arm64` as a non-root user, has no shell, and contains
every connector and sink.

```bash
docker run --rm ghcr.io/hupe1980/rustcdc-server:latest --version
```

### From source

Requires Rust 1.97.0 or later, `cmake`, `clang` and `perl`.

```bash
git clone https://github.com/hupe1980/rustcdc
cd rustcdc
cargo build --release --locked --all-features
sudo cp target/release/rustcdc /usr/local/bin/
```

Without `--all-features` the build captures from PostgreSQL only:

| Feature | Connector | Default |
|---|---|---|
| `postgres` | PostgreSQL | yes |
| `mysql` | MySQL and MariaDB | no |
| `sqlserver` | SQL Server | no |

Every sink, codec and schema registry is always built in. A configuration that names a connector
the binary lacks is refused at startup with the feature to add.

## How do I prepare PostgreSQL?

Create a replication user and a publication for the tables to capture. PostgreSQL 18 and earlier
also need `wal_level = logical` and a restart. PostgreSQL 19 works with its default,
`wal_level = replica`.

```sql
-- PostgreSQL 18 and earlier only; restart the server afterwards
ALTER SYSTEM SET wal_level = logical;

CREATE USER cdc_user WITH REPLICATION LOGIN PASSWORD 'changeme';
GRANT SELECT ON ALL TABLES IN SCHEMA public TO cdc_user;

CREATE PUBLICATION cdc_pub FOR TABLE public.orders, public.customers;
```

RDS, Azure and Cloud SQL need [their own settings](@/docs/connectors/postgres.md#4-cloud-databases).

## Create your configuration file

`rustcdc init` writes a starter `cdc.toml` and creates the state directory `./state`. This is enough
for a first run:

```toml
api_version = "v1"

[source.postgres]
host        = "localhost"
port        = 5432
user        = "cdc_user"
password    = { env = "POSTGRES_PASSWORD" }   # a literal is refused
database    = "mydb"
publication_name      = "cdc_pub"
replication_slot_name = "cdc_slot"
table_include_list = ["public.orders", "public.customers"]
table_exclude_list = []
conn_timeout_secs       = 10
stream_poll_interval_ms = 100
max_events_per_poll     = 1000

# For a first run only. In production create the slot yourself: recreating a lost
# slot skips every change in between.
create_replication_slot_if_missing = true

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "stdout"

[state]
dir = "./state"

[admin]
probe_auth_mode = "allow_unauthenticated_loopback"
```

Check it without connecting to anything:

```bash
export POSTGRES_PASSWORD="changeme"
rustcdc validate-config
```

Commands read `./cdc.toml` unless `--config-file` names another file. `rustcdc doctor pipeline`
also checks the database: the user's rights, the publication and the slot.

Your editor can complete and check the file: [connect the schema](@/docs/configuration.md#editor-schema).

## Start streaming

```bash
rustcdc run
```

Events go to stdout and logs to stderr, so `rustcdc run > events.jsonl` keeps them apart.

Or with Docker on Linux:

```bash
mkdir -p state
docker run --rm --network host --user "$(id -u):$(id -g)" \
  -e POSTGRES_PASSWORD="changeme" \
  -e RUSTCDC_STATE_DIR=/state \
  -v "$PWD/cdc.toml:/etc/rustcdc/config.toml:ro" \
  -v "$PWD/state:/state" \
  ghcr.io/hupe1980/rustcdc-server:latest
```

Host networking lets the container reach PostgreSQL on `localhost`, and you reach the admin API,
which listens on `127.0.0.1:8080`. Docker Desktop needs host networking enabled in its settings.
To publish the port instead, [bind another address](@/docs/configuration.md#7-admin-api-admin),
which requires tokens and TLS.

This configuration streams changes made from now on. To copy the rows that already exist, set
[a snapshot](@/docs/configuration.md#6b-snapshots).

## How do I verify it is working?

Insert a row. The event appears on stdout as one JSON line, shortened here:

```json
{"before":null,"after":{"id":"42","amount":"99.99","status":"pending"},"op":"insert",
 "schema":"public","table":"orders","primary_key":["id"],"before_is_key_only":false}
```

Column values are text in every event; the row's [`shape`](@/docs/schema-evolution.md#every-row-carries-its-shape)
has their types. Then ask the server:

```bash
curl http://localhost:8080/livez
curl http://localhost:8080/readyz
```

`/status` and `/metrics` need a read token: add
`read_token = { env = "RUSTCDC_ADMIN_READ_TOKEN" }` to `[admin]`, export that variable and restart.
`rustcdc status` sends the same variable; with `curl`, send it as a bearer token.
The [console](@/docs/console.md) is at `http://localhost:8080/ui`. A build from source has it only
after `cargo xtask console`.

## How do I transform events?

Add rules to `cdc.toml`. This one masks an e-mail address in both row images:

```toml
[[pipeline.transforms]]
name = "mask-email"

  [pipeline.transforms.when]
  tables = ["public.customers"]

  [[pipeline.transforms.actions]]
  type = "mask"

    [pipeline.transforms.actions.rules]
    email = { type = "redact" }
```

Rules also filter, route, rename, flatten and unwrap ([all rules](@/docs/configuration.md#transform-rules)).
Logic they cannot express goes into a [WASM module](@/docs/transforms.md).

### How do I test the rules?

`rustcdc test` runs example events through the rules and routes and compares what each
destination would receive. It reads the two files and nothing else: no secret, no connection.

```toml
# tests.toml
[[tests]]
name = "an e-mail address never leaves"

  [tests.event]
  table       = "public.customers"
  op          = "insert"
  primary_key = ["id"]
  after       = { id = "1", email = "alice@example.com" }

  [[tests.expect]]
  sink   = "sink"
  after  = { id = "1" }
  masked = ["email"]
```

```bash
rustcdc test tests.toml --config-file cdc.toml
```

The exit code is 0 when every test passes. It does not run WASM modules, encode events or contact
a destination. [More on testing](@/docs/transforms.md#5-testing-transforms).

## What to change before production

- [ ] **Sink**: replace `stdout` ([sinks](@/docs/configuration.md#3-sink-sink-sinks)). Create Kafka
  topics first; rustcdc does not ([topic naming](@/docs/configuration.md#topic-naming)).
- [ ] **Delivery**: `at_least_once` is the default. `effectively_once` needs transactional Kafka,
  Snowflake or Iceberg ([contracts](@/docs/concepts.md#3-delivery-contracts)).
- [ ] **State**: use `kafka_topic`, `redis` or `postgresql` when the server may move between hosts.
  Each needs `rustcdc init-state` once ([backends](@/docs/configuration.md#4-state-backends-state)).
- [ ] **Source**: use TLS, create the replication slot yourself and set
  `create_replication_slot_if_missing = false`.
- [ ] **Prerequisites**: run `rustcdc doctor pipeline --config-file cdc.toml`
  ([what it checks](@/docs/operations.md#doctor-pipeline)).
- [ ] **Monitoring**: wire `/livez` and `/readyz` to your orchestrator, and load
  [the alert rules](https://github.com/hupe1980/rustcdc/blob/main/monitoring/rustcdc_slo_alerts.yml).

Next: the [PostgreSQL guide](@/docs/connectors/postgres.md), [core concepts](@/docs/concepts.md),
[operations](@/docs/operations.md) and the [runbook](@/docs/runbook.md).
