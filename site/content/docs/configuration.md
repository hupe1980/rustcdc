+++
title = "Server configuration reference"
description = "Look up every cdc.toml key of the rustcdc server: sources, sinks, codecs, state backends, dead-letter queue, runtime and admin API, with defaults."
weight = 30
+++

The rustcdc server reads one TOML file, `cdc.toml` by default. It needs `api_version = "v1"`
and the sections `[source]`, `[sink]` and `[state]`; every other section is optional.
Credentials are written as [secret references](#secrets-are-references), never as literals.

To see the parsed configuration with defaults and environment variables applied and
secrets redacted, run:

```bash
rustcdc validate-config --config-file cdc.toml --print-json
```

## How do I check settings in my editor? {#editor-schema}

Point [Taplo](https://taplo.tamasfe.dev/configuration/directives.html) at the published JSON
Schema. Both `rustcdc init` profiles write that directive on the first line, for
`crates/rustcdc-server/schema/config.json` at the matching release tag.

For a source build or an offline editor, generate the config and the schema together:

```bash
rustcdc init --offline --output ./example/cdc.toml --state-dir ./state
```

Keep `rustcdc.schema.json` beside `cdc.toml` when you move it. `init` never overwrites an
existing schema, even with `--force`, and rejects symlink outputs. To add the schema to an
existing project, or to refresh it after an upgrade:

```bash
rustcdc config-schema > rustcdc.schema.json
```

```toml
#:schema ./rustcdc.schema.json
```

The schema covers keys and value types for all connectors. It does not check secret
references, environment overrides or cross-field rules: use `rustcdc validate-config -c
cdc.toml` for those and `rustcdc doctor pipeline -c cdc.toml` for live checks.

Driver fields can also sit in a table named after the driver, such as `[source.postgres]`.
Then omit `type`; only `require_primary` may stay in `[source]`.

## 1. Top-level fields

```toml
api_version       = "v1"
delivery_contract = "at_least_once"   # at_least_once | effectively_once
```

| Field | Default | Description |
|---|---|---|
| `api_version` | required | Must be `"v1"` |
| `delivery_contract` | `"at_least_once"` | See [delivery contracts](@/docs/concepts.md#3-delivery-contracts) and the requirements below |

`effectively_once` is accepted only when every routed sink is one of these; otherwise the load
fails, naming the sink:

- a Kafka sink with `delivery_mode = "transactional"` and `state.offset.backend = "kafka_topic"`
  on the same cluster, at most one per pipeline;
- a Snowflake or Iceberg sink, which record their position at the destination and need no Kafka.

Fan-out sinks are refused. The Kafka form:

```toml
delivery_contract = "effectively_once"

[sink]
type             = "kafka"
brokers          = "broker1:9092,broker2:9092"
topic            = "cdc.${schema}.${table}"
delivery_mode    = "transactional"
transactional_id = "orders-cdc"

[state]
dir = "/var/lib/rustcdc/state"

[state.backend.kafka_topic]
brokers = "broker1:9092,broker2:9092"
topic   = "__rustcdc_state"
```

### Unknown keys are rejected

An unrecognised key fails the load with its full path, and so does a value of the wrong type or
variant. A misspelled `table_include_list` would otherwise capture every table. The check covers
the config file, not the [environment overlay](#9-environment-variables).

## 2. Source (`[source]`)

A pipeline has exactly one source. `password` is a [secret reference](#secrets-are-references).
The samples show defaults unless a comment says otherwise.

### PostgreSQL

```toml
[source]
type            = "postgres"
require_primary = true               # reject startup when connected to a replica
host            = "localhost"
port            = 5432
user            = "cdc_user"
password        = { env = "POSTGRES_PASSWORD" }
database        = "mydb"
auth_mode       = "password"         # password | aws_iam_token
conn_timeout_secs     = 30           # 1-300
publication_name      = "cdc_pub"    # required
replication_slot_name = "cdc_slot"   # required

create_replication_slot_if_missing = false   # true only for first-time provisioning
failover_slot                      = false   # require a failover-enabled slot (PostgreSQL 17+)
slot_idle_advance_interval_ms      = 30000   # 0 disables; an idle slot then retains WAL
# slot_state_sample_interval_ms    = 30000   # default: the idle-advance interval, or 15000 when that is 0

wal_transport                   = "streaming_replication"   # streaming_replication | sql_peek
stream_in_progress_transactions = true       # stream large transactions (PostgreSQL 14+)
stream_buffer_memory_bytes      = 67108864   # past it, a streamed transaction spills to disk
# stream_spill_directory        = "/var/lib/rustcdc/spill"   # default: the system temp dir
transaction_buffer_bytes        = 268435456  # one transaction's events held until its COMMIT

origin                       = "any"         # any | none: leave out rows a replication peer applied (PostgreSQL 16+)
capture_logical_messages     = false         # capture pg_logical_emit_message()
reselect_unavailable_columns = false         # re-read unchanged TOASTed values; one SELECT per affected event

stream_poll_interval_ms = 50         # 1-60000
max_events_per_poll     = 1000       # 1-100000

table_include_list = ["public.orders", "public.customers"]   # default: every published table
table_exclude_list = []              # ignored when the include list is not empty

[source.transport]
mode = "tls"                         # tls | plaintext
# ca_cert_path = "/etc/ssl/ca.pem"   # default: the system trust store
```

`wal_transport = "sql_peek"` is the fallback for a connection that must pass a transaction-pooling
proxy. It needs `REPLICATION` too, is slower and logs a warning; see
[WAL transport](@/docs/connectors/postgres.md#wal-transport-how-the-stream-is-read). Every field
is described in the [PostgreSQL connector guide](@/docs/connectors/postgres.md#7-configuration-reference).

### Transport security

`[source.transport]` is the same for every connector.

| Field | Default | Description |
|---|---|---|
| `mode` | `"tls"` | `tls` fails to connect to a server without TLS; it never falls back. `plaintext` logs a warning on a non-loopback host |
| `ca_cert_path` | system trust store | CA bundle that verifies the server |
| `client_cert_path` / `client_key_path` | none | mTLS client certificate and key, set together |
| `allow_invalid_certificates` / `allow_invalid_hostnames` | `false` | Skip verification. Development only |

`auth_mode = "aws_iam_token"` (PostgreSQL, MySQL, MariaDB) requires TLS. *Limit:* the server
reads `password` once, at load, so a connection opened after the token expires is refused until
a restart. Embedders can [refresh it per connection](@/docs/config-reference.md#aws-iam-database-authentication-for-rds-and-aurora).

### Table patterns

`table_include_list`, `table_exclude_list`, `pipeline.routes[].table_pattern` and the transform
table fields share one case-insensitive glob matcher on `schema.table` (MySQL: `database.table`).

| Pattern | Matches |
|---|---|
| `public.orders` | exactly that table |
| `public.*` | every table in `public` |
| `public.order_?` | `public.order_1`, not `public.order_10` |
| `orders` | `orders` in **every** schema |
| `*` | every table |

`*` and `?` do not cross the `.`. Blank list entries are ignored. An unqualified include entry
widens the capture to every schema, so startup logs a WARN naming it.

### MySQL / MariaDB

```toml
[source]
type      = "mysql"            # or "mariadb"
host      = "localhost"
port      = 3306
user      = "cdc_user"
password  = { env = "MYSQL_PASSWORD" }
database  = "mydb"
server_id = 1001               # required; unique among all replication clients
auth_mode = "password"         # password | aws_iam_token
conn_timeout_secs = 30         # 1-300

gtid_mode_enabled        = false       # true when the server runs gtid_mode = ON; MariaDB needs false
binlog_format_check      = true        # verify binlog_format = ROW at connect time
transaction_buffer_bytes = 268435456   # one transaction's events held until its commit

stream_poll_interval_ms = 50           # 1-60000
max_events_per_poll     = 1000         # 1-100000

table_include_list = ["mydb.orders"]
table_exclude_list = []
```

The server must log full row metadata and images; [pipeline diagnostics](@/docs/operations.md#doctor-binlog)
check that. See the [MySQL connector guide](@/docs/connectors/mysql.md#7-configuration-reference).

### SQL Server

```toml
[source]
type     = "sqlserver"         # or "mssql"
host     = "localhost"
port     = 1433
user     = "cdc_user"
password = { env = "MSSQL_PASSWORD" }
database = "mydb"
# instance_name = "SQLEXPRESS" # default: the default instance

cdc_enabled             = true     # verify database-level CDC at connect time
conn_timeout_secs       = 30       # 1-300
prereq_pool_size        = 4        # 1-64; connections for prerequisite checks
stream_poll_interval_ms = 5000     # 1-60000; bounds latency, lower it for fresher data
max_events_per_poll     = 10000    # 1-100000, per capture instance

table_include_list = ["dbo.orders"]
table_exclude_list = []
```

See the [SQL Server connector guide](@/docs/connectors/sqlserver.md#6-configuration-reference).

## 3. Sink (`[sink]` / `[[sinks]]`)

| I want | Use |
|---|---|
| One destination | `[sink]` |
| Each table to one of several destinations | [`[[sinks]]` with `[[pipeline.routes]]`](#routing-tables-to-named-sinks) |
| Every event to several destinations | [`type = "fan_out"`](#fan-out-every-event-to-several-sinks-type-fan-out) |
| One Kafka topic per table | one Kafka sink with a [topic template](#topic-naming) |

### stdout (development only)

```toml
[sink]
type = "stdout"
```

### JSONL file

```toml
[sink]
type = "file_jsonl"
path = "/var/log/cdc/events.jsonl"
```

| Field | Default | Description |
|---|---|---|
| `path` | required | A regular file. Startup creates missing parent directories |
| `rotate_size_bytes` | `104857600` (100 MiB) | Rotate before a line would push a nonempty file past this size. `0` disables rotation |
| `fsync_every` | `1` | Sync data every N flushes. Above `1`, a batch can be acknowledged before it is on stable storage. Rotation and close always sync |

Use a trusted local directory with one writer per path, and [check the path](@/docs/operations.md#doctor-file)
before deployment. Parent symlinks are followed; the check does not protect against concurrent
path changes.

After an interrupted flush, stop the writer, copy the output, repair a partial last line in the
active file or archives, and resume from the checkpoint. Expect duplicates. An interrupted
rotation can leave an empty archive.

### HTTP

```toml
[sink]
type         = "http"
url          = "https://ingest.example.com/events"
bearer_token = { env = "INGEST_TOKEN" }

[sink.headers]
X-Tenant-Id = "acme"
```

| Field | Default | Description |
|---|---|---|
| `url` | required | `https://`, or `http://` on loopback. A `user:pass@` part is rejected; a credential in the query string is redacted from `/config`, but prefer `bearer_token` or a header |
| `bearer_token` | none | Sent as `Authorization: Bearer <token>` |
| `headers` | `{}` | Static request headers |
| `codec` | `json` | See [Codecs](#codecs-sink-codec) |
| `ca_cert_file` | none | PEM file with a private CA, trusted beside the public ones. Read at startup |
| `timeout_ms` | `5000` | Timeout of one request |
| `batch_max_events` | `256` | Maximum events per request |
| `batch_max_delay_ms` | `250` | Maximum wait before a partial batch is sent |
| `max_pending_bytes` | `67108864` (64 MiB) | Buffered bytes that force a flush. A single larger event is [quarantined](#what-gets-quarantined) |
| `max_retries` | `5` | Retries after `429`, `5xx`, a timeout or a connection error |
| `backoff_initial_ms` / `backoff_max_ms` / `backoff_multiplier` | `200` / `5000` / `2.0` | Exponential backoff, spread by ±20 %. A longer `Retry-After` is honoured |
| `batch_retry_time_budget_ms` | `30000` | Retry deadline per batch. A `Retry-After` beyond it ends the attempt, and the pipeline's recovery policy retries the batch |
| `pool_max_idle_per_host` / `pool_idle_timeout_secs` | `8` / `90` | Idle connections kept, and for how long |
| `tcp_keepalive_secs` | `30` | TCP keepalive interval |
| `signing` | none | [Standard Webhooks](#standard-webhooks-signing) signing |

The body is always a JSON array of events, also for one event. TLS certificates are always
verified. The receiver's answer decides what happens:

| Answer | Result |
|---|---|
| `2xx` | Delivered |
| `429`, `5xx`, timeout, connection error | Retried here, then by the pipeline |
| `413`, `422` | The batch is sent again one event per request. An event rejected alone goes to the [dead-letter queue](#what-gets-quarantined), or halts the pipeline without one |
| `3xx` | Halts; redirects are not followed |
| any other `4xx` | Halts; nothing is dead-lettered |

Answer `422`, not `400`, to set one bad event aside. The re-sent batch repeats events the
receiver may have accepted, under new `Idempotency-Key` values: deduplicate on the event.

#### Standard Webhooks signing

Requests are signed per [Standard Webhooks](https://www.standardwebhooks.com/), so any receiver
library for that specification verifies them. A signature proves the body is unaltered and
bounds replay; `bearer_token` does neither.

```toml
[sink.signing]
scheme        = "ed25519"                               # ed25519 | hmac_sha256
key           = { env = "WEBHOOK_SIGNING_KEY" }         # whsk_… | whsec_…
previous_keys = [{ env = "WEBHOOK_SIGNING_KEY_OLD" }]   # optional, for rotation
```

| Field | Description |
|---|---|
| `scheme` | `ed25519` (signature `v1a`, key `whsk_…`) or `hmac_sha256` (`v1`, key `whsec_…`). Prefer `ed25519`: the receiver cannot forge events |
| `key` | Signing key, a secret reference. A key with the other scheme's prefix is refused |
| `previous_keys` | Further keys that also sign every request |

`rustcdc webhook-keygen` creates the key and prints the `whpk_…` public key for the receiver.
The pipeline logs the public key at startup.

| Header | Value |
|---|---|
| `webhook-id` | Message id derived from the payload, stable across retries; also the `Idempotency-Key` |
| `webhook-timestamp` | Unix seconds, new per attempt |
| `webhook-signature` | Space-delimited `<version>,<base64>` list over `{id}.{timestamp}.{payload}` |

To rotate without downtime, add the new key to `previous_keys`, let receivers pick it up, then
move it to `key`.

*Limits:* the body is what the sink's `codec` produces, not the specification's
`{type, timestamp, data}`, and `webhook-id` identifies a batch, not a row change.

### Apache Kafka

```toml
[sink]
type        = "kafka"
brokers     = "broker1:9092,broker2:9092"
topic       = "cdc.${schema}.${table}"
compression = "zstd"

[sink.security]
protocol = "sasl_ssl"

[sink.security.sasl]
mechanism = "plain"
username  = "CONFLUENT_API_KEY"
password  = { env = "CONFLUENT_API_SECRET" }
```

| Field | Default | Description |
|---|---|---|
| `brokers` | required | Comma-separated `host:port` list |
| `topic` | required | A literal name or a [template](#topic-naming) |
| `client_id` | `"rustcdc-server"` | Kafka client identifier |
| `codec` | `json` | See [Codecs](#codecs-sink-codec) |
| `delivery_mode` | `"at_least_once_idempotent"` | `at_least_once_idempotent` \| `transactional`. `transactional` requires `delivery_contract = "effectively_once"` |
| `transactional_id` | none | Required for, and only valid with, `transactional`. Unique per pipeline |
| `transaction_timeout_ms` | `60000` | Transaction timeout in `transactional` mode |
| `compression` | `"none"` | `none` \| `gzip` \| `snappy` \| `lz4` \| `zstd` |
| `compression_level` | codec default | Gzip `0`-`9`, Zstd `1`-`22`. Rejected for a codec without levels |
| `batch_size` | `262144` | Batch target per partition, 1-33,554,432 bytes. Larger batches save requests in bursts and use more memory; broker and topic limits still apply. [Compare sizes](@/docs/performance.md#trying-a-setting) |
| `linger_ms` | `0` | How long a partial batch waits for more records |
| `max_pipelined_sends` | `128` | Records awaiting confirmation, 1-100,000. A delete and its tombstone use one slot each. It bounds records, not bytes |
| `tombstones_on_delete` | `true` | See [Delete tombstones](#delete-tombstones) |
| `record_headers` | `"cdc"` | `cdc` \| `none`. See [Record headers](#record-headers) |
| `ack_timeout_ms` | `1000` | Producer request timeout. The connect timeout follows it, capped at 10 s |
| `retry_backoff_ms` / `retry_max_attempts` | `100` / `5` | Producer retries |

**Durability.** Every producer uses `acks = all` with idempotence. A batch succeeds only when
the broker has confirmed every record.

**Keys and ordering.** An event is keyed by its primary key as compact JSON (`{"id":42}`), so
changes to one row stay in order on one partition. A table without a primary key uses
`schema.table` as the key. There is no order across partitions, and none across tables on
different topics.

#### Record headers

Every record, tombstones included, carries these headers unless `record_headers = "none"`,
which saves about 90-140 bytes per record. Without them nothing on a tombstone names its table
or log position.

| Header | Value |
|---|---|
| `__rustcdc.op` | `insert` \| `update` \| `delete` \| `read` \| `truncate` \| `schema_change` \| `message` |
| `__rustcdc.source.schema` | Source schema or database; omitted when the event has none |
| `__rustcdc.source.table` | Table name |
| `__rustcdc.source.name` | Logical name of the source connector |
| `__rustcdc.source.offset` | Source log position (LSN, binlog coordinates) |
| `__rustcdc.source.ts_ms` | Source commit time, milliseconds since the epoch, as text |
| `__rustcdc.row_shape` | The id of the row's shape; omitted when the row carries none |

Identifier headers are truncated at 512 bytes.

#### Delete tombstones

With `tombstones_on_delete = true`, each delete is followed by a tombstone: the same key with a
null value, which lets a `cleanup.policy=compact` topic remove the key. This is Debezium's
`tombstones.on.delete`. Turn it off for a topic that is not compacted.

Three operations and one kind of table produce none, because their key is not a row key:
`truncate`, `schema_change` and `message` events, and tables **without a primary key**.

> Do not compact a topic that carries a table without a primary key: all its events share one
> key, so compaction keeps only the newest. rustcdc logs a WARN on that table's first delete.

The tombstone follows its delete on the same partition, and the checkpoint does not advance
until both are confirmed. Under `effectively_once` they commit in one transaction. A
**permanently** rejected tombstone halts the pipeline instead of dead-lettering the event.

| Metric | Meaning |
|---|---|
| `rustcdc_sink_kafka_unkeyed_deletes_total` | Deletes without a tombstone; a compacted topic never reclaims their keys. Alert on any increase (`RUSTCDCKafkaDeleteCannotBeTombstoned`) |
| `rustcdc_sink_kafka_tombstones_total` | Tombstones sent; zero is normal without deletes |

#### Topic naming

`topic` is a literal name or a template resolved per event, so one sink writes one topic per
table and new tables need no config change:

```toml
[sink]
topic = "cdc.${schema}.${table}"
```

| Placeholder | Value |
|---|---|
| `${schema}` | PostgreSQL or SQL Server schema, or MySQL/MariaDB database |
| `${table}` | Table name |

Any other placeholder fails the load. rustcdc does **not** create topics.

| When | What is checked |
|---|---|
| Load | The template parses, and literal parts use only `[a-zA-Z0-9._-]` |
| Startup | The broker has the topics of every table named in `snapshot_tables`, `incremental_snapshot.tables` and the non-glob entries of `table_include_list`, per sink route. The log says how many were checked; tables discovered later are not |
| Each event | The rendered name is legal and at most 249 characters |

**Schema events** go to a table of their own, `<table>__ddl_events`: an `ALTER` of
`public.orders` is sent to `cdc.public.orders__ddl_events`. Routes match that name, so
`public.orders*` claims it and `public.orders` does not. Startup checks these topics too, unless
`exclude_ops = ["schema_change"]` drops the events. With a WASM transform they are **not**
checked: create them yourself. Kafka gives no order between schema events and rows, but each row
[carries its own shape](@/docs/schema-evolution.md#every-row-carries-its-shape).

#### Identifiers Kafka cannot spell

A table such as `my table` or `order#items` has no legal topic name.

```toml
[sink.topic_naming]
invalid_characters = "reject"   # reject (default) | replace
replacement        = "_"
```

| Field | Default | Description |
|---|---|---|
| `invalid_characters` | `"reject"` | `reject` fails the event: it is dead-lettered with `[dlq]`, and halts the pipeline without. `replace` substitutes each illegal character |
| `replacement` | `"_"` | One character from `[a-zA-Z0-9_-]` |

Under `replace`, two tables that render to one name (`my table` and `my_table`) halt the
pipeline, naming both. Merges the template itself expresses, such as `cdc.${schema}`, are allowed.

#### Schema registry with a templated topic

Set `subject_name_strategy = "record_name"`, which names the subject after the qualified table.
`topic_name` (the default) and `topic_record_name` are rejected with a templated topic, because
the subject is fixed when the codec is built.

```toml
[sink.codec.registry]
subject_name_strategy = "record_name"
```

#### `[sink.security]`

| Field | Default | Description |
|---|---|---|
| `protocol` | `"plaintext"` | `plaintext` \| `tls` \| `sasl_plaintext` \| `sasl_ssl` |
| `ssl_ca_location` | platform trust store | CA bundle |
| `ssl_certificate_location` / `ssl_key_location` | none | Client certificate chain and key for mTLS, set together |
| `sni_hostname` | none | SNI name when the broker address does not match its certificate |
| `verify_peer` | `true` | Must stay `true` with TLS |

#### `[sink.security.sasl]`

| Field | Default | Description |
|---|---|---|
| `mechanism` | `"plain"` | `plain` \| `scram_sha_256` \| `scram_sha_512` \| `oauth_bearer` \| `aws_msk_iam` |
| `username` / `password` | none | Required for `plain` and SCRAM |
| `token` | none | A static bearer token for `oauth_bearer`. Reconnects fail once it expires; prefer `[oidc]`. Set one, not both |
| `extensions` | `{}` | SASL extensions for `oauth_bearer`, such as Confluent Cloud's `logicalCluster` and `identityPoolId` |
| `region` | AWS region chain | Region for `aws_msk_iam` |

`aws_msk_iam` uses the AWS default credential chain (environment, profile, EKS web identity, ECS
task role, EC2 instance profile) and renews temporary credentials before they expire.

Every mechanism works with `sasl_ssl`. The load rejects `sasl_plaintext` with `plain`,
`aws_msk_iam` on anything but `sasl_ssl`, TLS settings under a protocol without TLS, and SASL
settings under a protocol without SASL.

#### `[sink.security.sasl.oidc]` — OAUTHBEARER via `client_credentials` (KIP-768)

```toml
[sink.security.sasl]
mechanism  = "oauth_bearer"
extensions = { logicalCluster = "lkc-abc123", identityPoolId = "pool-xyz" }

[sink.security.sasl.oidc]
token_endpoint  = "https://idp.example.com/oauth2/v1/token"
client_id       = "rustcdc-prod"
client_secret   = { env = "OIDC_CLIENT_SECRET" }
scope           = "kafka"
form_parameters = { audience = "kafka-cluster" }
```

| Field | Default | Description |
|---|---|---|
| `token_endpoint` | required | `https://` on every host |
| `client_id`, `client_secret` | required | The secret is a reference |
| `client_auth` | `"basic"` | `basic` sends the credentials as HTTP Basic, `post` in the form (Auth0's default) |
| `scope` | none | Requested scope |
| `form_parameters` | `{}` | Extra form fields. `grant_type`, `client_id`, `client_secret`, `client_assertion`, `client_assertion_type`, `assertion` and `scope` are refused |
| `request_timeout_ms` | `10000` | Timeout of one token request |

Broker connections share one token, renewed 30 seconds before it expires. The lifetime is
`expires_in`, else the token's JWT `exp`, else five minutes. If a renewal fails, a token that is
still valid stays in use. Errors name the provider's OAuth error code, never its response body
or the secret.

#### `[sink.transport]` — connection-level tuning

```toml
[sink.transport]
max_in_flight           = 10
tls_reload_interval_ms  = 300000
socks5_proxy            = "bastion.internal:1080"

[sink.security]
protocol = "tls"
```

| Field | Default | Description |
|---|---|---|
| `max_in_flight` | `10` | Unacknowledged requests per connection. Order within a partition is kept at any value |
| `tcp_keepalive_ms` | `0` | `0` uses the OS default |
| `connections_max_idle_ms` | `0` | `0` never evicts idle connections |
| `max_connections` | `0` | `0` is unlimited |
| `tls_reload_interval_ms` | `0` | Re-read the client certificate and key this often (KIP-1288). `0` reads them once, so a rotated certificate needs a restart. Requires a TLS protocol |
| `socks5_proxy` | none | `host:port`. Tunnels every broker connection; the proxy resolves broker names |

### Codecs (`[sink.codec]`)

Kafka and HTTP sinks take a codec; the others define their own format.

| `type` | Output | Registry |
|---|---|---|
| `json` *(default)* | Compact JSON | none |
| `json_pretty` | Indented JSON, for reading by eye | none |
| `avro` | Avro binary without a header; the reader must know the schema | none |
| `protobuf` | Protobuf; `before`/`after` are UTF-8 JSON in `bytes` fields | none |
| `avro_confluent` | Confluent header + Avro | required |
| `json_schema_confluent` | Confluent header + JSON | required |
| `protobuf_confluent` | Confluent header with message index + Protobuf | required |
| `glue_avro` | AWS Glue header + Avro | [AWS Glue](#aws-glue-schema-registry-type-glue-avro) |
| `cloud_events` | CloudEvents 1.0 JSON envelope | none |
| `debezium_json` | Debezium's change-event JSON, PostgreSQL only, **experimental**; see [Debezium-compatible JSON](@/docs/debezium-json.md) | none |

Prefer `avro_confluent` to `avro`: a reader of plain Avro with the wrong schema gets plausible
wrong values, not an error.

Registry-backed codecs take `registry_ref = "<name>"` or an inline `[sink.codec.registry]`
table, not both. `json_schema_confluent` validates each event against rustcdc's JSON Schema;
`validate = false` skips that.

```toml
[sink.codec]
type         = "json_schema_confluent"
registry_ref = "prod"
validate     = true
```

### Schema registries (`[registries.<name>]`)

```toml
[registries.prod]
url      = "https://registry.example.com"
username = "SR_API_KEY"
password = { env = "SCHEMA_REGISTRY_SECRET" }
```

| Field | Default | Description |
|---|---|---|
| `url` | required | `confluent`: the API root that serves `/subjects`. `apicurio`: the **server root**; a URL with an API path is rejected |
| `flavor` | `"confluent"` | `confluent` (Confluent Platform and Cloud, Karapace, Redpanda, Apicurio's `/apis/ccompat/v7`) \| `apicurio` (native v3 API). Both write Confluent framing |
| `username`, `password` | none | Basic auth, set together |
| `token` | none | Static bearer token, read at load and never renewed |
| `[oidc]` | none | [OAuth 2 client credentials](#oauth-2-client-credentials-registries-name-oidc). Use at most one of `username`, `token` and `[oidc]` |
| `ca_cert_file` | none | PEM bundle trusted beside the system roots, also for the token endpoint |
| `allow_insecure` | `false` | Accept an `http://` URL. Development only |
| `subject_name_strategy` | `"topic_name"` | `topic_name` \| `record_name` \| `topic_record_name` |
| `auto_register` | `true` | `false` requires the subject to carry rustcdc's schema already; a different one stops the codec |
| `normalize_schemas` | `false` | Ask the registry to normalise on registration, so field order does not create new ids. Confluent flavour only |
| `preflight` | `true` | Verify reachability and compatibility at startup. Confluent flavour only |
| `apicurio_id_kind` | `"content_id"` | `content_id` (Apicurio 3's serializers) \| `global_id` (Apicurio 2's). Consumers must read the same kind, or they resolve a different schema. `apicurio` flavour only |
| `references` | `[]` | Schema references: `name`, `subject`, `version` |
| `request_timeout_ms` | `30000` | `0` uses the client default |
| `connect_timeout_ms` / `pool_max_idle_per_host` | `0` | `0` uses the client default |
| `max_cache_entries` | `0` | `0` uses the client default, 1000 |
| `retry.enabled` / `retry.max_retries` | `true` / `3` | Retries for transport errors, `429` and `5xx`, honouring `Retry-After`. Other failures are immediate |
| `retry.base_backoff_ms` / `retry.max_backoff_ms` | `100` / `5000` | Jittered exponential backoff |

For Apicurio's native API, give the server root:

```toml
[registries.apicurio]
url              = "https://apicurio.example.com"
flavor           = "apicurio"
apicurio_id_kind = "content_id"
```

**Data-contract rules are refused.** A registered schema with Confluent encryption, migration or
domain rules stops the encoder, naming the rules, because rustcdc cannot apply them. The check
reads each subject, so `auto_register = true` needs read as well as write access.

#### OAuth 2 client credentials (`[registries.<name>.oidc]`)

For a registry that accepts tokens from an identity provider, such as Confluent Cloud or one
behind Keycloak, Okta or Entra ID:

```toml
[registries.prod]
url             = "https://psrc-xxxxx.eu-central-1.aws.confluent.cloud"
logical_cluster = "lsrc-xxxxx"    # Confluent Cloud: sent as target-sr-cluster
identity_pool   = "pool-xxxx"     # Confluent Cloud: sent as Confluent-Identity-Pool-Id

[registries.prod.oidc]
token_endpoint = "https://idp.example.com/oauth2/v1/token"
client_id      = "rustcdc-orders"
client_secret  = { file = "/run/secrets/registry-client-secret" }
scope          = "schema-registry"
```

The keys are those of the [Kafka `[oidc]` block](#sink-security-sasl-oidc-oauthbearer-via-client-credentials-kip-768).

- `url` and `token_endpoint` must be `https://` on every host.
- `logical_cluster` and `identity_pool` need `[oidc]` and must match `[A-Za-z0-9._-]{1,256}`.
- The first token is requested at startup, so a refused client fails the start with the
  provider's error code. Later ones are requested when the registry is next consulted and the
  token is within 30 seconds of expiry, or past half of a shorter lifetime.
- The registry is consulted when the codec is built and, for Protobuf and JSON Schema, at the
  first event of each subject.
- A failed renewal is logged at `warn` with its cause, and a token that is still valid stays in
  use. After expiry, a timeout is retried; a refusal **or an unreachable endpoint** halts the
  pipeline as an authentication failure.

### AWS Glue Schema Registry (`type = "glue_avro"`)

Glue has its own framing, an 18-byte header with a schema-version UUID, so it does not use
`[registries.*]`. The payload is the same Avro envelope as `avro_confluent`. The codec needs the
`glue` cargo feature, which the published container image has.

```toml
[sink.codec]
type        = "glue_avro"
schema_name = "cdc-events"
```

| Field | Default | Description |
|---|---|---|
| `registry_name` | `"default-registry"` | Glue registry |
| `schema_name` | required | Schema name for the event envelope |
| `key_schema_name` | `{schema_name}-key` | Schema name for the primary-key envelope |
| `zlib_compression` | `false` | Compress the payload |
| `auto_register` | `true` | Register missing versions at startup. `false` only looks them up (`glue:GetSchemaByDefinition`) and fails the start when one is missing |

Credentials and region come from the standard AWS chain. *Limit:* the codec is tested against an
in-memory fake, not against live AWS Glue.

### Apache Iceberg

By default each captured table, and each outbox event type with a JSON Schema, gets its own typed
Iceberg table, and rows that cannot be typed go to a dead-letter table beside them. Layouts,
column types and JSON Schema are on the [Iceberg sink](@/docs/iceberg.md) page; this section
covers the connection and the commit.

**Every table is an append-only change log, not a mirror of the source table.** There is no
upsert mode: the current state is a `MERGE` or window query on the reader's side.

```toml
[sink]
type      = "iceberg"
namespace = "cdc"

[sink.catalog.rest]                    # or [sink.catalog.s3tables]; exactly one
uri        = "https://rest-catalog.example.com"
warehouse  = "s3://my-warehouse/cdc"
credential = { env = "ICEBERG_CATALOG_CREDENTIAL" }   # <client_id>:<client_secret>

[sink.table_properties]                # applied only when the sink creates the table
"write.parquet.compression-codec" = "zstd"
"write.target-file-size-bytes"    = "134217728"
```

#### Iceberg sink fields

| Field | Default | Description |
|---|---|---|
| `namespace` | `"cdc"` | Catalog namespace of every table of this sink |
| `layout` | `"table_per_source"` | `table_per_source`: a typed table per captured table or event type. `event_log`: one table of events as JSON |
| `table` | `"${schema}_${table}"`, or `"events"` for the event log | Table name template; a plain name for the event log. Characters outside `[A-Za-z0-9_]` become `_` |
| `dead_letter_table` | `"dead_letters"` | Rows that cannot be typed. `table_per_source` only |
| `json_schemas` | `{}` | JSON Schema per event type or table, usually `{ file = "…" }`. `table_per_source` only |
| `writer_id` | source slot or `server_id`, plus the sink's path | Identifies this pipeline's commits; see [effectively once](#iceberg-effectively-once) |
| `max_pending_events` / `max_pending_bytes` | `100000` / `268435456` (256 MiB) | Flush when either is exceeded |
| `max_commit_retries` | `5` | Retries on a catalog conflict |
| `retry_backoff_ms` / `retry_backoff_max_ms` | `50` / `1000` | Backoff between commit retries |
| `table_properties` | `{}` | Properties for a table the sink creates. Reserved keys such as `format-version` are refused at load |
| `catalog.rest.uri` | required | REST catalog URL |
| `catalog.rest.warehouse` | catalog default | Warehouse to ask the catalog for |
| `catalog.rest.token` / `credential` | none | Static bearer token, or `<id>:<secret>` exchanged for one. At most one; both are secret references |
| `catalog.rest.oauth2_server_uri` | `<uri>/v1/oauth/tokens` | Token endpoint for `credential` |
| `catalog.rest.oauth2_scope` | `"catalog"` | Scope for `credential` |
| `catalog.rest.properties` | `{}` | Catalog and file IO properties, see below |
| `snapshot_expiry.enabled` | `false` | See [snapshot expiry](#snapshot-expiry) |
| `snapshot_expiry.older_than_ms` | `604800000` (7 days) | Age at which snapshots are dropped. This is the readers' time-travel window |
| `snapshot_expiry.retain_last` | `10` | Snapshots always kept |
| `snapshot_expiry.interval_ms` | `3600000` | Minimum time between expiry runs |

**Table creation.** A table the sink creates is format version 2 and unpartitioned. For another
version or a partition spec (`day(_cdc_ts)` on a typed table, `day(event_ts)` on the event log),
create the table first. Data files follow the table's own `write.parquet.*` properties,
`write.target-file-size-bytes` and default partition spec.

**Refused tables.** At start and before every commit the sink refuses, naming the cause, an event
log or dead-letter table whose schema is not the documented one, and any table that sets
`encryption.key-id`, because it cannot encrypt.

**Token renewal.** A token from `credential` is renewed when a fifth of its lifetime is left. A
failed renewal is logged and retried while the current token is valid. A token without a stated
lifetime is kept until restart.

**The event log's schema** (`layout = "event_log"`):

| Id | Column | Type |
|---|---|---|
| 1 | `event_json` | string: the whole event, `unavailable_columns` included |
| 2 | `schema_name` | optional string |
| 3 | `table_name` | string |
| 4 | `operation` | string |
| 5 | `event_ts` | timestamptz |
| 6 | `source_name` | string |
| 7 | `source_offset` | string |
| 8 | `source_ts` | timestamptz |
| 9 | `fingerprint_hex` | string |
| 10 | `has_complete_after_image` | boolean: `false` when `after` is partial (PostgreSQL unchanged TOAST) |

#### Catalog: REST or S3 Tables {#catalog-rest-or-s3-tables}

`[sink.catalog.rest]` covers every Iceberg REST catalog, such as Polaris, Nessie, Gravitino,
Lakekeeper or Unity. `[sink.catalog.s3tables]` selects AWS S3 Tables:

```toml
[sink]
type      = "iceberg"
namespace = "cdc"

[sink.catalog.s3tables]
table_bucket_arn = "arn:aws:s3tables:eu-central-1:123456789012:bucket/lakehouse"
# endpoint_url   = "https://s3tables.eu-central-1.amazonaws.com"   # VPC endpoint or emulator
```

S3 Tables signs catalog calls and writes with the standard AWS credential chain, takes no storage
settings, and runs compaction, snapshot expiry and unreferenced-file removal itself.

With a REST catalog, the table's location selects the storage: `s3://`, `s3a://`, `gs://`,
`abfss://` (ADLS Gen2) or `file://`. Nothing needs configuring when the catalog vends
credentials. Otherwise S3 and GCS use their standard credential chains, and anything else goes in
`properties`:

```toml
[sink.catalog.rest]
uri = "http://127.0.0.1:8181"

[sink.catalog.rest.properties]
"s3.endpoint"            = "http://127.0.0.1:9000"   # MinIO, RustFS, Ceph
"s3.path-style-access"   = "true"
"s3.region"              = "us-east-1"
"s3.access-key-id"       = "rustcdc"
"s3.secret-access-key"   = { env = "S3_SECRET_ACCESS_KEY" }
# "header.X-Iceberg-Access-Delegation" = "vended-credentials"
```

A property that holds a credential, such as `s3.secret-access-key`, `adls.account-key`,
`gcs.credentials-json` or an `Authorization` header, must be a secret reference. `uri`,
`warehouse`, `token`, `credential`, `oauth2-server-uri` and `scope` are refused as properties:
use their own fields.

#### Snapshot expiry

The sink commits a snapshot per flush, so something must prune them. Leave `snapshot_expiry` off
when a maintenance tool or S3 Tables owns the table; turn it on when nothing else does. The sink
never expires a table with `gc.enabled = false`. A failed expiry is logged and does not stop the
pipeline.

```toml
[sink.snapshot_expiry]
enabled       = true
older_than_ms = 604800000
retain_last   = 10
```

#### Effectively once {#iceberg-effectively-once}

Each commit records its writer and its position relative to the durable checkpoint in the
snapshot summary (`rustcdc.writer`, `rustcdc.position`, `rustcdc.commit`), in every table the
flush wrote. On start the sink reads its newest snapshot in each table and compares:

| The table's position is from | Result |
|---|---|
| an older checkpoint | Ordinary restart; nothing is skipped |
| the same checkpoint | The replayed changes up to the marker are skipped, so each is in the table once |
| a newer checkpoint | The checkpoint store was reset or restored: delivery stops, naming both. Restore the checkpoint, or set a new `writer_id` to deliver again |
| a marker this sink did not write | Refused at start |
| before a rollback of the table | Refused when a snapshot from before the checkpoint is gone from the table's history, naming both. No replay would bring its rows. Make that snapshot current again, or set a new `writer_id` and snapshot the source tables again |

`writer_id` defaults to what only this pipeline reads, such as
`postgres://db:5432/app/cdc_slot#sink`. Snapshots of other writers are passed over. Two pipelines
reading one **SQL Server** database into one table must each set their own `writer_id`. A second
sink committing under the same id is refused at its commit.

*Limits:*

- Snapshot rows, schema changes and dead-letter rows of the last unsaved batches can repeat after a
  crash, and so can all of them if the pipeline changed in between; see
  [the limits](@/docs/concepts.md#what-you-still-need-to-know).
- A rollback is seen at start for the event log, and for a typed table when it is next written to.
  It is not seen once the lost snapshot has expired, nor when the table was dropped and created
  again or the catalog itself was restored from a backup.
- If other writers' commits expire this writer's newest snapshot before a restart, that resume is
  at least once.
- `rustcdc_sink_rows_skipped_on_resume_total` counts the skipped events.

**Uncertain commits.** When a catalog answers 500, 502 or 504, or the wait is cut off, the commit
may have been applied. The sink keeps the data files and checks the table when the batch is sent
again. If the commit is absent, its files are logged and counted in
`rustcdc_iceberg_orphaned_data_files_total`. It can still arrive late, so check that no snapshot
references a logged file before deleting it. An unreachable catalog or object store is retried
under the `[runtime]` recovery policy.

**Replay.** `rustcdc replay` writes under `<writer_id>-replay-<uuid>`, so it never skips rows, and
replaying one file twice delivers it twice.

### Routing tables to named sinks

Each event goes to **one** sink: the first route whose pattern matches, else `[sink]`. Patterns
follow [Table patterns](#table-patterns).

```toml
[sink]                    # receives events that match no route
type = "stdout"

[[sinks]]
name    = "kafka_all"
type    = "kafka"
brokers = "broker:9092"
topic   = "cdc.all"

[[sinks]]
name      = "iceberg_orders"
type      = "iceberg"
namespace = "cdc"

  [sinks.catalog.rest]
  uri       = "https://rest-catalog.example.com"
  warehouse = "s3://my-warehouse/cdc"

[[pipeline.routes]]
table_pattern = "public.orders"
sink          = "iceberg_orders"

[[pipeline.routes]]
table_pattern = "public.*"
sink          = "kafka_all"
```

For one topic per table use a [topic template](#topic-naming) instead: a sink per table opens a
producer each and needs a restart for every new table.

`validate-config` and startup refuse:

- two sinks with one name, or a sink without a name;
- a route to a sink no `[[sinks]]` entry declares;
- a `[[sinks]]` entry no route references;
- two routes to the same named sink.

For PostgreSQL to Kafka, [check live routing](@/docs/operations.md#doctor-kafka) to find shadowed
routes and missing topics.

### Fan-out: every event to several sinks (`type = "fan_out"`)

```toml
[sink]
type = "fan_out"

[[sink.sinks]]
type    = "kafka"
brokers = "broker:9092"
topic   = "cdc.${schema}.${table}"

[[sink.sinks]]
type = "file_jsonl"
path = "/var/log/cdc/events.jsonl"
```

Each child can shape its own copy with `[[sink.sinks.transforms]]`. Here the lakehouse keeps the
change log and Kafka gets the outbox's domain events:

```toml
[sink]
type = "fan_out"

[[sink.sinks]]                     # the change log, as captured
type      = "iceberg"
namespace = "cdc"
layout    = "event_log"

  [sink.sinks.catalog.rest]
  uri = "https://rest-catalog.example.com"

[[sink.sinks]]                     # the outbox's domain events
type    = "kafka"
brokers = "broker:9092"
topic   = "events.${table}"

  [[sink.sinks.transforms]]
  name = "outbox_inserts_only"
  [[sink.sinks.transforms.actions]]
  type           = "filter"
  include_tables = ["outbox_events"]
  include_ops    = ["insert"]

  [[sink.sinks.transforms]]
  name = "unwrap_outbox"
  [[sink.sinks.transforms.actions]]
  type  = "outbox"
  table = "outbox_events"
```

Children receive events concurrently, each in order, and the checkpoint advances only once all
have flushed. The slowest child holds back the others, and a failure in one fails the batch, so
the others can receive it again: each child is **at least once**. `effectively_once`,
transactional Kafka children and nested fan-outs are refused.

`[[sink.sinks.transforms]]` take the same actions as `[[pipeline.transforms]]` and change only that
child's copy. Every chain runs before any child is sent the event, so a chain that fails leaves
the event in no sink and `runtime.transform_error_policy` applies. The WASM runtime is
pipeline-wide only.

> **Mask in `[[pipeline.transforms]]`.** A mask in one child's chain leaves the column as captured
> for the other children.

Startup checks a Kafka child's topics under the names its chain gives them. Topics named from row
contents, such as the outbox's `event_type`, are not checked.

### Snowflake (`type = "snowflake"`)

Streams rows through the [Snowpipe Streaming high-performance REST
API](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-high-performance-rest-api).

```toml
[sink]
type        = "snowflake"
account_url = "https://myorg-myaccount.snowflakecomputing.com"
account     = "MYORG-MYACCOUNT"
user        = "CDC_SVC"
database    = "CDC"
schema      = "PUBLIC"
pipe        = "EVENTS_PIPE"
channel     = "rustcdc"

[sink.auth]
type        = "key_pair"
private_key = { env = "SNOWFLAKE_PRIVATE_KEY" }      # PKCS#8 PEM
passphrase  = { env = "SNOWFLAKE_KEY_PASSPHRASE" }   # only for an encrypted key
```

| Field | Default | Description |
|---|---|---|
| `account_url` | required | `https://` unless loopback |
| `account` / `user` | required | As in the JWT claims; upper-cased automatically |
| `database` / `schema` / `pipe` | required | The pipe the channel is opened on |
| `auth` | required | See [Authentication](#authentication) |
| `channel` | `"rustcdc"` | One ordered stream. Give each pipeline its own: two writers on one channel fence each other in a loop |
| `batch_max_rows` / `batch_max_bytes` / `batch_max_delay_ms` | `10000` / `3145728` / `1000` | Flush when any is reached. The API's request limit is 4 MiB |
| `commit_timeout_ms` | `45000` | How long a flush waits for the commit. At least 5 s below `runtime.sink_flush_timeout_ms` |
| `commit_poll_ms` | `250` | Interval between commit checks |
| `request_timeout_ms` / `max_retries` | `30000` / `5` | HTTP timeout, and retries of a retryable append failure |

#### Authentication

| `auth.type` | Fields |
|---|---|
| `key_pair` | `private_key`; `passphrase` exactly when the key is encrypted. A mismatch is refused at load |
| `programmatic_access_token` | `token` |
| `workload_identity` | `provider` (`oidc` \| `aws` \| `azure` \| `gcp`) and `token_file`, re-read on every token exchange |

Prefer workload identity where the platform offers it: there is no long-lived key.

```toml
[sink.auth]
type       = "workload_identity"
provider   = "oidc"
token_file = "/var/run/secrets/kubernetes.io/serviceaccount/token"
```

```sql
CREATE USER cdc_svc TYPE = SERVICE
  WORKLOAD_IDENTITY = (
    TYPE = OIDC
    ISSUER = 'https://oidc.eks.eu-central-1.amazonaws.com/id/EXAMPLE'
    SUBJECT = 'system:serviceaccount:cdc:rustcdc'
  );
```

#### Setup on the Snowflake side

```sql
CREATE PIPE cdc.public.events_pipe AS
  COPY INTO cdc.public.events FROM TABLE (DATA_SOURCE(TYPE => 'STREAMING'))
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;

GRANT OPERATE, MONITOR ON PIPE cdc.public.events_pipe TO ROLE cdc_role;

-- key_pair only
ALTER USER cdc_svc SET RSA_PUBLIC_KEY = 'MIIBIjANBgkq...';
```

To compare the key with the fingerprint Snowflake shows (`SHA256:` plus this value):

```bash
openssl rsa -pubin -in rsa_key.pub -outform DER \
  | openssl dgst -sha256 -binary | openssl enc -base64 -A
```

#### Snowflake delivery and recovery

`flush` waits until Snowflake has **committed** the rows, not only buffered them, for at most
`commit_timeout_ms`. A flush past that fails, and the batch is sent again on a reopened channel,
which discards uncommitted rows and skips committed ones.

Snowflake stores an offset token with the rows, a position relative to the durable checkpoint. On
restart the sink compares the two:

| The token is from | Result |
|---|---|
| an older checkpoint | Ordinary restart; nothing is skipped |
| the same checkpoint | The replayed changes up to the token are skipped |
| a newer checkpoint | The checkpoint store was reset, or another pipeline writes the channel: delivery stops. Restore the checkpoint or use a new `channel` |
| another writer (unknown format) | Preflight fails. Use a new `channel`, or drop this one to deliver its rows again |

*Limits:* snapshot rows and schema changes of the last unsaved batches can repeat after a crash, and
so can all of them if the pipeline changed in between; see
[the limits](@/docs/concepts.md#what-you-still-need-to-know). A table that was rolled back with Time
Travel is not detected, because the channel keeps its token: after a rollback, use a new `channel`
and snapshot the source tables again.

**A row Snowflake rejects stops the pipeline**, and the sink refuses to resume from a checkpoint
before it. Correct the table or the pipe, then set a new `channel`: the rows after the checkpoint
are delivered again, including those that did land.

| Metric | Meaning |
|---|---|
| `rustcdc_sink_snowflake_rows_appended_total` | Rows appended |
| `rustcdc_sink_snowflake_channel_reopens_total` | Climbing means a second writer uses the channel |
| `rustcdc_sink_snowflake_commit_wait_ms_total` | Time spent waiting for commits |
| `rustcdc_sink_rows_skipped_on_resume_total` | Rows skipped after a crash between commit and checkpoint |

*Limit:* the sink is tested against a local fake of the API, not a live Snowflake account.

### Databricks (`type = "zerobus"`)

Writes events to one Unity Catalog Delta table through [Zerobus
Ingest](https://docs.databricks.com/aws/en/ingestion/zerobus-overview).

```toml
[sink]
type              = "zerobus"
endpoint          = "https://<workspace-id>.zerobus.<region>.cloud.databricks.com"
unity_catalog_url = "https://<workspace>.cloud.databricks.com"
table             = "main.cdc.events"

[sink.auth]
type          = "oauth"
client_id     = "<service-principal-id>"
client_secret = { env = "DATABRICKS_CLIENT_SECRET" }
```

| Field | Default | Description |
|---|---|---|
| `endpoint` / `unity_catalog_url` | required | `https://` unless loopback |
| `table` | required | Three-part `catalog.schema.table`, checked at load |
| `auth` | required | `oauth` (service principal). `no_auth` is accepted only for a loopback endpoint |
| `ack_timeout_ms` | `45000` | How long a flush waits for durability. At least 5 s below `runtime.sink_flush_timeout_ms` |
| `max_inflight_records` | `10000` | Records in flight before back-pressure |
| `flush_interval_ms` | `1000` | Flush after this long |
| `recovery_enabled` | `true` | Re-establish a dropped stream and re-send unacknowledged records |

**At least once.** After a crash the sink cannot ask what was committed, so a replayed batch is
ingested again. Nothing is lost: `flush` returns only when the batch is durable, and a
retried batch is sent on a new stream. Deduplicate on
the primary key plus `source.offset`, or use `MERGE INTO`. To write several tables, use one sink
per table with `[[pipeline.routes]]`.

Metrics: `rustcdc_sink_zerobus_records_ingested_total`, `rustcdc_sink_zerobus_ack_wait_ms_total`
and `rustcdc_sink_zerobus_stream_opens_total`. A climbing open count means the stream keeps
dropping, and every reopen can add duplicates.

*Limit:* the sink is tested against an in-process fake, not a live Databricks workspace.

## 4. State backends (`[state]`)

State is the checkpoint (the resume position) and the schema history.

```toml
[state]
backend = "local_fs"                 # local_fs | kafka_topic | redis | postgresql
dir     = "/var/lib/rustcdc/state"
```

This short form uses one backend for both. To configure them separately, use `[state.offset]` and
`[state.schema_history]` instead; mixing the two forms fails the load.

### Local filesystem (default)

```toml
[state.offset]
dir = "/var/lib/rustcdc/state"
[state.schema_history]
dir = "/var/lib/rustcdc/state"
```

### Kafka compacted topic

```toml
[state]
dir = "/var/lib/rustcdc/state"        # local copy of the schema history, rewritten at each start

[state.backend.kafka_topic]
brokers = "broker1:9092,broker2:9092"
topic   = "__rustcdc_state"
```

| Field | Default | Description |
|---|---|---|
| `brokers`, `topic` | required | |
| `client_id` | `"rustcdc-server-state"` | Kafka client identifier |
| `durability_profile` | `"production"` | `production` requires a replication factor of at least 3 and `min.insync.replicas` of at least 2. `development` lifts that |
| `min_replication_factor` / `min_insync_replicas` | `3` / `2` | The least the topic must have |
| `request_timeout_ms` | `3000` | Request timeout |
| `readback_poll_timeout_ms` | `250` | Poll timeout when state is read back |
| `security` | plaintext | Same keys as [`[sink.security]`](#sink-security) |

Create the topic before the first start with `cleanup.policy=compact` and an explicit
`min.insync.replicas`, then run `rustcdc init-state --config-file cdc.toml` once. rustcdc does not
create the topic and refuses one whose configuration it cannot verify.

> **Not on Redpanda.** It does not report `min.insync.replicas`, so this backend, and with it
> `effectively_once` with a Kafka sink, does not start there.

### PostgreSQL

This example stores the checkpoint in PostgreSQL and schema history on local disk:

```toml
[state.offset]
dir = "/var/lib/rustcdc/orders"
[state.offset.backend.postgresql]
url = { env = "STATE_POSTGRES_URL" }
checkpoint_table = "orders"

[state.schema_history]
dir = "/var/lib/rustcdc/orders"
```

| Field | Default | Description |
|---|---|---|
| `url` | required | Such as `postgres://writer@pg.example.com/state?sslrootcert=/certs/ca.crt`. The server name and chain are verified |
| `checkpoint_table` | `"rustcdc_state_checkpoint"` | A namespace inside `public.rustcdc_checkpoints`, not a table. Use one per pipeline |
| `schema_history_table` | `"rustcdc_state_schema_history"` | A table for schema history, one per pipeline. Letters, digits and underscores, at most 63 characters |

Use a durable primary with `fsync` on. Run `rustcdc init-state --config-file cdc.toml` once per
**new pipeline**, with permission to create the table and insert the row; the runtime needs
`SELECT` and `UPDATE`.

For schema history in PostgreSQL, create its table first with the columns
`key text PRIMARY KEY, value bytea`. The runtime needs `SELECT`, `INSERT`, `UPDATE` and `DELETE`.

```toml
[state.schema_history.backend.postgresql]
url                  = { env = "STATE_POSTGRES_URL" }
schema_history_table = "orders_schema_history"
```

### Redis

```toml
[state.offset.backend.redis]
url      = { env = "REDIS_URL" }
key_root = "orders/"
db       = 0
```

| Field | Default | Description |
|---|---|---|
| `url` | required | `rediss://` with a trusted certificate. `redis://` only on loopback without credentials |
| `username` / `password` | none | Credentials, when not in the URL |
| `db` | `0` | Database number |
| `key_root` | `"rustcdc-state/"` | Key prefix. Use one per pipeline |

Use a dedicated Redis 7+ primary with `appendonly yes`, `appendfsync always` and
`maxmemory-policy noeviction`; startup verifies them with `CONFIG GET`. The user also needs
`EVAL`, and `EVAL_RO` for [diagnosis](@/docs/operations.md#doctor-state). Protect the
non-expiring hash at `<key_root>checkpoint-v2`. Initialise once with
`rustcdc init-state --config-file cdc.toml`. If the service denies these commands, choose another
backend.

### Single-writer enforcement

Exactly one process may own a pipeline's state. A second one refuses to start.

| Backend | Mechanism | After an owner crashes |
|---|---|---|
| `local_fs` | An advisory lock on `owner_lease.lock`, plus a lease | Replaced at once on the same Linux kernel and filesystem; otherwise when the lease expires |
| `kafka_topic` | Kafka transactional id; the broker fences the previous producer | Replaced at once |
| `redis`, `postgresql` | A token per acquisition, checked on every write | When the lease expires |

Leases last 60 seconds and are renewed every 10, also when idle. A store that does not answer is
asked again until 50 seconds have passed since the last renewal; only then does the pipeline stop.
A start that fails gives the lease back. See
[recovery](@/docs/operations.md#remote-checkpoint-recovery).

*Limits:*

- Off Linux, on another kernel, or on another mount of a network volume, only the `local_fs` lease
  decides. The lock does not stop other programs writing the directory.
- Failover that discards acknowledged writes, split primaries, manual edits and storage rollback
  void the guarantee.
- It covers checkpoint writes only. A call already sent to a source or destination can complete
  after a takeover, so use idempotent sinks.
- It does not replace `strategy: Recreate` in a
  [Kubernetes deployment](@/docs/operations.md#11-kubernetes-deployment). Without it a rollout
  starts a second pod, which refuses to start and blocks the rollout.
- SQL Server capture tables can be read by any number of processes, so that connector relies on
  the state lease alone.

## 5. Pipeline (`[pipeline]`)

### Transform rules

A rule applies its actions, in order, to the events its `when` matches; without `when` it applies
to every event.

```toml
[[pipeline.transforms]]
name = "my-rule"

  [pipeline.transforms.when]
  tables  = ["public.orders"]   # table patterns
  schemas = ["public"]          # whole schema names
  ops     = ["insert", "update"]

  [[pipeline.transforms.actions]]
  type           = "filter"
  include_tables = ["public.orders"]

  [[pipeline.transforms.actions]]
  type         = "metadata_projection"
  target_field = "_meta"
  fields       = ["schema", "table", "operation", "source_timestamp", "offset"]
```

All action types are listed under
[transform pipeline](@/docs/concepts.md#4-transform-pipeline).

`when.tables`, `filter.include_tables` and `outbox.table` are
[table patterns](#table-patterns). A blank pattern, or one with an empty part such as `public.`,
fails the load.

`exclude_ops` skips operations, like Debezium's `skipped.operations`. It cannot be combined with
`include_ops`.

```toml
[[pipeline.transforms]]
name = "skip-truncates"

  [[pipeline.transforms.actions]]
  type        = "filter"
  exclude_ops = ["truncate"]
```

#### `mask` — redact, hash or encrypt fields

```toml
[[pipeline.transforms]]
name = "redact_pii"

  [[pipeline.transforms.actions]]
  type              = "mask"
  warn_on_unmatched = true          # default

    [pipeline.transforms.actions.rules]
    email       = { type = "redact", placeholder = "***" }
    card_number = { type = "truncate", keep = 4 }
    "profile.emails.*" = { type = "redact" }   # every entry of a list in a json column
    ssn         = { type = "hmac_sha256", key = { env = "PII_HMAC_KEY" } }
    iban        = { type = "encrypt",     key = { env = "PII_AES_KEY" } }
```

| Rule `type` | Behaviour |
|---|---|
| `passthrough` | Leave unchanged. Unlisted fields get `default_rule`, which is `passthrough` unless set |
| `redact` | Replace with `placeholder` (default `"***"`) |
| `null` | Replace with JSON `null`, which consumers cannot tell from a real `NULL` |
| `truncate` | Keep the first `keep` characters. A number, object or array is shortened as its JSON text and becomes a string |
| `hmac_sha256` | Keyed, deterministic pseudonym. Joins and deduplication on the field still work. `NULL` stays `NULL` |
| `encrypt` / `decrypt` | AES-256-GCM as `enc:v1:<nonce>:<ciphertext>`, bound to its table and path. Swapping two rows' ciphertexts in one column is not detected. **Non-deterministic**: do not use it on a field consumers deduplicate on |
| `unsalted_sha256` | Deterministic hash. Obfuscation only: values from a small set are easily guessed. `NULL` stays `NULL` |

Paths are exact and dotted. A trailing `.*` matches every child one level down; use it for arrays.
A rule on an object or array masks the whole subtree.

A path below a `json` or `jsonb` column reaches into the document, and the column stays text. If the
column holds text that is not a JSON document, the rule fails instead of letting the value through.
This includes a PostgreSQL array column (`{a,b}`): name the column itself to mask all of it.

`redact`, `null`, `truncate` and `encrypt` on a primary-key column are a transform error, because
rows would share a key or change it on replay. Use `hmac_sha256` there.

Keys must be [secret references](#secrets-are-references).

#### Rules that never matched {#unmatched-rules}

A typo or a renamed column silently disables a rule. Two places report it:

- **`rustcdc_transform_rules_unmatched`**, labelled `sink`, `transform` (`<rule name>/<stage>`),
  `kind` and `rule`. It exists only for unmatched rules, so alert on `> 0`.
- A WARN per rule at shutdown that names the consequence, such as a column shipped in clear text.

`when`, `filter` and route patterns are reported too. `warn_on_unmatched = false` silences one mask
action.

#### `field_mapping` — copy, rename, set, remove

```toml
[[pipeline.transforms]]
name = "normalise_customers"
when = { tables = ["public.customers"] }

  [[pipeline.transforms.actions]]
  type   = "field_mapping"
  rename = [["region", "location"]]
  copy   = [["id", "legacy_id"]]
  remove = ["internal_notes"]
  strict = true
  [pipeline.transforms.actions.set]
  source_system = "crm"
```

With `strict = true`, a source or removal path missing from a complete row is a transform error.
With `false` the output field is silently absent. A key-only `before`, schema changes and columns
in `unavailable_columns` are never errors; copying or renaming an unavailable column marks the
destination unavailable too.

Renaming a primary-key column to another top-level name renames it in the record key. Moving it
into an object or removing it is a transform error. Do **not** `set` a key column to a literal:
every row then has the same key, and that is not detected.

#### `outbox` — unwrap the transactional-outbox pattern

```toml
[[pipeline.transforms]]
name = "unwrap_outbox"

  [[pipeline.transforms.actions]]
  type  = "outbox"
  table = "outbox_events"
```

An `INSERT` into the table becomes the domain event it carries:

| Outbox column | Becomes |
|---|---|
| `event_type` | The event's `table` |
| `payload` | The event's `after`. A JSON object, or text holding one; anything else is a transform error |
| `aggregate_id` | The key, so each aggregate keeps its order. Added to the payload when missing |

`UPDATE` and `DELETE` on the outbox table pass through unchanged. The Iceberg sink types unwrapped
events by a [JSON Schema per event type](@/docs/iceberg.md#outbox-events-and-json-schema).

### WASM transform runtime

```toml
[pipeline.transform_runtime]
mode = "wasm"

  [pipeline.transform_runtime.wasm]
  module_path        = "/etc/rustcdc/transform.wasm"
  instance_pool_size = 4
```

| Field | Default | Description |
|---|---|---|
| `module_path` | required | The module file |
| `timeout_ms` | `50` | Limit per event, without the wait for a free instance |
| `max_memory_bytes` | `8388608` (8 MiB) | Linear memory per instance |
| `max_event_bytes` | `1048576` (1 MiB) | Event JSON size. Must fit the memory limit |
| `instance_pool_size` | `1` | Events transformed at once, at most 256 |
| `fuel_yield_interval` | off | Yield to other tasks about every N instructions |

A module that exceeds a limit fails that event, and `runtime.transform_error_policy` decides what
happens next. The instance is rebuilt, so later events are not affected.

### Routes

```toml
[[pipeline.routes]]
table_pattern = "public.orders"   # first match wins
sink          = "iceberg_orders"  # a [[sinks]] name
```

See [Routing tables to named sinks](#routing-tables-to-named-sinks).

## 5b. Dead-letter queue (`[dlq]`)

The dead-letter queue records events that can never be delivered, so the pipeline continues past
them. **It is off by default**: without `[dlq]` such an event halts the pipeline. Turning it on
trades completeness for uptime, because the checkpoint then advances past an event that was not
delivered.

```toml
[dlq]
enabled   = true
type      = "file"                          # file | kafka | sqs
path      = "/var/lib/rustcdc/dlq.jsonl"
max_bytes = 134217728                       # writes beyond this are refused
```

```toml
[dlq]
enabled = true
type    = "kafka"
brokers = "kafka:9092"
topic   = "cdc.dlq"

[dlq.security]                              # same keys as [sink.security]
protocol = "sasl_ssl"

[dlq.security.sasl]
mechanism = "scram_sha_512"
username  = "rustcdc-dlq"
password  = { env = "DLQ_KAFKA_PASSWORD" }
```

```toml
[dlq]
enabled          = true
type             = "sqs"
queue_url        = "https://sqs.eu-central-1.amazonaws.com/123456789012/cdc-dlq"
```

| Target | Field | Default |
|---|---|---|
| `file` | `path` | `"/var/lib/rustcdc/dlq.jsonl"`. Mount a volume in a container, or the file is lost with it |
| `file` | `max_bytes` | `134217728` (128 MiB) |
| `kafka` | `brokers`, `topic` | required |
| `kafka` | `client_id` | `"rustcdc-dlq"` |
| `kafka` | `request_timeout_ms` | `10000` |
| `kafka` | `security` | plaintext |
| `sqs` | `queue_url` | required |
| `sqs` | `region` | inferred from the URL |
| `sqs` | `message_group_id` | `"rustcdc-dlq"`. FIFO queues only |

SQS uses the standard AWS credential chain. A record over its 256 KiB limit is kept without the
payload and marked `payload_truncated: true`; use `file` or `kafka` when the payload matters. A
failed dead-letter write stops the pipeline.

> **Quarantined records contain row data.** A `"stage": "sink"` record is a copy of the event after
> the transforms, so masking applies, but the target needs the same access control and retention as
> the sink. A record holds no row (`"event": null`) when its `stage` is `"transform"`, or when the
> event was sent to a fan-out whose children have transforms: the row at hand may contain a value
> that a child masks. Read it again from `source_offset`.

### What gets quarantined

| Outcome | Failures |
|---|---|
| **Quarantined** | An encoded payload over `runtime.max_event_bytes` or an HTTP sink's `max_pending_bytes`; an event an HTTP receiver answers with `413` or `422` when sent alone; a codec or schema-registry rejection; a Kafka producer rejection of the current record before it is queued |
| **Quarantined on request** | A transform that fails on a row, with `runtime.transform_error_policy = "dead_letter"`. The default halts |
| **Retried** | An unavailable broker, leader election, a timeout, a connection reset |
| **Halts** | Bad credentials, a revoked ACL, a missing topic, invalid configuration |

To quarantine rows a transform fails on:

```toml
[runtime]
transform_error_policy = "dead_letter"

[dlq]
enabled = true
type    = "file"
path    = "/var/lib/rustcdc/dlq.jsonl"
```

**Kafka broker rejections halt.** A rejection such as `MessageTooLarge` arrives after later rows
were sent and does not identify its record, so the batch stays uncheckpointed. Check the broker
limits before restarting; records the broker accepted can repeat.

### Operating it

Alert on any increase of `rustcdc_dlq_events_total` (`RUSTCDCEventsQuarantined`); see the
[runbook](@/docs/runbook.md#5-events-are-being-quarantined).

Each record is one JSON object with the time, `stage`, sink, table, **source offset**, error and,
for a sink failure, the event as it was sent. To replay sink failures, without running the
transforms again:

```bash
jq -c 'select(.stage == "sink") | .event' /var/lib/rustcdc/dlq.jsonl > replay.jsonl
rustcdc replay replay.jsonl --config-file cdc.toml
```

For a transform failure, fix the rule and re-read the table with an
[on-demand snapshot](#on-demand-snapshots-execute-snapshot).

The `kafka` target also sets record headers, so a topic can be filtered without parsing:

| Header | Value |
|---|---|
| `__rustcdc.dlq.source.table` | `"schema.table"`, also the record key |
| `__rustcdc.dlq.source.offset` | The skipped source position |
| `__rustcdc.dlq.stage` | `sink` or `transform` |
| `__rustcdc.dlq.sink` | The sink the event was bound for |
| `__rustcdc.dlq.exception.message` | The error, truncated to 2 KiB; the body has the full text |

## 6. Runtime (`[runtime]`)

Every field is optional. This block shows the defaults most deployments touch:

```toml
[runtime]
max_buffer_size            = 1000
sink_flush_interval_events = 100
max_poll_wait_ms           = 100
checkpoint_interval_ms     = 1000
sink_flush_timeout_ms      = 60000
max_event_bytes            = 1048576
transform_error_policy     = "halt"

[runtime.source_connection_retry]
enabled          = true
max_retries      = 5
initial_delay_ms = 300
max_delay_ms     = 10000

[runtime.idempotency]
enabled  = true
capacity = 100000
ttl_ms   = 0
```

| Field | Default | Description |
|---|---|---|
| `max_buffer_size` | `1000` | Events held in memory. Back-pressure starts here. `sink_flush_interval_events`, `sink_delivery_queue_capacity` and `prepare_parallelism` must be between 1 and this value |
| `sink_flush_interval_events` | `100` | Flush after this many events |
| `max_poll_wait_ms` | `100` | Longest source poll before a partial batch is flushed |
| `health_stall_threshold_ms` | 6 × `max_poll_wait_ms`, at least 30 s | How long the poll loop may be silent before the pipeline reports `stalled`. See [below](#when-to-set-health-stall-threshold-ms) |
| `checkpoint_interval_ms` | `1000` | How long a delivered position may wait before it is written. A crash replays at most this much and loses nothing. `0` writes per batch, the only value `effectively_once` accepts |
| `checkpoint_max_events` | `100000` | Write the position after this many events, whatever the interval |
| `prepare_parallelism` | `8` | Concurrent event preparations per batch. See [below](#when-prepare-parallelism-actually-helps) |
| `sink_delivery_queue_capacity` | `128` | Prepared events waiting for the sink |
| `sink_send_timeout_ms` | `15000` | Timeout per sink request; at most `sink_flush_timeout_ms` |
| `sink_flush_timeout_ms` | `60000` | Timeout per batch flush. Give Kubernetes `terminationGracePeriodSeconds` more |
| `sink_close_timeout_ms` | `30000` | Timeout for closing the sink at shutdown. `0` waits indefinitely |
| `max_event_bytes` | `1048576` | Largest [encoded event](#max-event-bytes-measures-the-encoded-payload) |
| `transform_error_policy` | `"halt"` | `halt` stops before the row. `dead_letter` (needs `[dlq]`) records the row's table, offset and error **without the row** and continues: recorded data loss. A rule that is itself wrong, such as a mask on a key column, stops the pipeline under both |
| `post_commit_source_confirm_policy` | `"fail_fast"` | `fail_fast` \| `continue`: what happens when confirming the position to the source fails after the checkpoint is written |
| `transaction_boundary` | `"split"` | `split` cuts batches at the buffer limits, so a sink can commit part of a source transaction. `preserve_transactions` does not, except for a transaction larger than `max_buffer_size`, which is split with a WARN |
| `validate_events` | `true` | Check every event envelope for contradictions before a sink acts on it |
| `row_shape` | `"inline"` | `inline` puts the [row's shape](@/docs/schema-evolution.md#every-row-carries-its-shape) in every event. `id` sends only its `id`, `schema` and `table`; resolve it with `GET /schemas/{id}`, which knows only shapes delivered since this process started. Refused with an Iceberg `table_per_source` sink |
| `schema_history_max_versions_per_table` | `0` | Schema versions kept per table. `0` keeps all |
| `correctness_dedup_window_size` | `50000` | Fingerprints used for the duplicate and reorder metrics |

| `[runtime.idempotency]` | Default | Description |
|---|---|---|
| `enabled` | `true` | Suppress replayed duplicates. Only events with transaction metadata or a complete primary key can be identified; others pass and are counted |
| `capacity` | `100000` | Fingerprints kept. Size it for the replay distance: older duplicates are not suppressed. Evictions are in `rustcdc_runtime_idempotency_evictions_total` |
| `ttl_ms` | `0` | Fingerprint lifetime. `0` evicts by capacity only |

`[runtime.source_connection_retry]` controls reconnects to the source.

| [Circuit breaker](@/docs/concepts.md#6-circuit-breaker) field | Default |
|---|---|
| `recoverable_error_breaker_consecutive_threshold` | `10` |
| `recoverable_error_breaker_cooldown_ms` | `30000` |
| `recoverable_error_breaker_max_open_cycles` | `3` |
| `recoverable_error_backoff_initial_ms` / `recoverable_error_backoff_max_ms` | `100` / `5000` |
| `recoverable_error_backoff_multiplier` | `2.0`, at least 1 |
| `recoverable_error_backoff_jitter_ratio` | `0.2`, 0 to 1 |

### `max_event_bytes` measures the encoded payload

For Kafka and HTTP sinks the limit applies to the codec's output (key and value); for the others,
to the event's JSON. Set it against the broker's `max.message.bytes`. An event over the limit is
never retried: it is [quarantined](#what-gets-quarantined), or halts the pipeline without `[dlq]`.

#### When to set `health_stall_threshold_ms`

Set it when `max_poll_wait_ms` is large, because the derived value grows with it: a 60 s poll wait
gives a six-minute threshold. Raise it when a slow source makes a working pipeline report
`stalled`. It must be at least `1000` and greater than `max_poll_wait_ms`.

```toml
[runtime]
max_poll_wait_ms          = 60000
health_stall_threshold_ms = 90000
```

### When `prepare_parallelism` actually helps

It helps only when preparation waits on asynchronous work, such as a pooled WASM instance; then
raise `instance_pool_size` with it. It adds no CPU workers, and Kafka encoding and sending run in
the ordered delivery loop. Compare prepare, send and flush timings first. If Kafka dominates,
[compare producer settings](@/docs/performance.md#trying-a-setting).

## 6b. Snapshots

Without a snapshot section the pipeline streams changes only. To read existing rows, choose
**one** mode:

```toml
# Blocking: the stream starts after the snapshot finishes.
snapshot_tables = ["public.orders", "public.customers"]
```

```toml
# Incremental: chunks interleave with the live stream.
[incremental_snapshot]
tables     = ["public.orders", "public.customers"]
chunk_size = 5000
```

Prefer `[incremental_snapshot]` for large tables: capture starts at once, and a restart resumes at
the last chunk.

A nonempty `snapshot_tables`, or `rustcdc run --snapshot-table`, conflicts with any
`[incremental_snapshot]` section, even an empty one. For PostgreSQL,
[check snapshot coverage](@/docs/operations.md#doctor-publication) before starting.

| Field | Default | Description |
|---|---|---|
| `tables` | `[]` | `"schema.table"` entries, read in order. An empty list still resumes unfinished work and accepts [on-demand requests](#on-demand-snapshots-execute-snapshot) |
| `chunk_size` | `5000` | Rows per chunk. Larger chunks backfill faster; smaller ones interleave more finely with the stream |
| `table_conditions` | `{}` | Row filter per `"schema.table"`, see below |

### Filtering which rows a backfill reads

`table_conditions` adds a SQL boolean expression to a table's chunk `SELECT`, like Debezium's
`additional-condition`. It does **not** filter the live stream. Qualify columns with the alias
`t`.

```toml
[incremental_snapshot]
tables = ["public.orders"]

[incremental_snapshot.table_conditions]
"public.orders" = "t.region = 'eu' AND t.created_at >= '2026-01-01'"
```

> **This is raw, trusted SQL and not a tenancy boundary.** Never build it from user input.

An invalid expression fails the first chunk read, naming the table. A condition may name a table
that is not in `tables`; it applies when that table is requested later.

### Snapshotting a table without a restart

With an `[incremental_snapshot]` section, even an empty one, a running pipeline accepts new tables
without pausing the stream, and the request survives a restart:

```bash
rustcdc snapshot public.invoices      # sends $RUSTCDC_ADMIN_WRITE_TOKEN
```

```toml
[incremental_snapshot]
tables = []
```

The same request over HTTP is under
[on-demand snapshots](#on-demand-snapshots-execute-snapshot).

## 7. Admin API (`[admin]`)

```toml
[admin]
bind        = "127.0.0.1:8080"
read_token  = { env = "RUSTCDC_ADMIN_READ_TOKEN" }
write_token = { file = "/run/secrets/rustcdc-admin-write-token" }

notification_log_file = "/var/lib/rustcdc/admin-notifications.jsonl"
audit_log_file        = "/var/log/rustcdc/audit.jsonl"
audit_signing_key     = { file = "/run/secrets/rustcdc-audit-signing-key" }

[admin.tls]
cert_file      = "/etc/rustcdc/tls/server.pem"
key_file       = "/etc/rustcdc/tls/server-key.pem"
client_ca_file = "/etc/rustcdc/tls/ca.pem"   # only for mTLS: every client needs a certificate
```

| Field | Default | Description |
|---|---|---|
| `enabled` | `true` | Serve the admin API |
| `bind` | `"127.0.0.1:8080"` | Listen address |
| `timeout_ms` | `5000` | Admin request timeout |
| `read_token` / `write_token` | none | Bearer tokens, secret references. Each opens its own scope only, and a scope without a token is closed. Read once at startup: [change one with a restart](@/docs/operations.md#token-rotation) |
| `probe_auth_mode` | `"require_read_token"` | `allow_unauthenticated_loopback` opens `/readyz` on a loopback bind |
| `tls.client_ca_file` | none | Turns on mTLS: a client without a certificate from this CA is refused, on every endpoint including the probes |
| `notification_log_file` | none | Signal notifications as JSONL |
| `audit_log_file` | none | Audit trail as JSONL |
| `audit_signing_key` | none | 64 hex characters. Without it, audit exports are unsigned |
| `audit_ip_pseudonymise` | `true` | Pseudonymise client addresses in the audit trail |
| `audit_ip_salt` | random per start | 32 hex characters. Set it to correlate addresses across restarts |
| `rate_limit_rps` / `rate_limit_burst` | `20` / `40` | Requests per second and burst. Counted separately for `/metrics`, for `/readyz` and for the other read endpoints together |
| `trusted_proxy_ips` | `[]` | Proxies whose `X-Forwarded-For` is believed |
| `ui.enabled` | `true` | Serve the [operator console](@/docs/console.md) at `/ui`. Its requests need the tokens |

The parent directories of the log files must exist.

Notifications can go to a Kafka topic:

```toml
[admin.notification_kafka]
brokers = "kafka:9092"
topic   = "cdc.notifications"
```

Its other keys are `client_id` (`"rustcdc-server-admin-notifications"`), `ack_timeout_ms` (`1000`),
`retry_backoff_ms` (`100`), `retry_max_attempts` (`5`), `compression` and `security`.

> **A non-loopback `bind` requires** both tokens, `[admin.tls]` and
> `probe_auth_mode = "require_read_token"`. Anything less fails the load.

**Rate limits** are per client address and checked before authentication, so a `429` says nothing
about the credentials. `burst` must be at least `rps`. `/healthz`, `/livez` and `/signals` are not
limited. When more than 2048 clients are tracked, a new one starts with one token instead of the
full burst.

**Behind a proxy**, `X-Forwarded-For` is read from right to left, skipping trusted proxies; the
first other address is the client. If it is not globally routable, `X-Real-IP` and then the peer
address are used. Leave `trusted_proxy_ips` empty without a proxy you control: headers are then
ignored.

### Admin API endpoints

| Method | Path | Auth | Description |
|---|---|---|---|
| `GET` | `/healthz` | none | Always 200 while the HTTP server runs |
| `GET` | `/livez` | none | 503 in the Error state, after more than 5 minutes of repeated source errors, or when the poll loop has stalled for more than 120 s |
| `GET` | `/readyz` | read | 503 when not running, after 3 consecutive source errors, or while stalled |
| `GET` | `/metrics` | read | Prometheus metrics |
| `GET` | `/status` | read | State, counters and audit trail as JSON |
| `GET` | `/config` | read | The effective configuration, credentials redacted |
| `POST` | `/signals` | write | Send a [control-plane signal](#control-plane-signals) |
| `GET` | `/notifications` | read | Recent signal notifications |
| `GET` | `/notifications/stream` | read | The same as CloudEvents 1.0, on a server-sent event stream |
| `GET` | `/schemas/{id}` | read | A row shape delivered since this process started; 404 when unknown |
| `GET` | `/lineage` | read | The last OpenLineage event and every flow; `{"enabled": false}` without [`[lineage]`](#8b-lineage-lineage) |
| `GET` | `/openapi.json` | none | OpenAPI 3.1 description |
| `GET` | `/ui` | none | The [operator console](@/docs/console.md) |

#### `/config`

```bash
curl -s -H "Authorization: Bearer $RUSTCDC_ADMIN_READ_TOKEN" \
  http://localhost:8080/config | jq .
```

Only credentials are redacted: hosts, topics, table lists and file paths are visible, and an HTTP
sink's `headers` keep their names. See
[what redaction covers](@/docs/operations.md#what-status-redaction-actually-covers).

#### `/notifications/stream`

The stream replays recent notifications, then stays open.

| Behaviour | Detail |
|---|---|
| Event types | `notification` (a CloudEvent), `lagged`, `error` |
| Event `id` | `<run>-<sequence>`, unique across restarts |
| Resuming | Send `Last-Event-ID` to receive only newer notifications. An id from before a restart delivers the whole backlog |
| Keep-alive | A comment every 15 s |
| Slow clients | More than 256 behind: a `lagged` event carries the number missed |

```bash
curl -N -H "Authorization: Bearer $RUSTCDC_ADMIN_READ_TOKEN" \
  -H "Last-Event-ID: 1767225600000000-417" \
  http://localhost:8080/notifications/stream
```

### Control-plane signals

```bash
curl -X POST http://localhost:8080/signals \
  -H "Authorization: Bearer $RUSTCDC_ADMIN_WRITE_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
        "action_type": "execute_snapshot",
        "tables": ["public.orders"],
        "conditions": { "public.orders": "tenant_id = 42" }
      }'
```

| `action_type` | Description |
|---|---|
| `log_marker` | Write `message` (required) to the audit trail and logs |
| `execute_snapshot` | Snapshot `tables` (required), optionally filtered by `conditions` |
| `pause_snapshot` / `resume_snapshot` | Suspend or resume the backfill, not the live stream |
| `stop_snapshot` | Abandon the remaining tables. Survives a restart |

Unknown fields are rejected. A payload is limited to 1 MiB, and `signal_id` and `correlation_id` to
256 bytes. Notifications shorten detail beyond 4 KiB and mark it `truncated`.

The `POST` answers `STARTED`; the outcome arrives on the audit trail and the notification stream,
after up to `runtime.max_poll_wait_ms`. The states are:

| State | Meaning |
|---|---|
| `STARTED`, `IN_PROGRESS` | Accepted, not finished |
| `COMPLETED`, `PAUSED`, `RESUMED`, `STOPPED` | Done. Sending the same `signal_id` again does nothing |
| `ABORTED` | Not done; the detail says why. The same `signal_id` can try again |

A pipeline that is blocked and does not apply the signal within 25 seconds ends it as `ABORTED`;
it is not applied later. With 128 signals waiting, the `POST` answers `503` with `Retry-After` and
records nothing.

#### On-demand snapshots (`execute_snapshot`)

Requires an [`[incremental_snapshot]`](#6b-snapshots) section, which may be empty; without it the
signal ends as `ABORTED`. It needs no signal table in the source, so it works with a read-only role
and on a replica.

| Case | Behaviour |
|---|---|
| Table not tracked | Added and read from the start |
| Table in progress | Nothing changes, so a retry is safe |
| Table complete | Read again from the start |

One unknown table fails the whole request before anything changes.

*Limit:* `COMPLETED` means that the running pipeline took the tables. They are stored with the next
checkpoint, so a process that crashes before it loses the request, whether it came over HTTP or from
Kafka. After a crash, look for the tables in `/status` and send the signal again under a new
`signal_id` if they are missing.

To check beforehand whether requests are possible:

```bash
curl -s -H "Authorization: Bearer $RUSTCDC_ADMIN_READ_TOKEN" \
  http://localhost:8080/status | jq .slo.snapshot_requests
# { "available": true, "refused_total": 0, "tables_enqueued_total": 7 }
```

`rustcdc_snapshot_requests_available` is the same as a gauge. `RUSTCDCSnapshotRequestsRefused`
alerts on `rustcdc_snapshot_requests_refused_total`.

#### Per-request row filters (`conditions`)

`conditions` maps a table to a SQL boolean expression for **this request only**, and overrides
`incremental_snapshot.table_conditions` for that table. A key that is not in `tables` is rejected.

> **Raw, trusted SQL, not a tenancy boundary.** Do not pass an end user's input into it.

`/status` shows the effective expression per table under `.incremental_snapshot`.

#### Snapshot pause / resume / stop

Pause and resume report whether they changed anything, and stop reports how many tables it dropped.
A paused snapshot stays paused after a restart.

Progress is in `/status` under `.incremental_snapshot` and in these metrics, which are absent when
no snapshot is in flight:

| Metric | Meaning |
|---|---|
| `rustcdc_incremental_snapshot_active` / `…_paused` / `…_stopped` | State. `stopped` stays set after a restart |
| `rustcdc_incremental_snapshot_generation` | Number of snapshot requests |
| `rustcdc_incremental_snapshot_tables_remaining` / `…_rows_emitted` | Progress |
| `rustcdc_incremental_snapshot_table_rows_emitted{table}` / `…_table_complete{table}` / `…_table_filtered{table}` | Per table |

### Signals from a Kafka topic

One signal per record, with the same payload and validation as `POST /signals`:

```toml
[admin.signal_ingress_kafka]
brokers  = "kafka:9092"
topic    = "cdc.signals"
group_id = "rustcdc-signals"

[admin.signal_ingress_kafka.security]   # same keys as [sink.security]
protocol = "sasl_ssl"

[admin.signal_ingress_kafka.security.sasl]
mechanism = "scram_sha_512"
username  = "rustcdc-signals"
password  = { env = "SIGNALS_KAFKA_PASSWORD" }
```

Anyone who can write to the topic can control the pipeline, so restrict it with an ACL.

- A new consumer group starts at the end of the topic. From then on, signals sent while the server
  is down run after the restart, unless the group's offsets have expired.
- An offset is committed after its signal has an outcome. A shutdown that interrupts a signal leaves
  it on the topic for the next start. The outcome can be `ABORTED`, and such a record is not
  retried: send it again.
- When the signal queue is full, reading pauses until there is room.
- A record that is not a usable signal is skipped, logged and counted under
  `.slo.signal_ingress.rejections_total` in `/status`.
- The last 10,000 settled records are listed in the state directory, so a redelivered record does
  not run twice.

`client_id` defaults to `"rustcdc-server-admin-signal-ingress"` and `poll_timeout_ms` to `500`.

*Limit:* a repeated `signal_id` is recognised only while its outcome is among the last 512 audit
entries of the running process.

## 8. Observability (`[observability]`)

Set `otlp_endpoint` to export traces and metrics to an OpenTelemetry collector.

```toml
[observability]
otlp_endpoint = "http://localhost:4317"
otlp_protocol = "grpc"
```

| Field | Default | Description |
|---|---|---|
| `otlp_endpoint` | none | Collector endpoint, usually port `4317` for gRPC and `4318` for HTTP |
| `otlp_metrics_endpoint` | `otlp_endpoint` | Separate endpoint for metrics |
| `otlp_metrics_interval_secs` | `30` | Metrics export interval |
| `otlp_protocol` | `"grpc"` | `grpc` \| `http` (protobuf) |
| `service_name` | `"rustcdc-server"` | Service name in telemetry |
| `otlp_allow_insecure` | `false` | Permit `http://` to a **non-loopback** collector. Development only: spans carry table names, column names and offsets |

```toml
[observability]
otlp_endpoint = "https://otel.example.com:4318"
otlp_protocol = "http"
```

With `http`, `/v1/traces` and `/v1/metrics` are appended to a base URL. An endpoint that already has
a path is used as written.

## 8b. Lineage (`[lineage]`)

Declaring this section reports the tables the pipeline reads and writes as
[OpenLineage](https://openlineage.io) run events. [Lineage](@/docs/lineage.md) covers what is
reported and how datasets are named.

```toml
[lineage]
job     = "orders-cdc"
url     = "https://marquez.example.com"
api_key = { env = "OPENLINEAGE_API_KEY" }
```

| Field | Default | Description |
|---|---|---|
| `job` | required | The job's name in the lineage backend |
| `namespace` | `"rustcdc"` | The job's namespace |
| `url` | none | Backend base URL; events are posted to `{url}/api/v1/lineage`. Without it the transport comes from `openlineage.yml` or `OPENLINEAGE_*`, else standard error |
| `api_key` | none | Bearer token for `url`, a secret reference |
| `interval_secs` | `10` | At most one `RUNNING` event per interval, 1-3600 |
| `source_namespace` | from `[source]` | The source's name in the lineage graph, such as `postgres://db.prod.internal:5432`. Must contain `://` |
| `description` / `owners` / `tags` | none | Job metadata |
| `allow_insecure` | `false` | Permit sending without TLS to a non-loopback host. A `url` with credentials is always refused |

## 9. Environment variables

### Fixed variables

| Variable | Flag | Description |
|---|---|---|
| `RUSTCDC_LOG_LEVEL` | `--log-level` | `trace` \| `debug` \| `info` \| `warn` \| `error` \| `off`, or per module: `info,rustcdc::source=debug` |
| `RUSTCDC_LOG_FORMAT` | `--log-format` | `text` \| `json` |
| `RUSTCDC_STATE_DIR` | `--state-dir` | State directory override (`run`, `inspect-checkpoint`) |
| `RUSTCDC_ADMIN_URL` | `--admin-url` | Admin API URL for `rustcdc status` and `rustcdc snapshot` |
| `RUSTCDC_ADMIN_READ_TOKEN` | `--admin-read-token-file` | The token `rustcdc status` sends |
| `RUSTCDC_ADMIN_WRITE_TOKEN` | `--admin-write-token-file` | The token `rustcdc snapshot` sends |

### Secrets are references

Every credential in the config names an environment variable or a file:

```toml
[source.postgres]
password = { env = "POSTGRES_PASSWORD" }

[admin]
read_token = { file = "/run/secrets/admin-read" }
```

A literal fails the load, naming the key and not the value. A relative `file` path starts at the
config file's directory. Secrets are read once, at load, so a rotated one takes effect on restart.
A state-backend `url` without a password may be literal.

### The `RUSTCDC_` config overlay

Any other `RUSTCDC_` variable is merged over the config file, with `__` between tables:
`RUSTCDC_SOURCE__HOST` sets `source.host`.

Text settings take the variable's text exactly, so `RUSTCDC_SOURCE__PASSWORD=0123` needs no quotes.
Other settings are parsed: `6543`, `true`, `[public.orders, public.items]`. An array of tables such
as `[[sinks]]` has no overlay form.

A `RUSTCDC_` variable that names no setting is an error, because `RUSTCDC_SINK_TYPE`, with one
underscore too few, would otherwise change nothing. Three kinds are exempt: the variables in the table
above and the two admin tokens, any variable the file itself reads with `{ env = "…" }`, and those
Kubernetes adds for a Service named `rustcdc`, such as `RUSTCDC_SERVICE_HOST`.
