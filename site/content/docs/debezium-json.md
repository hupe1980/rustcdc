+++
title = "Debezium-compatible JSON"
description = "Emit Debezium-compatible PostgreSQL change events from rustcdc with the experimental debezium_json codec: config, value types, keys, differences, refusals."
weight = 165
+++

rustcdc emits Debezium-compatible JSON through the `debezium_json` codec, which writes what Debezium's
PostgreSQL connector writes with `key.converter.schemas.enable=false` and
`value.converter.schemas.enable=false`, so a consumer written against Debezium reads rustcdc's
records unchanged: `op` codes `c` `u` `d` `r` `t` `m`, a
`source` block, typed values, the unavailable-value placeholder, null keys and tombstones where
Debezium has them.

> [!WARNING]
> **Experimental.** It tracks another project's format, so it sits outside rustcdc's 1.0
> compatibility promise. The target is **Debezium 3.6.0.Final**; a Debezium release that changes
> a mapping changes this codec in a rustcdc minor release.

```toml
[sink]
type  = "kafka"
brokers = "localhost:9092"
topic = "dbz.${schema}.${table}"

[sink.codec]
type = "debezium_json"
name = "dbz"                          # source.name — Debezium's topic.prefix (default "rustcdc")
decimal_handling_mode = "string"      # string (default) | double
# database = "inventory"              # source.db (default: the source's database)
# unavailable_value_placeholder = "__debezium_unavailable_value"
```

In a library, the codec is `rustcdc::codec::DebeziumJsonCodec` behind the `debezium-json` feature:

```rust
# #[cfg(feature = "debezium-json")] {
use rustcdc::codec::{Codec, DebeziumJsonCodec, DecimalHandlingMode};

let codec = DebeziumJsonCodec::new("dbz", "inventory")
    .with_decimal_handling_mode(DecimalHandlingMode::Double);
// A sink honours what the format asks of it: no key for a keyless row, a key change as
// delete + tombstone + create, no record for a schema change.
let delivery = codec.delivery();
assert!(delivery.unkeyed_when_keyless && delivery.split_key_changes);
# }
```

## How is compatibility verified?

A golden corpus in the crate, `fixtures/debezium_json/`, holds the same PostgreSQL statements
captured by **Debezium Server 3.6.0.Final** and by rustcdc, side by side on one publication and
two slots, in both decimal modes. A test encodes every rustcdc event and requires Debezium's key,
`op`, `before`, `after`, `message` and the `source` fields listed below, record for record. Each
mapping was checked to fail that test when planted wrong. `fixtures/debezium_json/rig/record.sh`
re-records it against a new release.

## How are PostgreSQL values typed?

Every value is typed from the row's [shape](@/docs/schema-evolution.md#every-row-carries-its-shape),
the declared type the row carries, with Debezium's defaults (`time.precision.mode = adaptive`,
`interval.handling.mode = numeric`, `binary.handling.mode = bytes`):

| PostgreSQL | JSON |
|---|---|
| `smallint`, `integer`, `bigint` | number, exact |
| `real`, `double precision` | number; `NaN`, `Infinity`, `-Infinity` as those strings |
| `numeric`, `money` | `string`: the exact decimal (`numeric` `NaN` is `"NAN"`); `double`: a number (`NaN` is `"NaN"`) |
| `boolean` | `true` / `false` |
| `date` | days since 1970-01-01 |
| `timestamp(0–3)` / `timestamp(4–6)` | epoch milliseconds / microseconds |
| `timestamptz` | UTC string, `2026-01-01T00:01:00.000000Z`; `infinity` and `-infinity` as strings |
| `time(0–3)` / `time(4–6)` | milliseconds / microseconds since midnight |
| `timetz` | UTC string, `11:14:15.5Z` |
| `interval` | microseconds, counting a year as 365.25 days and a month as 30.4375 |
| `bytea` | base64 |
| `point` | `{"x", "y", "wkb", "srid"}` |
| arrays of text, integers, `numeric`, `boolean`, `date`, `uuid` | a JSON array of the element's values |
| `json`, `jsonb`, `uuid`, `text`, `varchar`, `char`, enums, `inet`, `cidr`, `macaddr`, `xml`, ranges | the text form |

Debezium's own quirks are reproduced, because a consumer may depend on them: a
multi-dimensional array is a list of `null`s, one per outer element; a `numeric[]` holding `NaN`
is `null`; the `infinity` dates and timestamps are the fixed integers Debezium writes.

An unchanged TOASTed column under `REPLICA IDENTITY DEFAULT` is the placeholder, typed as Debezium
types it: the string for text and `jsonb`, `["…"]` for a text array, the placeholder's bytes as
integers for an integer array, and base64 for `bytea`.

## Keys and records

- A row's key is its primary key, typed like its values. A row of a table without one, and a
  truncate, have a **null** key, as in Debezium — every other codec keys those by table name.
- A logical decoding message has op `m`, the key `{"prefix": …}`, and base64 content.
- An update that changes the primary key is a delete under the old key, its tombstone, and a
  create under the new one.
- A delete under `DEFAULT` identity carries the key and every other column `null`; an update
  there has `before: null`.
- A schema-change event has no Debezium record, and is not sent.

## What differs from Debezium

- `source.version` is rustcdc's, `rustcdc-<version>`.
- `decimal_handling_mode` defaults to `string`. Debezium's default, `precise`, writes base64 bytes
  that only its schema can decode, and this format omits the schema.
- `source.ts_us` and `source.ts_ns` are the commit time's milliseconds, scaled. `sequence` and
  `xmin` are `null`.
- A snapshot row has `source.snapshot = "true"`, not Debezium's `first`/`last` markers, and its
  `lsn` and `txId` are `null`. The corpus compares neither.
- The topic is whatever the sink's `topic` renders. A message's table is `<prefix>__messages`;
  route it to `<name>.message` if consumers expect Debezium's topic.

## What does the codec refuse?

At load, naming the setting:

- a source other than PostgreSQL;
- `runtime.row_shape = "id"`, `transform_runtime.mode = "wasm"`, or any transform action but
  `filter` and `route` — each removes or changes the shape the codec types from;
- `decimal_handling_mode` other than `string` or `double`, and any other mode setting.

At encode, failing the event (to the dead-letter queue when one is configured): a value whose text
does not parse as its declared type, `money` outside the C locale's `$1,234.56` form, `bytea`
outside the `hex` output format, and types whose Debezium form it does not reproduce — the other
geometric types, `hstore`, bit strings, text search types, and arrays of other element types.
Emitting text where a consumer reads a typed value is the failure this codec exists to avoid.

*Limit:* a domain is written as its text form; Debezium types it as its base type.
