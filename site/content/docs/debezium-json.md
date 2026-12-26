+++
title = "Debezium-compatible JSON"
description = "Feed existing Debezium consumers from rustcdc: configure the debezium_json codec, see how PostgreSQL values and keys are written, and what differs."
weight = 165
+++

The `debezium_json` codec writes what Debezium's PostgreSQL connector writes with
`schemas.enable=false`, so a consumer written against Debezium reads rustcdc's records unchanged, apart
from the [differences](#what-differs-from-debezium) below. It covers the `op` codes, the `source` block,
typed values, the unavailable-value placeholder, null keys and tombstones.

> [!WARNING]
> **Experimental.** It tracks another project's format, so it is outside the compatibility promise. The
> target is **Debezium 3.6.0.Final**.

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

In the library, the codec is `DebeziumJsonCodec`, behind the `debezium-json` feature:

```rust
# #[cfg(feature = "debezium-json")] {
use rustcdc::codec::{Codec, DebeziumJsonCodec, DecimalHandlingMode};

let codec = DebeziumJsonCodec::new("dbz", "inventory")
    .with_decimal_handling_mode(DecimalHandlingMode::Double);
// Your sink has to follow these: no key for a keyless row, a key change as
// delete + tombstone + create, no record for a schema change.
let delivery = codec.delivery();
assert!(delivery.unkeyed_when_keyless && delivery.split_key_changes);
# }
```

## How is compatibility verified?

By a recorded corpus: the same PostgreSQL statements captured by **Debezium Server 3.6.0.Final** and by
rustcdc, in both decimal modes. A test encodes every rustcdc event and compares it with Debezium's record:
the key, `op`, `before`, `after`, `message` and the comparable `source` fields.

## How are PostgreSQL values typed?

By the declared types in the row's [shape](@/docs/schema-evolution.md#every-row-carries-its-shape), with
Debezium's defaults (`time.precision.mode = adaptive`, `interval.handling.mode = numeric`,
`binary.handling.mode = bytes`):

| PostgreSQL | JSON |
|---|---|
| `smallint`, `integer`, `bigint`, `oid` | number, exact |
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

As in Debezium, a multi-dimensional array is a list of `null`s, one per outer element, a `numeric[]`
holding `NaN` is `null`, and `infinity` in a `date` or `timestamp` is a fixed integer.

An unchanged TOASTed column under `REPLICA IDENTITY DEFAULT` is the placeholder, typed as Debezium
types it: the string for text and `jsonb`, `["…"]` for a text array, the placeholder's bytes as
integers for an integer array, and base64 for `bytea`.

## Keys and records

- A row's key is its primary key, typed like its values. A row of a table without one, and a
  truncate, have a **null** key. Every other codec keys those by table name.
- A logical decoding message has op `m`, the key `{"prefix": …}`, and base64 content.
- An update that changes the primary key is a delete under the old key, its tombstone, and a
  create under the new one. If the source did not send a column's value, the event is
  [refused](@/docs/concepts.md#updates-that-change-the-primary-key) instead of carrying the
  placeholder, because the delete removes the row that has the value.
- A delete under `DEFAULT` identity carries the key and every other column `null`; an update
  there has `before: null`.
- A schema-change event has no Debezium record, and is not sent.

## What differs from Debezium

- `source.version` is rustcdc's, `rustcdc-<version>`.
- `decimal_handling_mode` defaults to `string`. Debezium's default, `precise`, writes base64 bytes
  that only its schema can decode.
- `source.ts_us` and `source.ts_ns` are the commit time's milliseconds, scaled. `sequence` and
  `xmin` are `null`.
- A snapshot row has `source.snapshot = "true"`, not Debezium's `first`/`last` markers, and its
  `lsn` and `txId` are `null`.
- The topic is whatever the sink's `topic` renders. A message's table is `<prefix>__messages`;
  route it to `<name>.message` if consumers expect Debezium's topic.

## What does the codec refuse?

At load, naming the setting:

- a source other than PostgreSQL;
- `runtime.row_shape = "id"`, `pipeline.transform_runtime.mode = "wasm"`, or any transform action except
  `filter` and `route`, because they remove the shape;
- `decimal_handling_mode` other than `string` or `double`.

At encode, failing the event (to the dead-letter queue when one is configured):

- a value whose text does not parse as its declared type;
- `money` outside the C locale's `$1,234.56` form, and `bytea` outside the `hex` output format;
- geometric types other than `point`, `hstore`, bit strings, text search types, `vector`,
  `halfvec`, `sparsevec`, and arrays of other element types.

*Limit:* a type this codec does not know is written in its text form. That is right for an enum. A
domain, which Debezium types as its base type, and a composite type look the same to the codec.
