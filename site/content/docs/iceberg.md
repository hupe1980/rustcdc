+++
title = "Iceberg sink"
description = "Write CDC changes to typed Apache Iceberg tables with rustcdc: table layouts, column type mapping, outbox JSON Schema, dead-letter table, effectively-once delivery."
weight = 55
+++

The rustcdc Iceberg sink writes captured changes into Apache Iceberg tables through a REST
catalog or AWS S3 Tables. By default each captured table gets **its own typed table**: the
source's columns as Iceberg columns, plus six change columns. An outbox event type is typed by
the JSON Schema you give it. A row that cannot be typed goes to a **dead-letter table** with the
reason; it is never dropped and never blocks the pipeline.

The connection settings — catalog, storage, authentication, table properties, snapshot
expiry — are in the [configuration reference](@/docs/configuration.md#apache-iceberg).

## Which layout should I choose?

```toml
[sink]
type              = "iceberg"
namespace         = "cdc"
layout            = "table_per_source"   # default; or "event_log"
table             = "${schema}_${table}" # default for table_per_source; "events" for event_log
dead_letter_table = "dead_letters"       # default

[sink.json_schemas]
"order.placed" = { file = "schemas/order_placed.json" }

[sink.catalog.rest]
uri   = "https://rest-catalog.example.com"
token = { env = "ICEBERG_TOKEN" }
```

| Layout | Writes | Use it when |
|---|---|---|
| `table_per_source` | One typed table per captured table or outbox event type, named by `table`. Rows that cannot be typed go to `dead_letter_table` | You query the data: columns are columns, with their types |
| `event_log` | One table, named by `table`, holding every event as JSON next to its metadata | You keep a raw change log for replay or audit and type it downstream |

Both are **append-only change logs, not mirrors**. An update is a new row with `_cdc_op =
"update"`; nothing merges it into the previous one. The current state of a row is a `MERGE` or
a window over `_cdc_source_offset` on the reader's side.

`table_per_source` needs the columns of each event. It refuses `runtime.row_shape = "id"`, which
delivers only a reference to them, at load.

## How are tables named?

`table` is a template. `${schema}` and `${table}` are the captured table's schema and name; for
an outbox event, `${table}` is the event type. Every character outside `[A-Za-z0-9_]` becomes
`_`, so `order.placed` becomes `order_placed`. A template that names `${schema}` stops the
pipeline at an event that has no schema; `${table}` alone is the usual outbox template.

Two source tables share one Iceberg table when the template says so: `table = "${table}"`
merges `sales.orders` and `archive.orders` into `orders`, on purpose. Two that meet **only**
because characters were replaced, such as `order.placed` and `order_placed`, stop the pipeline
with an error naming both, rather than mixing their rows. The check sees the names one run
meets: a table that appears only after a restart is compared with the names that run has
seen, not with the tables already in the catalog.

## What does a typed table contain?

A table the sink creates has the source's columns, in the order the source declares them, and
then the change columns:

| Column | Type | Holds |
|---|---|---|
| `_cdc_op` | string | `insert`, `update`, `delete`, `read` (a snapshot row) |
| `_cdc_ts` | timestamptz | When rustcdc processed the event |
| `_cdc_source_ts` | timestamptz | When the source committed it |
| `_cdc_source_offset` | string | The source position: an LSN, a binlog position, an LSN and sequence |
| `_cdc_source_table` | string | `schema.table` as captured, or as a transform renamed it |
| `_cdc_key_only` | boolean | `true` when a delete carried only the key: the other columns are absent, not NULL in the source |

The primary key's columns are required and declared as the table's identifier fields. Every
other source column is optional. A delete writes its pre-image. An insert, update or snapshot
read writes its post-image.

**Schema evolution.** A column that appears in the source is added to the table as an optional
column at the next row that carries it. A column the source drops stays in the table and is
NULL from then on. A column is **never retyped**: a row whose column now has another type than
the table's is dead-lettered as `column_conflict`, and the table keeps its type. Change the type
in the table yourself, with your engine's `ALTER TABLE`, then the rows flow again.

A table you create yourself is used as it is, with its own partition spec and file properties:
the columns it lacks are added as optional, and a row whose column has another type in the table
is dead-lettered as `column_conflict`.

**DDL is not written.** A schema-change event carries no row; the table follows the rows that
carry the new columns. Keep the DDL itself with `layout = "event_log"`.

### How are source column types mapped to Iceberg?

The sink maps each column's declared type, as the source reports it, to an Iceberg type. A value
is converted exactly or not at all: a decimal that would lose digits, a date that does not
exist, a number that overflows the column is dead-lettered as `value_mismatch`, never rounded or
clamped. A type with no exact Iceberg counterpart is written as its text.

| Source | Declared type | Iceberg type |
|---|---|---|
| PostgreSQL | `smallint` | `int` |
| PostgreSQL | `integer` | `int` |
| PostgreSQL | `bigint` | `long` |
| PostgreSQL | `real` | `float` |
| PostgreSQL | `double precision` | `double` |
| PostgreSQL | `numeric(10,2)` | `decimal(10,2)` |
| PostgreSQL | `numeric` | `string` |
| PostgreSQL | `boolean` | `boolean` |
| PostgreSQL | `date` | `date` |
| PostgreSQL | `time without time zone` | `time` |
| PostgreSQL | `timestamp without time zone` | `timestamp` |
| PostgreSQL | `timestamp with time zone` | `timestamptz` |
| PostgreSQL | `bytea` | `binary` |
| PostgreSQL | `uuid` | `string` |
| PostgreSQL | `jsonb` | `string` |
| PostgreSQL | `integer[]` | `string` |
| MySQL | `tinyint` | `int` |
| MySQL | `int` | `int` |
| MySQL | `int unsigned` | `long` |
| MySQL | `bigint` | `long` |
| MySQL | `bigint unsigned` | `decimal(20,0)` |
| MySQL | `bit(1)` | `long` |
| MySQL | `bit(64)` | `decimal(20,0)` |
| MySQL | `year` | `int` |
| MySQL | `float` | `float` |
| MySQL | `double` | `double` |
| MySQL | `decimal(10,2)` | `decimal(10,2)` |
| MySQL | `date` | `date` |
| MySQL | `datetime(6)` | `timestamp` |
| MySQL | `timestamp(6)` | `timestamptz` |
| MySQL | `time` | `string` |
| MySQL | `varbinary(16)` | `binary` |
| MySQL | `json` | `string` |
| MySQL | `enum('a','b')` | `string` |
| SQL Server | `tinyint` | `int` |
| SQL Server | `int` | `int` |
| SQL Server | `bigint` | `long` |
| SQL Server | `real` | `float` |
| SQL Server | `float` | `double` |
| SQL Server | `decimal(18,4)` | `decimal(18,4)` |
| SQL Server | `money` | `decimal(19,4)` |
| SQL Server | `smallmoney` | `decimal(10,4)` |
| SQL Server | `bit` | `boolean` |
| SQL Server | `date` | `date` |
| SQL Server | `time(7)` | `time` |
| SQL Server | `datetime2(7)` | `timestamp` |
| SQL Server | `datetimeoffset(7)` | `timestamptz` |
| SQL Server | `varbinary(max)` | `binary` |
| SQL Server | `rowversion` | `binary` |
| SQL Server | `uniqueidentifier` | `string` |

MariaDB maps as MySQL. A source the sink has no mapping for writes every column as `string`.

Why some are text: an unconstrained PostgreSQL `numeric` has no scale to store at; MySQL `time`
is a duration of up to 838 hours, not a time of day; arrays, JSON, ranges, enums and
geometry have no Iceberg primitive that holds them exactly.

**Precision.** Iceberg stores time to the microsecond. SQL Server `time(7)`, `datetime2(7)` and
`datetimeoffset(7)` carry 100 ns; the seventh digit is truncated. A `timestamptz` is stored in
UTC; the source's offset is applied, not kept.

## How are outbox events typed by JSON Schema? {#outbox-events-and-json-schema}

An outbox event has no columns to read: after the [outbox transform](@/docs/configuration.md#outbox-unwrap-the-transactional-outbox-pattern) its
row is the application's payload, keyed by `aggregate_id`. Give each event type a JSON Schema,
and its rows are typed by it:

```toml
[[pipeline.transforms]]
name = "unwrap_outbox"
  [[pipeline.transforms.actions]]
  type  = "outbox"
  table = "outbox"

[sink]
type      = "iceberg"
namespace = "cdc"
table     = "${table}"

[sink.json_schemas]
"order.placed" = { file = "schemas/order_placed.json" }
```

```json
{
  "type": "object",
  "properties": {
    "amount":    { "type": "string", "format": "decimal", "multipleOf": 0.01 },
    "placed_at": { "type": "string", "format": "date-time" },
    "lines":     { "type": "array" }
  },
  "required": ["amount", "placed_at"],
  "additionalProperties": false
}
```

The key is the event type, as the transform writes it to the event's table. A schema keyed by a
captured table's name types that table instead of its columns. The file path is relative to
the configuration file; the schema is read and checked at load, and a schema the sink cannot map
is refused there, naming its key and the keyword.

| JSON Schema | Iceberg type |
|---|---|
| `"type": "integer"` | `long` |
| `"type": "number"` | `double` |
| `"type": "string", "format": "decimal", "multipleOf": 0.01` | `decimal(38,2)`: the scale is the number of places in `multipleOf`; the value may be a string or a number |
| `"type": "boolean"` | `boolean` |
| `"type": "string"` | `string` |
| `"type": "string", "format": "date-time"` | `timestamptz`, from an RFC 3339 time with an offset |
| `"type": "string", "format": "date"` | `date` |
| `"type": "string", "format": "time"` | `time` |
| `"type": "string", "contentEncoding": "base64"` | `binary` |
| `"type": "object"` or `"array"` | `string`: the value's JSON text |

A property in `required` is a required column; a value of `null` for it is dead-lettered as
`missing_required`. `"type": ["string", "null"]` admits null for a property that is not
required. `aggregate_id` is added as a required string column when the schema does not declare
it.

**What the sink refuses.** `$ref` anywhere, composition (`oneOf`, `anyOf`, `allOf`, `not`,
`if`), `patternProperties`, `additionalProperties` other than `false`, and any keyword not
listed here. The sink never fetches anything a schema names. A field the schema does not
declare is dead-lettered as `unknown_field`, whatever `additionalProperties` says.

**What the sink does not check.** `enum`, `const`, `minimum`, `maximum`, `exclusiveMinimum`,
`exclusiveMaximum`, `minLength`, `maxLength`, `pattern`, `minProperties`, `maxProperties` and
`contentMediaType` are accepted, so a schema you also use elsewhere loads unchanged, and they
are **not enforced**: a value outside them is written. The sink checks only that a value
converts exactly to its column's type.

An event type with no schema is dead-lettered as `no_shape`; no table is created for it.

## What goes to the dead-letter table? {#the-dead-letter-table}

A row that cannot be written to its table is written to `dead_letter_table`, in the same commit
as the rows around it:

| Column | Type | Holds |
|---|---|---|
| `reason` | string | One of the reasons below |
| `detail` | string | What exactly: the column, the value's problem, the conflicting types |
| `target_table` | string | The table the row was meant for |
| `source_table` | string | `schema.table` as captured, or as a transform renamed it |
| `operation` | string | The event's operation |
| `event_ts` | timestamptz | When rustcdc processed the event |
| `source_offset` | string | The source position, to find the change at the source |
| `event_json` | string | The event as the sink received it, after every transform |

| Reason | When |
|---|---|
| `no_shape` | The event has no columns and no JSON Schema is configured for it |
| `no_row` | The event carries no row: a truncate, a logical decoding message, a delete without a pre-image |
| `unavailable_columns` | The source withheld a column's value, such as an unchanged PostgreSQL TOAST value. Writing NULL would claim a value the row never had |
| `value_mismatch` | A value does not convert exactly to its column's type |
| `missing_required` | A required column has no value |
| `unknown_field` | The event has a field its JSON Schema does not declare |
| `column_conflict` | The table's column has another type than the event's, or a source column has a change column's name |

`rustcdc_iceberg_dead_letter_rows_total{sink, reason}` counts them; the shipped alert
`CDCIcebergDeadLetterRows` fires on any increase. A dead-lettered row counts as delivered: the
checkpoint moves past it, and replaying it is a query over `event_json`.

## How does the sink deliver effectively once?

Every table committed in one flush carries the same commit id and this writer's position in its
snapshot summary, each table at its own last row. A restart reads each table's newest marker of
this writer and skips, per table, what that table already holds. A crash after some tables of a
flush committed and before the others did therefore delivers the rest once, and a crash after
all committed and before the checkpoint moved delivers nothing twice. `delivery_contract =
"effectively_once"` is accepted with no Kafka anywhere.

The markers, their resume cases and their limits are in the [configuration
reference](@/docs/configuration.md#apache-iceberg).

## Limits of the Iceberg sink

- **The change log is not a current-state table.** There is no upsert, no equality delete, no
  merge on write.
- **A column is never retyped or dropped by the sink.** Evolving a type is an `ALTER TABLE` on
  your side.
- **JSON Schema validation keywords are not enforced**, only types (see above).
- **Sub-microsecond time is truncated** (SQL Server's seventh digit).
- **A table renamed at the source** becomes a new table under its new name; the old one stops
  receiving rows.
- **A table retyped by another engine between a crash and the restart** can dead-letter a
  replayed row that already landed before the retype: the row then appears in its table and in
  the dead-letter table.
- **Lineage counts a dead-lettered row under its target table**, as an output of the table it
  was meant for.
