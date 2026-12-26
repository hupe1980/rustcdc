+++
title = "Iceberg sink"
description = "Write CDC changes to typed Apache Iceberg tables with rustcdc: table layouts, type mapping, outbox JSON Schema, dead letters and delivery guarantees."
weight = 55

[extra]
seo_title = "CDC to Apache Iceberg tables"
+++

The rustcdc Iceberg sink writes changes to Apache Iceberg tables through a REST catalog or AWS S3 Tables. By
default each captured table gets its own typed table: the source's columns plus six change columns. A row that
cannot be typed goes to a dead-letter table with the reason.

For catalog, storage, authentication and snapshot expiry, see the
[configuration reference](@/docs/configuration.md#apache-iceberg).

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

Both layouts are **append-only change logs, not mirrors**. An update is a new row with `_cdc_op = "update"`. To get
the current state, use a `MERGE` or a window over `_cdc_source_offset` in your query engine.

`table_per_source` refuses `runtime.row_shape = "id"`, because it needs the columns of each event.

## How are tables named?

`table` is a template. `${schema}` and `${table}` are the captured table's schema and name; for an outbox event
`${table}` is the event type. Characters outside `[A-Za-z0-9_]` become `_`. A template with `${schema}` stops the
pipeline at an event that has no schema, so use `${table}` for outbox events.

A template can merge tables on purpose: `"${table}"` writes `sales.orders` and `archive.orders` to `orders`. Two
names that become equal only through replaced characters, such as `order.placed` and `order_placed`, stop the
pipeline. So do two tables that a template with both `${schema}` and `${table}` gives one name, such as `a_b`.`c`
and `a`.`b_c`. **Limit:** the check compares the names seen since the start, not the tables already in the catalog.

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

Primary-key columns are required and are the table's identifier fields; all other source columns are optional. A
delete contains the old row, every other operation the new one.

| Change at the source | Effect on the table |
|---|---|
| New column | Added as optional with the first row that has it |
| Dropped column | Stays, and is NULL from then on |
| Changed type | **Never applied.** Rows go to the dead-letter table as `column_conflict` until you run `ALTER TABLE` in your engine |
| DDL statement | Not written. Use `layout = "event_log"` to keep it |

A table you create yourself keeps its partitioning and properties. Missing columns are added to it.

### How are source column types mapped to Iceberg?

A value is converted exactly or dead-lettered as `value_mismatch`; it is never rounded or clamped. A type without an
exact Iceberg counterpart is written as text.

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

MariaDB maps like MySQL. For a source without a mapping, every column is a `string`. PostgreSQL `numeric` without a
scale and MySQL `time`, a duration of up to 838 hours, have no exact counterpart and are text.

**Precision.** Iceberg stores microseconds, so the seventh digit of SQL Server's `time(7)`, `datetime2(7)` and
`datetimeoffset(7)` is cut off. A `timestamptz` is stored in UTC without the original offset.

## How are outbox events typed by JSON Schema? {#outbox-events-and-json-schema}

After the [outbox transform](@/docs/configuration.md#outbox-unwrap-the-transactional-outbox-pattern) an event is the
application's JSON payload, without declared columns. Give each event type a JSON Schema:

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

The key is the event type, or the name of a captured table whose types you want to override. The file path is relative
to the config file. A schema the sink cannot map fails the start.

| JSON Schema | Iceberg type |
|---|---|
| `"type": "integer"` | `long` |
| `"type": "number"` | `double` |
| `"type": "string", "format": "decimal", "multipleOf": 0.01` | `decimal(38,2)`, with the scale of `multipleOf`. The value is a string or a number |
| `"type": "boolean"` | `boolean` |
| `"type": "string"` | `string` |
| `"type": "string", "format": "date-time"` | `timestamptz`, from an RFC 3339 time with an offset |
| `"type": "string", "format": "date"` | `date` |
| `"type": "string", "format": "time"` | `time` |
| `"type": "string", "contentEncoding": "base64"` | `binary` |
| `"type": "object"` or `"array"` | `string`: the value's JSON text |

| Rule | |
|---|---|
| `required` | The column is required; a missing or `null` value is dead-lettered as `missing_required` |
| `"type": ["string", "null"]` | Allows `null` for a property that is not required |
| `aggregate_id` | Added as a required string column unless the schema declares it |
| Undeclared field | Dead-lettered as `unknown_field`, whatever `additionalProperties` says |
| Event type without a schema | Dead-lettered as `no_shape` |
| Refused at load | `$ref`, `oneOf`, `anyOf`, `allOf`, `not`, `if`, `patternProperties`, `additionalProperties` other than `false`, and unknown keywords |
| Accepted but **not enforced** | `enum`, `const`, `minimum`, `maximum`, `exclusiveMinimum`, `exclusiveMaximum`, `minLength`, `maxLength`, `pattern`, `minProperties`, `maxProperties`, `contentMediaType` |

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
| `unavailable_columns` | The source withheld a column's value, such as an unchanged PostgreSQL TOAST value. |
| `value_mismatch` | A value does not convert exactly to its column's type |
| `missing_required` | A required column has no value |
| `unknown_field` | The event has a field its JSON Schema does not declare |
| `column_conflict` | The table's column has another type than the event's, or a source column has a change column's name |

The alert `CDCIcebergDeadLetterRows` fires when `rustcdc_iceberg_dead_letter_rows_total{sink, reason}` increases. A
dead-lettered row counts as delivered and the checkpoint moves past it. To repair it, fix the cause and rewrite the
row from `event_json` with your query engine.

## How does the sink deliver effectively once?

Each commit stores the writer's position in the table's snapshot summary. After a crash or an uncertain commit, the
sink reads that position and skips the changes each table already holds. Snapshot rows and dead-letter rows can
repeat. `delivery_contract = "effectively_once"` therefore
works without Kafka. The limits are in the [configuration reference](@/docs/configuration.md#apache-iceberg).

## Limits of the Iceberg sink

- No upserts, equality deletes or merge on write.
- Column types are never changed and columns are never dropped.
- A table renamed at the source becomes a new Iceberg table.
- If another engine changes a column's type between a crash and the restart, a replayed row can appear both in its table
  and in the dead-letter table.
- Lineage counts a dead-lettered row under the table it was meant for.
