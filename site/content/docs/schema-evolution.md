+++
title = "Schema evolution"
description = "Follow table changes with rustcdc: read the column names and types each row carries, react to schema-change events, and keep a versioned schema history."
weight = 50

[extra]
seo_title = "Schema evolution in CDC pipelines"
+++

When a source table changes, rustcdc keeps delivering rows, and every row event carries its table's
columns, declared types, nullability and primary key as its `shape`. A consumer can read each row without
any other event. rustcdc also emits an event for the DDL statement and records the new definition in a
versioned schema history.

## How is DDL captured?

| Source | What is reported |
|---|---|
| MySQL, MariaDB | `CREATE`, `ALTER`, `DROP` and `RENAME TABLE`, with the statement's text, inside the transaction metadata it ran in. One event per table |
| SQL Server | Changes of the table's capture instances, as `CREATE_TABLE`, `ALTER_TABLE` or `DROP_TABLE` |
| PostgreSQL | A change to a table's columns, as `ALTER_TABLE`, when its next row arrives. Creating or dropping a table is not reported |

PostgreSQL and SQL Server do not send the statement, so `statement` is a placeholder that names the table.
The parsers in `rustcdc::ddl_capture` are public. *Limit:* they cover common table statements, not every
vendor-specific clause.

## What does a schema-change event look like?

| Field | Value |
|---|---|
| `op` | `schema_change` |
| `schema` | The affected schema |
| `table` | `<table>__ddl_events` |
| `after` | `ddl_type`, `schema`, `table`, `statement`, and where known `result_schema` and `schema_diff` |

`result_schema` is absent for a `DROP TABLE`, and for a `CREATE TABLE` that lists no columns (`LIKE`,
`AS SELECT`): the first row's shape supplies them.

## Every row carries its shape

```json
{
  "op": "insert",
  "table": "orders",
  "after": { "id": "9", "amount": "12.5000" },
  "shape": {
    "id": "3f1c…",
    "schema": "public",
    "table": "orders",
    "columns": [
      { "name": "id",     "data_type": "bigint",        "nullable": false },
      { "name": "amount", "data_type": "numeric(12,4)", "nullable": false }
    ],
    "primary_key": ["id"]
  }
}
```

`data_type` is the source's own type syntax with its modifier. A type that cannot be read is `unknown`.

| Source | Example |
|---|---|
| PostgreSQL | `numeric(12,4)`, `character varying(64)`, enum and domain names |
| MySQL, MariaDB | `decimal(12,4)`, `int unsigned`, `enum('a','b')` |
| SQL Server | `decimal(12,4)`, `nvarchar(255)`, `datetime2(3)` |

`id` identifies the content: a table altered from A to B and back to A has A's
id again. CloudEvents output sets `dataschema` to `urn:rustcdc:row-shape:<id>`, and
the server's Kafka sink sets the `__rustcdc.row_shape` header. With `runtime.row_shape = "id"` the server
sends only `id`, `schema` and `table`.

### How exact is the shape?

| Source | Stream rows | Limit |
|---|---|---|
| PostgreSQL | Types as of the row | Nullability and primary key are the catalogue's when the table was last read, which can be later than the row |
| MySQL, MariaDB | The catalogue's columns, only when they agree with the row's binlog table map | A change within one type family, such as `varchar(64)` to `varchar(128)`, is not detected: an older row can carry the newer declaration |
| SQL Server | The capture instance's columns | A new column appears with a new capture instance |

Snapshot rows carry the catalogue read at the snapshot's start; incremental snapshots read it before each
chunk. *Limit:* a type change between that read and the chunk's is not detected.

### When does a row carry no shape?

A missing shape means unknown, never "no columns":

- the Snowflake source, and custom sources that do not set one;
- truncates, and offline snapshots, which have no catalogue;
- MySQL and MariaDB rows whose table map disagrees with the catalogue, usually while the stream catches up
  past an `ALTER`;
- rows a transform changed. A projection keeps a narrowed shape with a new `id`, unless it drops a key
  column. A rename, copy, literal, mask, hash, unwrap, outbox or WASM stage removes it.

### How is `id` computed?

It is the lowercase hex SHA-256 of `rustcdc/v2/row-shape` followed by `schema`, `table`, the column count,
then per column `name`, `data_type` and one byte (`1` nullable, `0` not), then the key count and each key
column. A string is its 4-byte big-endian length and its UTF-8 bytes; a count is 4 bytes big-endian.

## How is schema history stored?

In a `SchemaHistory` store, which the runtime writes when a DDL statement or a changed row shape arrives.
The default retention keeps the last 256 versions per table;
`RuntimeConfig::with_schema_history_retention(...)` changes it.

| Store | Use |
|---|---|
| `InMemorySchemaHistory` | Tests. Empty after a restart |
| `FileSchemaHistory` | Production, one process. Written atomically with `fsync` |
| Your own `SchemaHistory` | A shared or replicated store |

| Method | Purpose |
|---|---|
| `latest_schema(table)` | The current definition |
| `get_schema_at_version`, `get_schema_at_timestamp` | An earlier definition |
| `record_ddl(ddl_id, ddl)` | Appends a change and returns its version |
| `apply_retention(policy)` | Removes old versions |

A custom store must make `record_ddl` idempotent on `ddl_id`: a repeated id returns the version it already
has. A crash can replay a statement, and applying it twice would fail on every restart. An empty id opts
out.

| Error while recording | Effect |
|---|---|
| The history does not know the table a statement alters | Logged at ERROR; the event is still delivered |
| The store fails on a statement (I/O, lost lease) | The poll fails |
| Anything while recording a row's shape | The pipeline stops with `Error::Unrecoverable`; a restart redelivers the row |
