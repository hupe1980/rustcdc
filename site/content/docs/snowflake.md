+++
title = "Snowflake source"
description = "Capture Snowflake table changes in Rust with rustcdc: enable change tracking, supply a query executor, take an initial load, and know what is not reported."
weight = 160

[extra]
seo_title = "Snowflake change data capture in Rust"
+++

rustcdc captures Snowflake changes by polling each table with the read-only **`CHANGES` clause**, through a
query executor you implement. The position lives in rustcdc's checkpoint, and delivery is at least once. The
source is library-only, behind the `snowflake` feature, which adds no dependencies.

```bash
cargo add rustcdc --features snowflake
```

## How do I set up Snowflake for capture?

```sql
ALTER TABLE analytics.public.orders SET CHANGE_TRACKING = TRUE;
-- Longer than the longest outage the pipeline has to survive.
ALTER TABLE analytics.public.orders SET DATA_RETENTION_TIME_IN_DAYS = 7;
```

Changes are tracked from then on. The role needs `SELECT` on the tables and a warehouse to run on, and no
write privilege.

## You supply the transport

Implement `SnowflakeQueryExecutor` with your HTTPS client. It owns the session and the credentials:

```rust
use async_trait::async_trait;
use rustcdc::{Result, SnowflakeQueryExecutor, SnowflakeResultSet};

#[derive(Debug)]
struct RestExecutor {
    // your HTTPS client, account URL, token source, warehouse …
}

#[async_trait]
impl SnowflakeQueryExecutor for RestExecutor {
    async fn query(&self, statement: &str) -> Result<SnowflakeResultSet> {
        // POST /api/v2/statements  → { resultSetMetaData: { rowType: [{name}] }, data: [[…]] }
        let columns: Vec<String> = todo!("rowType[].name");
        let rows: Vec<Vec<Option<String>>> = todo!("data");
        Ok(SnowflakeResultSet::new(columns, rows))
    }
}
```

- **Return every value as Snowflake's text**, and `None` for `NULL`. See
  [the value contract](@/docs/api.md#column-values-are-text-on-every-connector-and-every-path).
  The SQL REST API writes a `DATE` as days since 1970 and a timestamp as seconds, and events carry them so.
- **Keep all rows and columns, in order.**
- **Keep the server's error message.** rustcdc reads it to tell lost time travel, which is terminal, from a
  passing failure.
- **Renew the credentials yourself.** The executor lives as long as the process, and a key-pair JWT expires
  after at most an hour. `query` takes `&self`, so keep the token behind a lock.

### Which authentication methods work?

All that your client supports: key-pair JWT, OAuth, workload identity federation and programmatic access
tokens. `SnowflakeSourceConfig` has no credential field.

## Registering the source with the runtime

```rust,ignore
// Needs a live account and your own executor.
use std::sync::Arc;
use rustcdc::{CdcRuntime, SnowflakeSource, SnowflakeSourceConfig};

let snowflake = SnowflakeSourceConfig::new("ANALYTICS", "PUBLIC")
    .with_tables(["ORDERS", "CUSTOMERS"])
    .with_primary_key("ORDERS", ["ID"])
    .with_primary_key("CUSTOMERS", ["ID"])
    .with_poll_interval_ms(60_000);

let mut runtime = CdcRuntime::new(config)?;   // RuntimeSourceConfig::Disabled
runtime.register_source(Box::new(SnowflakeSource::new(
    snowflake,
    Arc::new(RestExecutor { /* … */ }) as Arc<dyn rustcdc::SnowflakeQueryExecutor>,
)?));
runtime.start().await?;
```

> **Write identifiers as Snowflake stores them.** They are quoted as given, and Snowflake folds an unquoted
> name to upper case: a table created as `orders` is found by `"ORDERS"`, not `"orders"`. The same goes for
> key columns.

`append_only` selects Snowflake's cheaper mode, which omits updates and deletes: use it only for tables that
have neither. Every field is in the
[configuration reference](@/docs/config-reference.md#snowflake-source-configuration).

## How does a poll read changes?

Time is cut into windows of `poll_interval_ms`. Once Snowflake's clock has passed a window's end, rustcdc
reads every table's changes in it:

```sql
SELECT * FROM "ANALYTICS"."PUBLIC"."ORDERS"
CHANGES(INFORMATION => DEFAULT)
AT(TIMESTAMP => TO_TIMESTAMP_LTZ(1754902800000000000, 9))
END(TIMESTAMP => TO_TIMESTAMP_LTZ(1754902860000000000, 9));
```

The checkpoint moves to a window's end once all its events are acknowledged. After a crash, the same window is
read again with the same bounds: a wider one would report the net effect of more time, and hide the delete of
a row you already have. An event's `source.offset` is `{start}-{end}:{index}/{count}`, with the
bounds in epoch nanoseconds.

`poll_interval_ms` is 30 000 by default. Each window runs a query per table and keeps the warehouse awake, so
a short interval costs more. A changed value takes effect after the first window that has events.

*Limit:* after an outage, the missed windows are read one after the other. An hour at the default is 120
queries per table.

### Snapshot and handoff

The initial load reads each table in key order at one point in time, and the stream continues from the same
point, so rows are neither missed nor repeated between the two.

- Every table needs an entry in `primary_keys`, of `NUMBER` or text columns. Without one it can be streamed,
  but not snapshotted.
- An interrupted snapshot resumes after the last delivered row. The database, schema and tables must be the
  same.
- *Limit:* a snapshot that runs longer than the tables' retention stops with an unrecoverable error.

## What the event stream cannot carry

`CHANGES` reports net effects, not a transaction log.

| | |
|---|---|
| Transactions | `Event::transaction` is always `None` |
| Intermediate versions | One event per row and window. A row inserted and deleted within a window gives none |
| Order within a window | None from the source. Each table's deletes come first, then its inserts and updates, so a key deleted and inserted again ends up present |
| Truncate and schema changes | Not reported |
| `shape` | Absent; values are text without declared types |

An update arrives as one `Update` with both images, although Snowflake reports a delete and an insert. An
update that changes the declared key arrives as a `Delete` and an `Insert`.

## Why not Snowflake Streams?

A stream moves its position only when it is consumed by a DML statement in the source account. An external
reader would need write access, and that write commits before rustcdc's checkpoint does: a crash in between
loses the changes. With `CHANGES` the reader holds the position, and a crash repeats changes instead.

## Evidence, and the gap in it

Statements, windows, update pairing, error classification, snapshots and the handoff are covered by unit
tests against a scripted executor.

**Nothing has been tested against a real Snowflake account**, because Snowflake cannot be self-hosted. That
`AT` and `END` bound the interval as documented, that the timestamps round-trip, and that
`METADATA$ISUPDATE` arrives as expected is unverified. If you run it, please
[report](https://github.com/hupe1980/rustcdc/issues) what the server did.
