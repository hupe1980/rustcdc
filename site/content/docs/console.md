+++
title = "Operator console"
description = "The rustcdc operator console at /ui: pipeline health and who owns a stall, replication slot headroom, incremental snapshots, activity, shapes and lineage."
weight = 65

[extra]
seo_title = "CDC pipeline console"
+++

The rustcdc console is a browser UI that `rustcdc run` serves on the admin listener at **`/ui`**
(`http://127.0.0.1:8080/ui` by default). It shows whether the pipeline works and, if not, who can fix it. It
also runs incremental snapshots.

<picture>
  <source srcset="../../console/health-dark.webp" media="(prefers-color-scheme: dark)">
  <img src="../../console/health-light.webp" alt="The Health place: a healthy verdict, the source → rustcdc → destination strip, throughput and the last batch" width="1280" height="800" loading="lazy">
</picture>

## Is the pipeline healthy? {#health}

The Health view shows the verdict in one sentence, then events per second, the last batch, the age of the last
checkpoint and uptime. During a stall the sentence names the owner (source database, destination or rustcdc), what to do and
whether a restart helps, and links the [runbook](@/docs/runbook.md).

<picture>
  <source srcset="../../console/stalled-health-dark.webp" media="(prefers-color-scheme: dark)">
  <img src="../../console/stalled-health-light.webp" alt="A stall: the destination keeps refusing a batch; the destination hop is lit; restarting will not help" width="1280" height="800" loading="lazy">
</picture>

While a large PostgreSQL transaction arrives before its commit, the view shows its size and age. Its rows are
delivered when it commits; see [large transactions](@/docs/connectors/postgres.md#large-transactions).

<picture>
  <source srcset="../../console/streaming-health-dark.webp" media="(prefers-color-scheme: dark)">
  <img src="../../console/streaming-health-light.webp" alt="A transaction streaming in before its commit: 2.1M changes so far, open for 4 min, 1.3 GB held on disk" width="1280" height="800" loading="lazy">
</picture>

For PostgreSQL, the **Replication slot** card shows how much WAL is left before the slot is lost, and what
decoding has spilled to the primary's disk. The browser tab's title follows the verdict, such as `▲ Stalled`.

## How do I run an incremental snapshot from the console? {#snapshots}

Pick the tables and start. You can pause, resume or stop the running snapshot and watch rows and chunks per
table. The configuration needs an `[incremental_snapshot]` section.

- **Only some rows** takes a SQL condition per table, such as `updated_at > now() - interval '1 day'`. It is raw
  SQL that runs with the rights of the source connection.
- The console follows a request to its result: a refusal with the reason, or completion with the row count.
- Each action has its own signal id, so a double click does not start a second snapshot.
- **The request this sends** shows the equivalent `curl` command.

<picture>
  <source srcset="../../console/snapshots-dark.webp" media="(prefers-color-scheme: dark)">
  <img src="../../console/snapshots-light.webp" alt="Snapshots: per-table progress and the start form" width="1280" height="800" loading="lazy">
</picture>

## Activity and shapes {#activity-and-shapes}

**Activity** shows the live notifications and the audit trail, newest first. **Mark** writes a marker such as
*deploy 4.2 starts* into both.

<picture>
  <source srcset="../../console/activity-dark.webp" media="(prefers-color-scheme: dark)">
  <img src="../../console/activity-light.webp" alt="Activity: a marker, a completed snapshot signal and the state transition, one row each" width="1280" height="800" loading="lazy">
</picture>

**Shapes** looks up a row shape by its id (the Kafka header `__rustcdc.row_shape` or the CloudEvents
`dataschema`) and shows its columns, types, nullability and key.

<picture>
  <source srcset="../../console/shapes-dark.webp" media="(prefers-color-scheme: dark)">
  <img src="../../console/shapes-light.webp" alt="Shapes: the columns of public.orders with declared types and the key" width="1280" height="800" loading="lazy">
</picture>

## Lineage

**Lineage** shows every source table, the destinations its rows reached, and whether each column arrived
unchanged. **Copy event** copies the last OpenLineage event. It needs a `[lineage]` section; see
[Lineage](@/docs/lineage.md).

<picture>
  <source srcset="../../console/lineage-dark.webp" media="(prefers-color-scheme: dark)">
  <img src="../../console/lineage-light.webp" alt="Lineage: three source tables flowing to Kafka topics and an Iceberg table, with the column claim per flow" width="1280" height="800" loading="lazy">
</picture>

Shortcuts: `⌘K` opens the search, `⌘1`–`⌘5` switch views.

## Who can use the console? {#access}

The console uses the [admin API](@/docs/operations.md) and has no rights of its own.

- **With admin tokens** it asks for the read token, and for the write token when an action needs it. Both stay in
  the tab's session storage until the tab closes.
- **Without tokens** it opens directly and can do what an unauthenticated `curl` can.
- Its pages cannot be framed and load resources from their own origin only.

## How do I turn the console off? {#turning-it-off}

```toml
[admin.ui]
enabled = false
```

Or build the server without the `ui` feature.

## How do I build the console from source? {#building-it-from-source}

Release binaries, the container image and Homebrew include it. From a checkout, with Node 24:

```sh
cargo xtask console             # builds crates/rustcdc-server/ui/dist
cargo build -p rustcdc-server   # embeds it
cargo xtask console-dev         # live reload against `rustcdc run` (RUSTCDC_URL, default :8080)
```
