+++
title = "Feature policy"
description = "What rustcdc supports and what it leaves out, how a proposed change is judged, and the bar a new connector must clear, with the exception for Snowflake."
weight = 140
+++

rustcdc captures changes from PostgreSQL, MySQL, MariaDB, SQL Server and Snowflake, as an embeddable Rust
library and as a server binary built on it. It is not a managed service, and it does not aim for a large
connector catalogue. The [comparison matrix](@/docs/library-parity-matrix.md) compares it with other
embeddable libraries.

## Which capabilities are in scope?

| Area | Status |
|---|---|
| PostgreSQL, MySQL, MariaDB, SQL Server sources | Supported |
| Snowflake source (`CHANGES` clause) | Supported in the library; you supply the transport. Not tested against a live server |
| Custom sources through the `Source` trait | Supported |
| Snapshot, streaming and the handoff between them | Supported |
| Checkpoint after acknowledgement, replay after a crash | Supported |
| Schema-change events | Supported on every relational connector; DDL coverage differs per dialect |
| Sinks in the library | Standard output, JSON Lines files and fan-out. Anything else is a `SinkAdapter` you write |
| Sinks in the server | See [Configuration](@/docs/configuration.md) |
| Managed control plane, hosted UI | Out of scope |

## What must a new connector family meet?

- Deterministic integration tests in CI
- Replay and fault behaviour tested against the existing correctness rules
- A resumable source position
- Configuration, runbook and troubleshooting documentation
- A maintainer committed to fixes and new server versions

### The Snowflake exception

Snowflake cannot be self-hosted, so its connector cannot meet the first criterion. A connector to such a
service is accepted only when all of these hold:

1. The untestable part, the transport, is a trait the embedder implements.
2. Everything else is unit-tested through a scripted transport.
3. The gap is stated wherever the connector is documented.
4. Weaker event guarantees are listed: no transaction metadata, net effects per window, no order within a
   window.

## How is a proposed change classified?

| Class | Meaning | Policy |
|---|---|---|
| Core | Affects correctness or delivery semantics | Accepted if the guarantees hold |
| Extension | Adds a connector, sink or transform | Accepted if the guarantees hold |
| Platform | Adds a hosted service or control plane | Declined |
