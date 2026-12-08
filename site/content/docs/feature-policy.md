+++
title = "Feature policy"
description = "What rustcdc supports, what it deliberately leaves out, and the criteria a new connector family must meet, including the Snowflake exception."
weight = 140
+++

rustcdc implements correctness-first change capture for PostgreSQL, MySQL, MariaDB, SQL Server
and Snowflake as an embeddable Rust library; it deliberately does not ship a managed control
plane or a catalogue of built-in library sinks. This page lists each area's status and the bar a
new connector family must clear.

## What is rustcdc's scope?

rustcdc is an embedded CDC library for Rust applications.

Primary goals:
- correctness-first event capture and delivery semantics
- embeddable runtime control inside application process boundaries
- explicit extension points for checkpointing, schema history, transforms, and adapters

Not a goal:
- matching service-platform breadth (managed control planes, hundreds of turnkey connectors)

The [comparison matrix](@/docs/library-parity-matrix.md) grades must-have, should-have and non-goal capabilities against other embeddable libraries.

## Which capabilities are in scope?

| Area | Current policy | Status |
|---|---|---|
| PostgreSQL source | Supported and maintained | Implemented |
| MySQL and MariaDB source | Supported and maintained | Implemented |
| SQL Server source | Supported and maintained | Implemented |
| Snowflake source (`CHANGES` clause) | Supported; transport supplied by the embedder, because no self-hostable server exists to test one against | Implemented, with the container-evidence exception below |
| Snapshot + stream + handoff runtime | Core behavior, correctness-critical | Implemented |
| Ack/commit barrier semantics | Core behavior, correctness-critical | Implemented |
| Deterministic replay + fault-injection tests | Core reliability practice | Implemented |
| Built-in sink catalog in the library | The library ships stdout, JSONL-file and fan-out sinks; any other destination is a `SinkAdapter` you implement. The server carries its own sinks | Intentional non-goal |
| Managed control plane / hosted UI | Outside library boundary | Intentional non-goal |
| Additional non-relational connectors | Considered when maintainability and testability meet bar | Not implemented |
| Runtime-emitted schema-change events | Emitted by every relational connector; DDL parser coverage differs per dialect | Implemented |

## What must a new connector family meet?

A new connector family should meet all of the following:
- deterministic integration test coverage in CI
- replay/fault behavior validated against existing correctness invariants
- clear source offset model with resume semantics
- operational documentation (config, runbook, troubleshooting)
- maintenance owner commitment for bugfix and version drift

### The Snowflake exception

The Snowflake source meets every criterion except the first, and cannot: Snowflake has no
self-hostable implementation to test against. Any connector to a service that cannot run
locally is held to these terms instead:

1. **The untestable part is not in the crate.** The transport — HTTPS, JWT/OAuth/WIF — is a
   trait the embedder implements. What ships is the part that *is* testable without the
   service: statement construction, window arithmetic, row mapping, error classification.
2. **The semantics are covered by unit tests through a scripted transport**, at the same
   density as a connector with containers behind it.
3. **The gap is stated wherever the connector is claimed** — in the module docs, on the
   documentation page, in the README status section, and in the parity matrix's
   "where the comparison still favours the alternatives" table.
4. **The event contract's weaker guarantees are enumerated rather than glossed** —
   no transaction metadata, net-effect windows, no source order within a window.

A connector that cannot satisfy all four does not get the exception.

## How is a proposed change classified?

- Core: affects correctness invariants or delivery semantics
- Extension: adds connector/adapter/transform capability without weakening invariants
- Platform: introduces service/control-plane behavior outside embedded-library scope

Default policy:
- accept Core and Extension changes that preserve invariants
- reject Platform changes unless project scope is explicitly revised
