+++
title = "Connectors"
description = "Which databases rustcdc captures and how: PostgreSQL logical replication, MySQL and MariaDB binlog, SQL Server CDC tables, and the Snowflake CHANGES clause."
weight = 50
sort_by = "weight"
template = "section.html"
page_template = "page.html"
+++

rustcdc captures changes from PostgreSQL (logical replication), MySQL and MariaDB (the binary
log) and SQL Server (CDC change tables), and, in the library only, from Snowflake (the `CHANGES`
clause). Every connector produces the same [event model](@/docs/concepts.md#1-event-model), so a
sink or transform written against one source works unchanged against the others.

| Connector | Mechanism | Positioning |
|---|---|---|
| [PostgreSQL](@/docs/connectors/postgres.md) | Logical replication (`pgoutput`) | LSN |
| [MySQL / MariaDB](@/docs/connectors/mysql.md) | Binary log, row format | GTID or file + offset |
| [SQL Server](@/docs/connectors/sqlserver.md) | CDC change tables | LSN |
| [Snowflake](@/docs/snowflake.md) (library only) | `CHANGES` clause, polled | Server instant, epoch nanoseconds |

Tested database versions are on [Supported versions](@/docs/supported-versions.md).

Read the guide for your database before the first production run: each has prerequisites
that must be set on the server itself, and one of them — PostgreSQL's `REPLICA IDENTITY` —
silently changes what a `DELETE` event contains if it is left at its default.
