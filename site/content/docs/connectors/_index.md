+++
title = "Connectors"
description = "Which databases rustcdc captures and how: PostgreSQL logical replication, MySQL and MariaDB binlog, SQL Server CDC tables, and the Snowflake CHANGES clause."
weight = 50
sort_by = "weight"
template = "section.html"
page_template = "page.html"
+++

rustcdc captures changes from PostgreSQL, MySQL, MariaDB and SQL Server and, in the library only, from
Snowflake. Every connector produces the same [event model](@/docs/concepts.md#1-event-model), so sinks and
transforms work the same for all of them.

| Connector | Reads | Position |
|---|---|---|
| [PostgreSQL](@/docs/connectors/postgres.md) | Logical replication (`pgoutput`) | LSN |
| [MySQL / MariaDB](@/docs/connectors/mysql.md) | Binary log, row format | GTID set (MySQL), or file and offset |
| [SQL Server](@/docs/connectors/sqlserver.md) | CDC change tables, polled | LSN |
| [Snowflake](@/docs/snowflake.md) (library only) | `CHANGES` clause, polled | Server time in nanoseconds |

Every database needs settings on the server before the first run. On PostgreSQL, also decide on
[`REPLICA IDENTITY`](@/docs/connectors/postgres.md#replica-identity): by default a `DELETE` event contains only
the key. Tested versions are listed under [supported versions](@/docs/supported-versions.md).
