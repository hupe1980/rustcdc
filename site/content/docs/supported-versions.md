+++
title = "Supported versions"
description = "Database and broker versions rustcdc is tested on: PostgreSQL 15–19, MySQL 8.4/9.7, MariaDB 10.11–12.3, SQL Server 2017–2025, Kafka and Redpanda."
weight = 15

[extra]
seo_title = "Supported PostgreSQL, MySQL and Kafka versions"
+++

rustcdc is tested on PostgreSQL 15–19, MySQL 8.4 and 9.7, MariaDB 10.11, 11.4, 11.8 and 12.3,
SQL Server 2017, 2019, 2022 and 2025, Apache Kafka 4.4.0 and Redpanda 26.2.6. The full suites cover snapshot,
stream, handoff, types and crash replay. The other versions are tested for connecting, capturing and closing.

| Engine | Full suites | Also tested | Vendor support window, read 2026-11-12 |
|---|---|---|---|
| PostgreSQL | 19 | 15, 16, 17, 18 | [Five years per major](https://www.postgresql.org/support/versioning/): 15 to 2027-11-11 … 19 to 2031-11-19 (read 2026-11-30) |
| MySQL | 9.7 LTS | 8.4 LTS | [Extended support for LTS releases](https://endoflife.date/mysql) ends on these dates — 8.4 to 2032-04-30, 9.7 to 2034-04-30 |
| MariaDB | 12.3 | 10.11, 11.4, 11.8 | [Long-term releases](https://mariadb.org/about/#maintenance-policy): 10.11 to 2028-02-16 … 12.3 to 2029-06-12 |
| SQL Server | 2025 | 2017, 2019, 2022 | [Fixed lifecycle](https://learn.microsoft.com/lifecycle/products/?terms=sql%20server), extended support: 2017 to 2027-10-12 … 2025 to 2036-01-06 |
| Apache Kafka | 4.4.0 | — | The newest release (sink) |
| Redpanda | 26.2.6 | — | The newest release (sink); not tracked by the window check |
| Iceberg REST catalog | rustberg 0.5.0 | — | The Iceberg sink's suite, with authentication on; any REST catalog is supported |
| S3-compatible store | RustFS 1.0.7 | — | The Iceberg suite's warehouse; AWS S3, GCS and ADLS Gen2 are supported |

MySQL Innovation releases (26.x) and MariaDB rolling releases (13.x) are not tested.

## Does rustcdc work with older or newer releases?

| Release | At startup | Tested |
|---|---|---|
| PostgreSQL before 15 | Accepted | no |
| MySQL 8.0 and earlier | Fails: the server does not know `SHOW BINARY LOG STATUS` | no |
| MariaDB before 10.11 | Accepted from 10.5, which introduced `binlog_row_metadata` | no |
| SQL Server 2016 | Accepted | no |
| SQL Server 2014 and earlier, Azure SQL Database | Refused | no |
| A newer major than listed | Accepted | no |
| Kafka 3.9 and later | Supported by the [Krafka](https://github.com/hupe1980/krafka/blob/v0.43.1/README.md) client | 4.4.0 only |

## How to test another version

The versions are listed in `crates/rustcdc/tests/support/matrix.txt`. To run a suite against another one:

```sh
RUSTCDC_TEST_POSTGRES=17-alpine CDC_RS_RUN_DOCKER_TESTS=1 \
  cargo test -p rustcdc --features postgres --test postgres_stream_integration
```
