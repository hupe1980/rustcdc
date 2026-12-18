+++
title = "Supported versions"
description = "Database and broker versions rustcdc is tested on: PostgreSQL 15–19, MySQL 8.4/9.7, MariaDB 10.11–12.3, SQL Server 2017–2025, Kafka and Redpanda."
weight = 15
+++

rustcdc is tested on PostgreSQL 15–19, MySQL 8.4 and 9.7, MariaDB 10.11, 11.4, 11.8 and 12.3,
SQL Server 2017, 2019, 2022 and 2025, Apache Kafka 4.4.0 and Redpanda 26.2.6. Every release runs
its container suites against these versions: the full suites (snapshot, stream,
snapshot-to-stream handoff, type fidelity, process-crash replay) on the newest, and connect,
capture and close on every other.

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

MySQL Innovation releases (26.x) and MariaDB rolling releases (13.x) are supported by their vendors
for months, not years, and are not tested.

## Does rustcdc work with older or newer releases?

Kafka compatibility follows [Krafka](https://github.com/hupe1980/krafka/blob/v0.40.0/README.md).
Its supported brokers are Apache Kafka 3.9 and later and Redpanda. The table above lists
the versions exercised by rustcdc. Protocol negotiation stays in Krafka.

- **PostgreSQL** before 15, **MySQL** 8.0 and **MariaDB** before 10.11 are out of vendor support.
  rustcdc does not refuse them, and does not test them.
- **SQL Server** 2016 is accepted at startup and not tested; 2014 and earlier are refused.
- **A newer major** than the table lists is untested. When a vendor releases one, the window
  check fails until it is added, and the newest tested release runs the full suites.

## How this stays current

The versions live in one file, `crates/rustcdc/tests/support/matrix.txt`, which every suite and CI
job reads. `cargo xtask support-window` compares it with the vendor windows and names what to add,
drop or promote; it runs before every release. The policy gate keeps this page in step with the
file.

To run any suite against another version without an edit:

```sh
RUSTCDC_TEST_POSTGRES=17-alpine CDC_RS_RUN_DOCKER_TESTS=1 \
  cargo test -p rustcdc --features postgres --test postgres_stream_integration
```
