+++
title = "Throughput and latency"
description = "rustcdc throughput and latency from PostgreSQL to Kafka: measured rows per second under both delivery contracts, and the one command that reproduces it."
weight = 135

[extra]
seo_title = "PostgreSQL to Kafka CDC throughput and latency"
+++

From PostgreSQL to one Kafka partition, rustcdc delivered a burst of 200,000 inserts at a median of **110,980 rows/s**
under `at_least_once` and **56,384 rows/s** under `effectively_once`, with the default settings on a laptop.
The [conditions](#results) are below. For continuous writes use the [sustained load test](#sustained-load), and measure
on your own machine:

```bash
cargo xtask pipeline-bench      # needs Docker; about three minutes after the first build
```

It writes 200,000 rows in transactions of 1,000, then one long transaction, then reads an initial snapshot. It **fails
instead of reporting a rate** if a row does not arrive.

## How fast is it, and what limits it? {#results}

Median rows/s, with the slowest and the fastest run:

| Broker | `compression` | At least once | Effectively once |
|---|---|---:|---:|
| Same machine | `lz4` (default) | **110,980** (90,270–117,782) | **56,384** (44,171–60,320) |
| Same machine | `none` | 51,701 (45,181–59,750) | 41,708 (39,767–44,619) |
| Same machine | `zstd` | 85,257 (60,336–110,505) | 52,683 (52,179–57,013) |
| 3 ms away | `lz4` (default) | **53,540** (51,286–54,770) | **28,799** (27,647–29,469) |
| 3 ms away | `none` | 19,576 (5,405–20,517) | 12,964 (5,147–15,583) |

`pipeline_bench` on 26 December 2026: rustcdc 0.30.0, Apple M4 Pro with Docker Desktop, PostgreSQL 19, one Apache Kafka
4.4.0 broker, 200,000 inserts in transactions of 1,000. Each row has 200 random hexadecimal characters and is about
1.2 KB of JSON. Four runs each, eight for LZ4 on the same machine, alternating between the variants. Other builds ran on
the machine at times, which widens the ranges. No run had a duplicate.

- **Waiting limits it, not the processor.** rustcdc sends a batch and waits once for the broker's confirmation. The delay
  to the broker therefore matters more than the number of cores.
- **Compression costs almost nothing.** LZ4, the default, stored these rows in 49 MB instead of 245 MB, and Zstandard in
  27 MB. Your rows repeat more than random characters do, so they shrink further. With the broker 3 ms away, LZ4 raises
  the rate from 19,576 to 53,540 rows/s.
- **A single change is not held back.** Nothing waits for a batch to fill.

## What does the benchmark measure? {#measured}

| Part | Measures |
|---|---|
| Throughput | Distinct rows, from the first write to the last arrival |
| Burst latency | Write to arrival, including the backlog. For paced traffic see the [latency tests](@/docs/reliability-testing.md#latency-and-throughput) |
| Long transaction | Time from the commit to the first and last arrival, and bytes spilled on the primary |
| Snapshot | Reading a table for the first time, without live inserts |

It uses one PostgreSQL table and one broker. Row width, number of tables and other load change the result.

## Can delivery keep up with incoming writes? {#sustained-load}

`scripts/sustained-load.sh` writes at a fixed rate and shows where a backlog starts to grow. It needs Bash, Docker with
Linux containers, OpenSSL and Python 3.10 or later:

```bash
scripts/sustained-load.sh smoke    # one short run at 5,000 rows/s, checks the setup
scripts/sustained-load.sh matrix   # the profiles below at 2,000 to 60,000 rows/s
```

| Profile | Contract | Checkpoint | Kafka batch limit |
|---|---|---|---|
| `per_batch` | `at_least_once` | Local, every batch | 16 KiB |
| `one_second` | `at_least_once` | Local, every second | 16 KiB |
| `large_batch` | `at_least_once` | Local, every second | 1,000,000 bytes (the default) |
| `transactional` | `effectively_once` | In the Kafka transaction | 16 KiB |

Each step runs for 15 seconds, twice, with 1,000-row transactions and one partition. The results mean:

| Result | Meaning |
|---|---|
| Sustained | p99 at most 250 ms, backlog growth at most 100 rows/s, drained within one second, at most 1 GiB of memory and 2 GiB of WAL |
| Overloaded | A limit was exceeded while the writer and the observer kept up |
| Inconclusive | The writer or the observer was too slow, so the step says nothing about rustcdc |

The matrix also takes a snapshot of 50,000 rows and pauses the broker for four seconds. The report is recomputed with
`python3 scripts/load/report.py <directory>`; `scripts/load/README.md` describes its format.

**These rates are not upper limits**: above them the writer or the observer can fall behind before rustcdc does. Short
runs on one partition do not establish production capacity.

## How do I measure a setting? {#trying-a-setting}

1. Check the setup with `cargo xtask pipeline-bench --smoke`. Its numbers mean nothing.
2. Change one setting. Keep the partition count and the delivery contract.
3. Repeat in reverse order on a quiet machine, to see how much the results vary.

```bash
RUSTCDC_SINK__COMPRESSION=lz4 cargo xtask pipeline-bench
cp target/pipeline-bench.json target/baseline.json
RUSTCDC_SINK__COMPRESSION=zstd cargo xtask pipeline-bench
cp target/pipeline-bench.json target/candidate.json
```

Any [setting](@/docs/configuration.md) can be tried this way: `RUSTCDC_`, then its path with two underscores between
the parts. The controls below change the load.

With several partitions check `runs[].partition_rows` first, because one hot partition decides the result. Copy
`target/pipeline-bench.json` after each run; the next one replaces it.

### Controls

Prefix each name with `PIPELINE_BENCH_`. Unknown names and values out of range fail before a container starts.

| Name | Accepted value | Effect |
|---|---|---|
| `PARTITIONS` | 1–64 | Data partitions, default 1 |
| `BATCH_BYTES` | 1–1,048,576 | Kafka `batch_size` |
| `POLL_EVENTS` | 1–1,000,000 | PostgreSQL events per poll |
| `STREAM_TXNS` | 0 or 1 | Stream in-progress PostgreSQL transactions |
| `CHECKPOINT_MS` | 0–3,600,000 | At-least-once checkpoint interval, 0 requests per batch. Transactional checkpoints always stay inside each transaction |
| `ROWS`, `PER_TXN` | 1–10,000,000 | Inserts per contract and rows per transaction |
| `SNAPSHOT_ROWS` | 0–10,000,000 | Cold snapshot rows, 0 skips |
| `BULK_ROWS`, `LONG_PASSES` | 0–10,000,000 and 0–100 | Update at most the inserted rows each pass. Set passes to 0 to skip. Otherwise use 1–10,000,000 total updates |
| `LONG_SECONDS` | 0–45 | Total requested sleep inside the long transaction |

The ports 15434 and 19094 must be free on loopback. Run one benchmark at a time.
