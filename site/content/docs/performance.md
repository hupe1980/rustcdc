+++
title = "Throughput and latency"
description = "rustcdc throughput and latency from PostgreSQL to Kafka: measured rows per second under both delivery contracts, and the one command that reproduces it."
weight = 135
+++

On one Kafka partition, a burst of inserts from PostgreSQL reached Kafka at **26,077–42,757 rows/s** under
`at_least_once` and **27,279–27,749 rows/s** under `effectively_once`, with the default 256 KiB batch target. The
[conditions](#batch-bytes) are below. For continuous writes use the [sustained load test](#sustained-load), and measure
on your own machine:

```bash
cargo xtask pipeline-bench      # needs Docker; about three minutes after the first build
```

It writes 200,000 rows in transactions of 1,000, then one long transaction, then reads an initial snapshot. It **fails
instead of reporting a rate** if a row does not arrive.

## How much does batching help? {#batch-bytes}

| Partitions | Target | At least once, rows/s | p99 | Effectively once, rows/s | p99 |
|---:|---|---:|---:|---:|---:|
| 1 | 16 KiB | 19,279–20,838 | 9.15–9.90 s | 16,916–18,863 | 10.15–11.36 s |
| 1 | 256 KiB | 26,077–42,757 | 4.27–6.50 s | 27,279–27,749 | 6.78–6.92 s |
| 4 | 16 KiB | 31,758–33,318 | 5.58–5.83 s | 21,179–26,392 | 7.14–8.94 s |
| 4 | 256 KiB | 38,294–39,552 | 4.56–4.63 s | 27,510–28,033 | 6.67–6.82 s |

`pipeline_bench` on 18 December 2026: Apple M4 Pro with Docker Desktop, PostgreSQL 19, one Apache Kafka 4.4.0 broker,
200,000 inserts with a 200-byte payload. Each range is two trials. There were no duplicates. The p99 is the time from
the write to the arrival and **includes waiting in the backlog**. The host was shared: a four-partition comparison
during a CPU-intensive build fell to 10,780 rows/s under `effectively_once` at 256 KiB.

The batch target (`batch_size`) applies per partition, so it costs more memory with more partitions and helps little when
traffic is sparse.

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
| `large_batch` | `at_least_once` | Local, every second | 256 KiB (the default) |
| `transactional` | `effectively_once` | In the Kafka transaction | 16 KiB |

Each step runs for 15 seconds, twice, with 1,000-row transactions and one partition. The results mean:

| Result | Meaning |
|---|---|
| Sustained | p99 at most 250 ms, backlog growth at most 100 rows/s, drained within one second, at most 1 GiB of memory and 2 GiB of WAL |
| Overloaded | A limit was exceeded while the writer and the observer kept up |
| Inconclusive | The writer or the observer was too slow, so the step says nothing about rustcdc |

The matrix also takes a snapshot of 50,000 rows and pauses the broker for four seconds. The report is recomputed with
`python3 scripts/load/report.py <directory>`; `scripts/load/README.md` describes its format.

### Reading a mixed result

The highest rate in rows/s that passed twice, in two `scripts/sustained-load.sh matrix` runs on 18 December 2026:

| Profile | First matrix | Second matrix |
|---|---:|---:|
| Per batch | 5,000 | 10,000 |
| One second | 20,000 | 5,000 |
| Larger batch | 5,000 | 5,000 |
| Transactional | Unresolved | 5,000 |

rustcdc 0.27.0 on a shared Apple M4 Pro with Docker Desktop, PostgreSQL 19 and Apache Kafka 4.4.0. **These are not upper
limits**: above these rates the writer or the observer fell behind first. Every pause trial caught up while writes
continued, in 0.8 to 1.0 s. Short runs on one partition do not establish production capacity.

## How do I measure a setting? {#trying-a-setting}

1. Check the setup with `cargo xtask pipeline-bench --smoke`. Its numbers mean nothing.
2. Change one setting. Keep the partition count and the delivery contract.
3. Repeat in reverse order on a quiet machine, to see how much the results vary.

```bash
PIPELINE_BENCH_PARTITIONS=4 PIPELINE_BENCH_BATCH_BYTES=16384 cargo xtask pipeline-bench
cp target/pipeline-bench.json target/baseline.json
PIPELINE_BENCH_PARTITIONS=4 PIPELINE_BENCH_BATCH_BYTES=262144 cargo xtask pipeline-bench
cp target/pipeline-bench.json target/candidate.json
```

With several partitions check `runs[].partition_rows` first, because one hot partition decides the result. Copy
`target/pipeline-bench.json` after each run; the next one replaces it.

### When does a wider send window help?

`sink.max_pipelined_sends` (128 by default) limits the records waiting for confirmation. A flush waits for all of them, and
by default comes after 100 events, before the window is full. So raise `runtime.sink_flush_interval_events` first, then
the window:

```bash
export PIPELINE_BENCH_LONG_PASSES=0 PIPELINE_BENCH_SNAPSHOT_ROWS=0
PIPELINE_BENCH_FLUSH_EVENTS=1000 PIPELINE_BENCH_WINDOW=128 cargo xtask pipeline-bench
cp target/pipeline-bench.json target/flush.json
PIPELINE_BENCH_FLUSH_EVENTS=1000 PIPELINE_BENCH_WINDOW=512 cargo xtask pipeline-bench
cp target/pipeline-bench.json target/window.json
unset PIPELINE_BENCH_LONG_PASSES PIPELINE_BENCH_SNAPSHOT_ROWS
```

On one partition, with 16 KiB batches and a 1,000-event flush, the wider window made no measurable difference:

| Contract | Outstanding confirmations | Unique inserts/s | p99 arrival time |
|---|---:|---:|---:|
| At least once | 128 | 18,588–23,790 | 7.97–10.30 s |
| At least once | 512 | 19,131–23,337 | 8.14–9.67 s |
| Effectively once | 128 | 18,582–18,874 | 10.18–10.32 s |
| Effectively once | 512 | 18,683–19,307 | 9.95–10.27 s |

`pipeline_bench`, both orders, 18 December 2026, Apple M4 Pro, PostgreSQL 19 and Kafka 4.4.0 in Docker, with a debug test
consumer. Compare values within this table only. Larger batches can delay events at low volume and use more memory.

### Controls

Prefix each name with `PIPELINE_BENCH_`. Unknown names and values out of range fail before a container starts.

| Name | Accepted value | Effect |
|---|---|---|
| `PARTITIONS` | 1–64 | Data partitions, default 1 |
| `BATCH_BYTES` | 1–1,048,576 | Kafka `batch_size` |
| `WINDOW` | 1–100,000 | Kafka `max_pipelined_sends` |
| `QUEUE`, `FLUSH_EVENTS` | 1–1,000 | Delivery queue capacity and flush interval in events |
| `POLL_EVENTS` | 1–1,000,000 | PostgreSQL events per poll |
| `STREAM_TXNS` | 0 or 1 | Stream in-progress PostgreSQL transactions |
| `CHECKPOINT_MS` | 0–3,600,000 | At-least-once checkpoint interval, 0 requests per batch. Transactional checkpoints always stay inside each transaction |
| `ROWS`, `PER_TXN` | 1–10,000,000 | Inserts per contract and rows per transaction |
| `SNAPSHOT_ROWS` | 0–10,000,000 | Cold snapshot rows, 0 skips |
| `BULK_ROWS`, `LONG_PASSES` | 0–10,000,000 and 0–100 | Update at most the inserted rows each pass. Set passes to 0 to skip. Otherwise use 1–10,000,000 total updates |
| `LONG_SECONDS` | 0–45 | Total requested sleep inside the long transaction |

The ports 15434 and 19094 must be free on loopback. Run one benchmark at a time.
