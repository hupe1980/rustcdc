+++
title = "Throughput and latency"
description = "rustcdc throughput and latency from PostgreSQL to Kafka: measured rows per second under both delivery contracts, and the one command that reproduces it."
weight = 135
+++

How many events per second reach Kafka? On one partition, two insert bursts with a
256 KiB batch target reached **26,077–42,757 unique rows/s** under `at_least_once`
and **27,279–27,749** under `effectively_once`. See the [matched batch-size trials](#batch-bytes)
for workload, build and latency. To check whether a deployment can keep up with continuous
writes, use the [sustained load test](#sustained-load).

Run the full pipeline benchmark with Docker to include long transactions and snapshots.

```bash
cargo xtask pipeline-bench      # Docker; about three minutes after the first build
```

It writes 200 000 rows in transactions of 1 000, with PostgreSQL itself as the writer, then one
long transaction: 100 000 rows updated three times, held open about 20 s. It reads the topic back with a consumer
(`read_committed` for `effectively_once`) and **fails rather than reporting a rate if any row never
arrives**.

## How much does batching help? {#batch-bytes}

| Partitions | Target | At least once, rows/s | p99 | Effectively once, rows/s | p99 |
|---:|---|---:|---:|---:|---:|
| 1 | 16 KiB | 19,279–20,838 | 9.15–9.90 s | 16,916–18,863 | 10.15–11.36 s |
| 1 | 256 KiB | 26,077–42,757 | 4.27–6.50 s | 27,279–27,749 | 6.78–6.92 s |
| 4 | 16 KiB | 31,758–33,318 | 5.58–5.83 s | 21,179–26,392 | 7.14–8.94 s |
| 4 | 256 KiB | 38,294–39,552 | 4.56–4.63 s | 27,510–28,033 | 6.67–6.82 s |

On 18 December 2026, `pipeline_bench` compared an explicit 16 KiB target with the
omitted setting in both orders at each partition count. Each range covers two trials.
The same PostgreSQL-only release server and optimized test consumer ran on an Apple
M4 Pro with Docker Desktop, PostgreSQL 19 and Apache Kafka 4.4.0. Each burst wrote
200,000 inserts with a 200-byte repeated payload in transactions of 1,000. The consumer
verified all IDs and partition order and observed zero duplicates. The p99 covers source
write to arrival including time in the backlog. A single broker served all partitions.
The host was shared. A separate four-partition comparison overlapped a CPU-intensive
build and fell as low as 10,780 transactional rows/s at 256 KiB. The table shows
the repeat after that compilation ended. Other workloads were still active.

The Kafka data sink defaults to 256 KiB with zero linger. A target applies to each
partition. It can cost more memory, and sparse or widely distributed traffic may see
little benefit. The producer can send a partial batch. The acknowledgement window and
checkpoint policy are independent. Try an intermediate target too.

```bash
for bytes in 16384 65536 262144 262144 65536 16384; do
  PIPELINE_BENCH_LONG_PASSES=0 PIPELINE_BENCH_SNAPSHOT_ROWS=0 \
    PIPELINE_BENCH_BATCH_BYTES="$bytes" cargo xtask pipeline-bench || break
  cp target/pipeline-bench.json "$(mktemp "target/batch-$bytes.XXXXXX")"
done
```

This command uses the full release profile. Compare runs from the same build.
For partition counts above one, [check the row distribution](#trying-a-setting).

## What does the benchmark measure? {#measured}

- **Throughput** counts distinct rows from first write to last arrival. Compare
  several runs on the same quiet host with the same build and delivery contract.
- **Burst latency** includes time waiting behind earlier writes. For paced traffic,
  see the [latency tests](@/docs/reliability-testing.md#latency-and-throughput).
- **Long transactions** release rows after commit. Compare the default streaming
  transport with `PIPELINE_BENCH_STREAM_TXNS=0`. Check primary spill bytes and
  time from commit to first and last arrival.
- **Snapshots** measure initial table reads separately from live inserts.
  Compare chunk sizes with the same row count and sink settings.

These trials cover one PostgreSQL table and one Kafka broker. Row width, table
count, partition distribution and concurrent workloads affect the result.

## Can delivery keep up with incoming writes? {#sustained-load}

Use this test to see where backlog starts growing, how long the slowest rows take and whether
delivery catches up after a broker pause. Start in the repository root on a quiet machine with
Bash, Docker running Linux containers, OpenSSL and Python 3.10 or later. Each run provisions
private PostgreSQL and Kafka containers with no published ports. The first run builds a Linux
release server with the PostgreSQL feature.

```bash
scripts/sustained-load.sh smoke
scripts/sustained-load.sh matrix
```

Smoke checks the path at 5,000 rows/s. Only the matrix reports a range. Keep the directory
printed at startup. Pass it to `python3 scripts/load/report.py` to recompute the verdicts
offline with the same checkout.

| Profile | Contract | Checkpoint | Kafka batch limit |
|---|---|---|---|
| `per_batch` | `at_least_once` | Local, every batch | 16 KiB |
| `one_second` | `at_least_once` | Local, one-second interval | 16 KiB |
| `large_batch` | `at_least_once` | Local, one-second interval | 256 KiB |
| `transactional` | `effectively_once` | Same Kafka transaction as the rows | 16 KiB |

The matrix pins batch sizes explicitly. Only `large_batch` uses the 256 KiB data sink default.
The report shows elapsed preparation, send and flush microseconds per input row. These
stages can overlap. Send includes encoding and waits for window space. Flush includes
waiting for pending confirmations. CPU time covers the process. Adding these figures
or subtracting them from wall time cannot tell you how much work can run concurrently.

A Linux ARM64 smoke run on 18 December 2026 used the same M4 Pro and Docker Desktop.
At 5,000 scheduled inserts/s, `one_second` and `large_batch` averaged 0.58 and 0.88 µs
of preparation per row. Flush time per row was 83.43 and 11.21 µs respectively.
Dispatch-to-observation p99 was 256.01 ms and 51.70 ms. Only the larger batch met the
250 ms budget in this pair. Each profile ran once for six seconds, including three seconds
of warmup. This short run identifies where to investigate and establishes no rate bracket.

Compare the first two profiles for checkpoint cost. Compare the second and third for batching.
The transactional profile uses a single broker with development durability. All readers use
`read_committed`. The test verifies every row ID, payload, dispatch timestamp and streaming order,
then reads the partition again after shutdown. Any duplicate invalidates this comparison even
where the delivery contract permits replay.

The writer schedules 1,000-row transactions with 200 payload bytes per row against one partition.
Each step lasts 15 seconds including three seconds of warmup. Both runs must pass, with the
profile order reversed on the second run. The steps are 2,000, 5,000, 10,000, 20,000, 40,000
and 60,000 rows/s. A profile stops advancing at the first step without two passes.

- **Sustained** requires dispatch-to-observation p99 at most 250 ms, backlog growth at most
  100 rows/s, drain within one second, sampled server RSS at most 1 GiB and sampled WAL distance
  at most 2 GiB. These limits apply to this experiment only.
- **Overloaded** means a budget was exceeded with adequate input and observation. Two overloads
  establish a failing step. A passing top step leaves the upper bound open.
- **Inconclusive** includes p99 dispatch lateness over 50 ms, a final input acknowledgement past
  the deadline, consumer poll gaps over 100 ms, sample gaps over 750 ms or slow independent replay.
  Mixed outcomes leave that step unresolved. An incomplete suite cannot establish a range.

The matrix separately measures a 50,000-row cold snapshot and requests a four-second broker
pause at 5,000 rows/s. The pause stalls both delivery and observation. Recovery requires two
consecutive samples within 1,000 rows of the pre-pause median backlog after a measured increase.
Check for `drained_after_input` before assuming the pipeline caught up under load.
For the sample format and stop conditions, read `scripts/load/README.md` in the checkout used for the trial.
Short runs on one partition cannot establish production capacity.

### Reading a mixed result

Two local `scripts/sustained-load.sh matrix` runs on 18 December 2026 reconciled 6,490,000 rows
across 56 trials. The table shows the highest rate in rows/s that passed twice in each run.

| Profile | First matrix | Second matrix |
|---|---:|---:|
| Per batch | 5,000 | 10,000 |
| One second | 20,000 | 5,000 |
| Larger batch | 5,000 | 5,000 |
| Transactional | Unresolved | 5,000 |

**Every upper bound stayed unresolved.** In the first matrix, the one-second profile passed
at 20,000 rows/s with p99 of 51 and 81 ms. At 40,000 rows/s the writer missed the schedule by
203 and 149 ms at p99. A 105 ms observer gap stopped the transactional ladder at its first step.
In the second matrix the writer missed the schedule in at least one trial at every profile's next
step. Recheck source write latency before using these results to choose a batch size.

All four pause trials caught up under continuing writes. The one-second profile took about 0.8 s
and the transactional profile about 1.0 s after the broker resumed. Sampling was every 250 ms.
Both runs used the same local rustcdc 0.27.0 release binary on a shared Apple M4 Pro with
Docker Desktop Linux ARM64, PostgreSQL 19 and Apache Kafka 4.4.0. Other builds were active
on the host during the first matrix.

## How do I measure a setting? {#trying-a-setting}

Run on a quiet machine with Docker. Start with a correctness check. It uses a debug binary, 5,000 inserts per contract and no long transaction or snapshot.

```bash
cargo xtask pipeline-bench --smoke
```

Compare a 16 KiB target with the 256 KiB default. Hold the partition count and delivery contract fixed. Repeat in reverse order to see how much the result varies.

```bash
PIPELINE_BENCH_PARTITIONS=4 PIPELINE_BENCH_BATCH_BYTES=16384 cargo xtask pipeline-bench
cp target/pipeline-bench.json target/baseline.json
PIPELINE_BENCH_PARTITIONS=4 PIPELINE_BENCH_BATCH_BYTES=262144 cargo xtask pipeline-bench
cp target/pipeline-bench.json target/candidate.json
```

Kafka [batches records per partition](https://kafka.apache.org/44/configuration/producer-configs/). Check `runs[].partition_rows` first. The array counts first insert arrivals by partition ID, including zeroes. A hot partition can dominate a result. The transactional state topic always has one partition. Batch bytes apply to the Kafka data sink alone. Larger batches can use more memory and have little effect when a flush or the send window forces an early drain.

### When does a wider send window help?

Each Kafka record takes one slot until rustcdc collects its confirmation. One broker request can confirm many records. A flush drains the window. With one record per event, the default 100-event flush can arrive before the default 128 slots fill. A delete with a tombstone uses two slots. Increasing the preparation queue only lets more prepared events wait for delivery.

Try a larger flush interval first. Then change only the confirmation limit. These runs skip the snapshot and long transaction to isolate insert bursts.

```bash
export PIPELINE_BENCH_LONG_PASSES=0 PIPELINE_BENCH_SNAPSHOT_ROWS=0 PIPELINE_BENCH_BATCH_BYTES=16384
cargo xtask pipeline-bench
cp target/pipeline-bench.json target/defaults.json
PIPELINE_BENCH_FLUSH_EVENTS=1000 PIPELINE_BENCH_WINDOW=128 cargo xtask pipeline-bench
cp target/pipeline-bench.json target/flush.json
PIPELINE_BENCH_FLUSH_EVENTS=1000 PIPELINE_BENCH_WINDOW=512 cargo xtask pipeline-bench
cp target/pipeline-bench.json target/window.json
unset PIPELINE_BENCH_LONG_PASSES PIPELINE_BENCH_SNAPSHOT_ROWS PIPELINE_BENCH_BATCH_BYTES
```

Compare unique rows/s and p99 arrival latency within each contract. Larger batches can delay low-volume events and increase memory use. Check sustained lag under a steady write rate before adopting a burst result.

**A one-partition example.** With 16 KiB producer batches and a 1,000-event flush, increasing the window from 128 to 512 gave overlapping throughput ranges in both modes. Keep the default unless your own runs show a repeatable gain.

| Contract | Outstanding confirmations | Unique inserts/s | p99 arrival time |
|---|---:|---:|---:|
| At least once | 128 | 18,588–23,790 | 7.97–10.30 s |
| At least once | 512 | 19,131–23,337 | 8.14–9.67 s |
| Effectively once | 128 | 18,582–18,874 | 10.18–10.32 s |
| Effectively once | 512 | 18,683–19,307 | 9.95–10.27 s |

The `pipeline_bench` test ran the two settings in both orders on 18 December 2026 on an Apple M4 Pro with PostgreSQL 19 and Kafka 4.4.0 in Docker. Each burst contained 200,000 inserts in transactions of 1,000. The consumer saw every expected ID in order and zero duplicates during observation. The p99 includes time spent draining the burst. This comparison used a PostgreSQL-only release server and a debug test consumer, so compare values within this table only.

**Reading a result.** Require command success and check `smoke`, `partitions`, `overrides` and the contract. The harness invalidates the previous JSON at trial entry. Save each successful card before the next trial. Run the printed reproduction command in a clean shell. Smoke results carry no performance claim.

The consumer checks the expected row IDs, pass numbers, timestamp shape and synthetic payload. First inserts must increase within each partition. At-least-once repeats are counted. A repeat at the transactional consumer fails the trial. A short observation window cannot exclude later duplicates. The file snapshot measures time through reading and validating the expected JSONL rows. It does not time final checkpoint durability.

### Controls

Prefix each name with `PIPELINE_BENCH_`. Use integer values. Unsupported names, out-of-range values and raw configuration fragments fail before container startup.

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

Normal server validation still applies. The long transaction must actually stream or spill to qualify. Keep the default size for this test. Docker ports 15434 and 19094 must be free on loopback. Run one trial per host at a time.
