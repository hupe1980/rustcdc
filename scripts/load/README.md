# PostgreSQL to Kafka load trials

From the repository root, use Bash, Docker with Linux containers and pause support, OpenSSL and Python 3.10 or later. Leave enough room for a Rust release build, images and disposable data. Keep other builds and benchmarks off the machine during measurement.

```bash
scripts/sustained-load.sh smoke
scripts/sustained-load.sh matrix
```

Each command prints a fresh directory under `target/`. Keep its manifest, compressed trials and completion marker together. To recompute the report offline, pass that directory to `python3 scripts/load/report.py`. Use the same checkout as the measurement. Run `python3 -B -m unittest discover -s scripts/load` to check the classifier against planted faults.

The driver uses one Linux monotonic clock for writes, polling and sampling. Only loopback is up. The host can pause its disposable Kafka container. The driver has no Docker socket. Temporary passwords are generated per suite. Treat the host, checkout, Docker engine and local evidence as trusted. The input generator has no option to target an existing cluster.

## Reading the evidence

- `manifest.json` declares the server binary digest, architecture, logical CPUs, image versions, schedule and limits. Each trial starts a fresh server with its own topic, slot and state. PostgreSQL and Kafka stay up between trials.
- `sends` records planned dispatch, actual dispatch and client acknowledgement in microseconds per transaction. Snapshot rows predate the clock. `events` records row ID, embedded dispatch time, observed time and payload validation. Rows in one consumer poll share an observation time. Dispatch to observation includes SQL execution, delivery and observer delay.
- `samples` records elapsed microseconds, acknowledged rows, distinct visible rows, server RSS bytes, WAL distance bytes and server CPU seconds. A negative time is a pre-load sample. Backlog is sampled, with a floor of zero because a row may be visible before the writer gets its acknowledgement. WAL distance uses the slot restart LSN and includes unrelated WAL. It does not measure disk usage.
- `timed_rows` must match committed input and the successful send count in these single-sink, unfiltered trials. The driver requires one numeric series per requested metric. It stores preparation, send and flush histogram sums in microseconds. The report divides them by all timed rows, including warmup, to give `prepare_us_per_row`, `send_us_per_row` and `flush_us_per_row`. Older trials without timings omit those fields. Preparation includes native transforms, correctness sampling and row shape work. Send includes encoding and backpressure. Flush cost is amortized over all rows. These elapsed times overlap and do not measure CPU time or recoverable idle time.
- The matrix pins 16 KiB for the checkpoint controls and transactional profile. The `large_batch` profile pins 256 KiB, matching the Kafka data sink default.
- `batch_us` and `checkpoint_us` are runtime averages per operation. The counters overlap. A checkpoint operation can be coalesced before persistence. `replay_rps` includes fresh reader startup and EOF after shutdown. It checks reader capacity outside the timed run.
- Each write has a scheduled deadline even when the previous write runs late. The measurement window excludes the first three seconds. Nearest-rank percentiles use the planned window, including rows that arrive after input ends. Growth uses the continuous least-squares slope of outstanding rows. Each row contributes from source acknowledgement to first observation, clipped to the measurement window. This avoids mistaking a periodic write at a sample boundary for growth. Peak backlog and recovery use the quarter-second samples. Drain starts at the last source acknowledgement.
- Recovery requires two consecutive samples within one transaction of the pre-pause median after observed backlog growth. `drained_after_input` means the input stopped before that test passed. The entire broker pauses, including reads. This experiment measures the combined effect.
- A trial stops on a resource fault above 2 GB RSS or 3 GB WAL distance, under 2 GB free, or above 1.2 million scheduled rows. PostgreSQL also has a 2 GiB slot WAL setting checked at checkpoints. The trial alarm is 180 seconds, with a 45-second drain allowance. The host stops the suite after 40 minutes of runner time. An interrupted suite cannot establish a bracket.

See the [performance guide](../../site/content/docs/performance.md#sustained-load) for rate selection and limits. A successful command can report overload or inconclusive evidence. Read each verdict before using a number.
