"""Private worker for scripts/sustained-load.sh. Runs only on isolated loopback."""

import contextlib
import gzip
import hashlib
import os
import platform
import secrets
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from pathlib import Path

import orjson
import psutil
import psycopg
from confluent_kafka import Consumer, KafkaError, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from report import (
    LIMITS,
    PROFILES,
    SECOND,
    TX,
    assess,
    check_resources,
    filename,
    plan,
    read_metrics,
)

OUT = Path("/out")
BINARY = "/usr/local/bin/rustcdc"
BROKER = "127.0.0.1:9092"
# 200 characters that differ in every row, so that compression has the work it has with real data.
PAYLOAD = "left({},200)".format("||".join(f"md5({{id}}||':{n}')" for n in range(7)))
WAL = """SELECT pg_wal_lsn_diff(pg_current_wal_lsn(),restart_lsn)::bigint
         FROM pg_replication_slots WHERE slot_name=%s"""


def now():
    return time.monotonic_ns() // 1000


def connect():
    return psycopg.connect(
        host="127.0.0.1",
        user="postgres",
        dbname="bench",
        password=os.environ["POSTGRES_PASSWORD"],
        autocommit=True,
        connect_timeout=3,
        options="-c statement_timeout=10000",
    )


def wait(ready):
    deadline = now() + 45 * SECOND
    while not ready():
        if now() > deadline:
            raise TimeoutError("startup")
        time.sleep(0.1)


def config(topic, profile, snapshot):
    transactional = profile == "transactional"
    txn = (
        f'delivery_mode="transactional"\ntransactional_id="{topic}"'
        if transactional
        else ""
    )
    state = (
        f'''[state.backend.kafka_topic]
brokers="{BROKER}"
topic="{topic}s"
durability_profile="development"
min_replication_factor=1
min_insync_replicas=1'''
        if transactional
        else ""
    )
    cadence = (
        ""
        if transactional
        else f"checkpoint_interval_ms={0 if profile == 'per_batch' else 1000}"
    )
    contract = "effectively_once" if transactional else "at_least_once"
    return f'''api_version="v1"
delivery_contract="{contract}"
{'snapshot_tables=["public.bench"]' if snapshot else ""}
[source]
require_primary=false
[source.postgres]
host="127.0.0.1"
user="cdc"
password={{env="LOAD_TOKEN"}}
database="bench"
replication_slot_name="{topic}"
publication_name="bench_pub"
create_replication_slot_if_missing=true
table_include_list=["public.bench"]
[source.postgres.transport]
mode="plaintext"
[sink]
type="kafka"
brokers="{BROKER}"
topic="{topic}"
batch_size={1000000 if profile == "large_batch" else 16384}
{txn}
[state]
dir="state"
{state}
[runtime]
{cadence}
[admin]
enabled=true
bind="127.0.0.1:18080"
read_token={{env="LOAD_TOKEN"}}
'''


def metrics(token):
    request = urllib.request.Request(
        "http://127.0.0.1:18080/metrics", headers={"Authorization": "Bearer " + token}
    )
    with urllib.request.urlopen(request, timeout=3) as response:
        lines = response.read().decode().splitlines()

    return read_metrics(lines)


@contextlib.contextmanager
def reader(topic, replay=False):
    consumer = Consumer(
        {
            "bootstrap.servers": BROKER,
            "group.id": topic,
            "enable.auto.commit": False,
            "isolation.level": "read_committed",
            "fetch.wait.max.ms": 5,
            "auto.offset.reset": "earliest",
            "log_level": 0,
            "enable.partition.eof": replay,
        }
    )
    try:
        consumer.assign([TopicPartition(topic, 0, 0)])
        yield consumer
    finally:
        consumer.close()


def decode(message, op):
    event = orjson.loads(message.value())
    row = event["after"]
    valid = (
        event["op"] == op
        and event["table"] == "bench"
        and len(row["payload"]) == 200
        and int(row["n"]) == 0
    )
    return int(row["id"]), int(row["written_us"]), valid


def replay(topic, events, op):
    # EOF on a fresh committed reader after producer shutdown catches late duplicates.
    with reader(topic, True) as consumer:
        i = 0
        start = now()
        while now() - start < 45 * SECOND:
            for msg in consumer.consume(1000, 0.05):
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        raise RuntimeError("replay")
                    return i == len(events), i * SECOND // max(1, now() - start)
                identity, stamp, ok = decode(msg, op)
                if i >= len(events) or not ok or events[i][:2] != (identity, stamp):
                    return False, 0
                i += 1
    raise TimeoutError("observer")


def insert(db, first, count, stamp):
    db.execute(
        f"""INSERT INTO bench SELECT g, %s::bigint, 0, {PAYLOAD.format(id="g")}
                  FROM generate_series(%s::bigint,%s::bigint) g""",
        (stamp, first, first + count - 1),
    )


def measure(db, monitor, server, consumer, topic, d):
    snapshot = d["phase"] == "snapshot"
    op = "read" if snapshot else "insert"
    rows = d["rate"] * d["seconds"]
    proc = psutil.Process(server.pid)
    if not snapshot:
        wait(
            lambda: (
                server.poll() is not None
                or (
                    db.execute(
                        "SELECT active FROM pg_replication_slots WHERE slot_name=%s",
                        (topic,),
                    ).fetchone()
                    == (True,)
                )
            )
        )
    start = now() if snapshot else now() + 200_000

    def elapsed():
        return now() - start

    sends, events, samples = d["sends"], d["events"], d["samples"]
    finished = threading.Event()
    errors = []
    distinct = 0
    seen = bytearray(rows + 1)

    def write():
        for offset in range(0, rows, TX):
            plan = offset * SECOND // d["rate"]
            if finished.wait(max(0, (plan - elapsed()) / SECOND)):
                return
            sent = elapsed()
            insert(db, offset + 1, TX, sent)
            sends.append((plan, sent, elapsed()))

    def sample():
        while not finished.is_set():
            wal = monitor.execute(WAL, (topic,)).fetchone()
            if not snapshot and (not wal or wal[0] is None):
                raise RuntimeError("wal")
            rss = proc.memory_info().rss
            retained = (wal and wal[0]) or 0
            cpu = proc.cpu_times()
            samples.append(
                (
                    elapsed(),
                    len(sends) * TX,
                    distinct,
                    rss,
                    retained,
                    cpu.user + cpu.system,
                )
            )
            check_resources(
                rows,
                rss,
                retained,
                min(shutil.disk_usage(path).free for path in (OUT, "/tmp")),
            )
            finished.wait(0.25)

    def outage():
        if finished.wait(6.2):
            return
        (OUT / "pause").touch()
        for marker in ("paused", "resumed"):
            while not (OUT / marker).exists():
                if finished.wait(0.01):
                    return
            d["pause"].append(elapsed())
            (OUT / marker).unlink()

    def guarded(task):
        try:
            task()
        except Exception as exc:  # noqa: BLE001 - forward worker faults to the owner
            errors.append(exc)
            finished.set()

    jobs = [sample]
    if not snapshot:
        jobs.append(write)
    if d["phase"] == "outage":
        jobs.append(outage)
    workers = [
        threading.Thread(target=guarded, args=(job,), daemon=True) for job in jobs
    ]
    for worker in workers:
        worker.start()
    try:
        previous = elapsed()
        end = d["seconds"] * SECOND
        while True:
            if errors:
                raise errors[0]
            if server.poll() is not None:
                raise RuntimeError("server")
            batch = consumer.consume(500, 0.01)
            at = elapsed()
            d["poll_gap"] = max(d["poll_gap"], at - previous)
            previous = at
            for msg in batch:
                if msg.error():
                    raise RuntimeError("consumer")
                identity, stamp, valid = decode(msg, op)
                events.append((identity, stamp, at, valid))
                if not 1 <= identity <= rows or not valid or len(events) > rows:
                    d["stop"] = "corrupt"
                    return
                if not seen[identity]:
                    seen[identity] = 1
                    distinct += 1
            if (
                distinct == rows
                and len(sends) * TX == rows
                and len(samples) >= 2
                and (snapshot or at > end + SECOND)
            ):
                break
            if at > end + 45 * SECOND:
                raise TimeoutError("drain")
    finally:
        finished.set()
        for worker in workers:
            worker.join(12)
    if errors:
        raise errors[0]
    if any(w.is_alive() for w in workers):
        raise TimeoutError("worker")
    # Primary-key uniqueness plus exact range, payload and dispatch time per transaction.
    for index, count, low, high, good in db.execute(
        f"""SELECT (id-1)/1000, count(*),
        min(written_us),max(written_us),bool_and(payload={PAYLOAD.format(id="id")} AND n=0 AND id BETWEEN 1 AND %s)
        FROM bench GROUP BY 1""",
        (rows,),
    ):
        if not good or count != TX or low != high or low != sends[index][1]:
            d["stop"] = "corrupt"
            return
        d["committed"] += count


def trial(admin, token, profile, phase, rate, seconds, repeat):
    check_resources(rate * seconds, 0, 0, shutil.disk_usage(OUT).free)
    d = {
        "phase": phase,
        "profile": profile,
        "rate": rate,
        "seconds": seconds,
        "repeat": repeat,
        "warmup": 0 if phase == "snapshot" else 3,
        "limits": LIMITS,
        "committed": 0,
        "sends": [],
        "events": [],
        "samples": [],
        "pause": [],
        "poll_gap": 0,
        "stop": "interrupted",
    }
    topic = "load" + secrets.token_hex(8)
    snapshot = phase == "snapshot"
    topics = [NewTopic(topic, 1, 1)]
    if profile == "transactional":
        topics.append(
            NewTopic(
                topic + "s",
                1,
                1,
                config={"cleanup.policy": "compact", "min.insync.replicas": "1"},
            )
        )
    for future in admin.create_topics(topics, request_timeout=20).values():
        future.result()

    def ready():
        desc = admin.list_topics(timeout=5).topics
        return all(
            t.topic in desc
            and not desc[t.topic].error
            and 0 in desc[t.topic].partitions
            and desc[t.topic].partitions[0].leader >= 0
            for t in topics
        )

    wait(ready)
    with (
        tempfile.TemporaryDirectory() as td,
        connect() as db,
        connect() as monitor,
        reader(topic) as consumer,
    ):
        Path(td, "cdc.toml").write_text(config(topic, profile, snapshot))
        if snapshot:
            insert(db, 1, rate * seconds, 0)
            d["sends"] = [(0, 0, 0)] * (rate * seconds // TX)
        opts = {
            "cwd": td,
            "env": {"LOAD_TOKEN": token, "PATH": "/usr/local/bin:/usr/bin:/bin"},
            "stdout": subprocess.DEVNULL,
            "stderr": subprocess.DEVNULL,
        }
        if profile == "transactional":
            subprocess.run(
                [BINARY, "init-state", "--config-file", "cdc.toml"],
                **opts,
                check=True,
                timeout=30,
            )
        with subprocess.Popen(
            [BINARY, "run", "--config-file", "cdc.toml"], **opts
        ) as server:
            try:
                measure(db, monitor, server, consumer, topic, d)
                d.update(metrics(token))
            except (RuntimeError, TimeoutError) as error:
                reason = str(error)
                d["stop"] = (
                    reason
                    if reason in ("resource", "drain", "server", "worker", "observer")
                    else "interrupted"
                )
                save(d)
                raise
            finally:
                server.terminate()
                try:
                    if server.wait(12) and d["stop"] == "interrupted":
                        raise RuntimeError("server")
                except subprocess.TimeoutExpired:
                    server.kill()
                    raise
        if d["stop"] != "corrupt":
            d["replay_ok"], d["replay_rps"] = replay(
                topic, d["events"], "read" if snapshot else "insert"
            )
            d["stop"] = "complete"
        db.execute(
            "SELECT pg_drop_replication_slot(%s) WHERE EXISTS (SELECT FROM pg_replication_slots WHERE slot_name=%s)",
            (topic, topic),
        )
        db.execute("TRUNCATE bench")
    for future in admin.delete_topics(
        [t.topic for t in topics], request_timeout=15
    ).values():
        future.result()
    return save(d)


def save(d):
    phase, profile, rate, repeat = (
        d[k] for k in ("phase", "profile", "rate", "repeat")
    )
    result = assess(d)
    with gzip.open(OUT / filename(d), "xb", compresslevel=1) as f:
        f.write(orjson.dumps(d))
    unit = "rows" if phase == "snapshot" else "rows/s"
    print(
        f"{phase:<8} {profile:<14} {rate:6} {unit}   run {repeat + 1}   {result['verdict']} ({result['reason']})"
    )
    return result["verdict"]


def suite(mode, pg, kafka):
    import re

    if (
        {name for name, stats in psutil.net_if_stats().items() if stats.isup} != {"lo"}
        or mode not in ("matrix", "smoke")
        or not re.fullmatch(r"[0-9.]+-alpine", pg)
        or not re.fullmatch(r"[0-9.]+", kafka)
    ):
        raise ValueError("isolated runner required")
    token = secrets.token_hex(24)

    def ready():
        try:
            with connect() as db:
                return db.execute("SELECT 1").fetchone() == (1,)
        except psycopg.OperationalError:
            return False

    wait(ready)
    admin = AdminClient({"bootstrap.servers": BROKER, "log_level": 0})
    admin.list_topics(timeout=45)
    with connect() as db:
        db.execute(
            """CREATE TABLE bench(id bigint PRIMARY KEY,written_us bigint NOT NULL,n int NOT NULL,payload text NOT NULL);
        CREATE PUBLICATION bench_pub FOR TABLE bench;
        CREATE ROLE cdc REPLICATION LOGIN PASSWORD '"""
            + token
            + "'; GRANT SELECT ON bench TO cdc"
        )
    manifest = {
        **plan(mode),
        "postgres": pg,
        "kafka": kafka,
        "arch": platform.machine(),
        "cpus": os.cpu_count(),
        "binary_sha256": hashlib.sha256(Path(BINARY).read_bytes()).hexdigest(),
    }
    (OUT / "manifest.json").write_bytes(orjson.dumps(manifest))

    def run(*args):
        signal.alarm(180)
        try:
            result = trial(admin, token, *args)
            if result == "invalid":
                raise RuntimeError("reconciliation")
            return result
        finally:
            signal.alarm(0)

    run("one_second", "snapshot", manifest["snapshot_rows"], 1, 0)
    active = set(PROFILES)
    for rate in manifest["rates"]:
        outcomes = {p: [] for p in active}
        for rep in range(manifest["repeats"]):
            for profile in PROFILES[:: 1 if rep == 0 else -1]:
                if profile in active:
                    outcomes[profile].append(
                        run(profile, "steady", rate, manifest["seconds"], rep)
                    )
        active = {p for p, v in outcomes.items() if set(v) == {"sustained"}}
        if not active:
            break
    for p in manifest["outage_profiles"]:
        run(p, "outage", 5000, 18, 0)
    (OUT / "complete").touch()


if __name__ == "__main__":
    try:
        suite(*sys.argv[1:])
    except Exception as error:  # noqa: BLE001 - suppress raw service errors
        # Never pass database, broker or process text across the report boundary.
        import traceback

        frame = traceback.extract_tb(error.__traceback__)
        here = [x.lineno for x in frame if x.filename == __file__]
        print("trial stopped", type(error).__name__, here)
        sys.exit(1)
