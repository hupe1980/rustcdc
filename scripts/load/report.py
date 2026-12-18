"""Recompute the operating bracket from numeric samples. Standard library only."""

import gzip
import itertools
import json
import math
import statistics
import sys
from pathlib import Path

SECOND = 1_000_000
TX = 1000
MAX_ROWS = 1_200_000
PROFILES = ("per_batch", "one_second", "transactional", "large_batch")
LIMITS = {
    "p99_ms": 250,
    "growth_rps": 100,
    "drain_ms": 1000,
    "late_ms": 50,
    "poll_ms": 100,
    "sample_ms": 750,
    "rss": 1 << 30,
    "wal": 2 << 30,
}


def plan(mode):
    if mode not in ("matrix", "smoke"):
        raise ValueError("invalid mode")
    full = mode == "matrix"
    return {
        "mode": mode,
        "profiles": list(PROFILES),
        "rates": [2000, 5000, 10000, 20000, 40000, 60000] if full else [5000],
        "repeats": 2 if full else 1,
        "seconds": 15 if full else 6,
        "limits": LIMITS,
        "snapshot_rows": 50000 if full else 5000,
        "outage_profiles": ["one_second", "transactional"] if full else ["one_second"],
        "tx": TX,
        "payload_bytes": 200,
    }


def validate_plan(manifest, d):
    policy = plan(manifest["mode"])
    if any(manifest.get(k) != v for k, v in policy.items()):
        raise ValueError("invalid schedule")
    if d["phase"] == "steady":
        valid = (
            d["rate"] in policy["rates"]
            and d["repeat"] in range(policy["repeats"])
            and d["seconds"] == policy["seconds"]
            and d["warmup"] == 3
        )
    elif d["phase"] == "snapshot":
        valid = (
            d["profile"] == "one_second"
            and d["rate"] == policy["snapshot_rows"]
            and d["seconds"] == 1
            and d["warmup"] == d["repeat"] == 0
        )
    else:
        valid = (
            d["profile"] in policy["outage_profiles"]
            and d["rate"] == 5000
            and d["seconds"] == 18
            and d["warmup"] == 3
            and d["repeat"] == 0
        )
    if not valid:
        raise ValueError("unexpected workload")


def check_resources(rows, rss, wal, free):
    if (
        rows > MAX_ROWS
        or rss > 2_000_000_000
        or wal > 3_000_000_000
        or free < 2_000_000_000
    ):
        raise RuntimeError("resource")


def percentile(values, fraction):
    return sorted(values)[math.ceil(len(values) * fraction) - 1]


STAGES = ("prepare", "send", "flush")
TIMINGS = {"timed_rows"} | {stage + "_us_total" for stage in STAGES}


def read_metrics(lines):
    """The isolated runner expects exactly one series per metric."""

    def metric(name, scale=1):
        key = "rustcdc_" + name
        values = [
            float(line.rsplit(None, 1)[-1])
            for line in lines
            if line.startswith((key + "{", key + " "))
        ]
        if len(values) != 1 or not math.isfinite(values[0]) or values[0] < 0:
            raise ValueError(f"missing, ambiguous or invalid {key}")
        if scale == 1 and not values[0].is_integer():
            raise ValueError(f"fractional count for {key}")
        return round(values[0] * scale)

    rows = metric("runtime_prepare_latency_seconds_count")
    if metric("sink_send_latency_seconds_count") != rows:
        raise ValueError("preparation and delivery counts differ")
    return {
        "checkpoint_ops": metric("runtime_checkpoint_commit_ops_total"),
        "batch_ops": metric("runtime_batch_delivery_ops_total"),
        "batch_us": metric("runtime_batch_delivery_latency_seconds_avg", SECOND),
        "checkpoint_us": metric(
            "runtime_checkpoint_commit_latency_seconds_avg", SECOND
        ),
        "timed_rows": rows,
        "prepare_us_total": metric("runtime_prepare_latency_seconds_sum", SECOND),
        "send_us_total": metric("sink_send_latency_seconds_sum", SECOND),
        "flush_us_total": metric("sink_flush_latency_seconds_sum", SECOND),
    }


def assess(d):
    """Each arrival is [identity, embedded dispatch time, observed time, payload valid]."""
    fields = {
        "phase",
        "profile",
        "rate",
        "seconds",
        "repeat",
        "warmup",
        "limits",
        "committed",
        "sends",
        "events",
        "samples",
        "pause",
        "poll_gap",
        "stop",
        "replay_ok",
        "replay_rps",
        "batch_ops",
        "batch_us",
        "checkpoint_us",
        "checkpoint_ops",
    }
    if TIMINGS.intersection(d) and (
        not TIMINGS.issubset(d)
        or any(type(d[k]) is not int or d[k] < 0 for k in TIMINGS)
        or d["timed_rows"] != d["committed"]
    ):
        raise ValueError("incomplete or invalid stage metrics")
    if set(d) - fields - TIMINGS or any(
        type(d.get(k, 0)) is not int or d.get(k, 0) < 0
        for k in (
            "repeat",
            "warmup",
            "committed",
            "poll_gap",
            "replay_rps",
            "batch_ops",
            "batch_us",
            "checkpoint_us",
            "checkpoint_ops",
        )
    ):
        raise ValueError("unexpected metadata")
    phase, rate, seconds = d["phase"], d["rate"], d["seconds"]
    if (
        phase not in ("steady", "snapshot", "outage")
        or d["profile"] not in PROFILES
        or d["limits"] != LIMITS
        or type(rate) is not int
        or type(seconds) is not int
        or not 1 <= seconds <= 60
        or rate <= 0
        or rate % TX
        or rate * seconds > MAX_ROWS
    ):
        raise ValueError("invalid trial policy")
    total = rate * seconds
    result = {
        "phase": phase,
        "profile": d["profile"],
        "rate": rate,
        "repeat": d["repeat"],
    }

    def finish(verdict, reason):
        return dict(result, verdict=verdict, reason=reason)

    if d["stop"] == "corrupt":
        return finish("invalid", "identity_or_payload")
    if d["stop"] != "complete":
        return finish(
            "inconclusive",
            d["stop"]
            if d["stop"]
            in ("timeout", "resource", "drain", "observer", "server", "worker")
            else "trial_stopped",
        )
    sends = d["sends"]
    if len(sends) != total // TX or d["committed"] != total:
        return finish("inconclusive", "input_shortfall")
    if phase != "snapshot":
        for j, (plan, sent, committed) in enumerate(sends):
            if (
                plan != j * TX * SECOND // rate
                or not plan <= sent <= committed
                or (j and sent < sends[j - 1][2])
            ):
                return finish("invalid", "source_clock")
    warm = d["warmup"] * SECOND
    end = seconds * SECOND
    if not 0 <= warm < end:
        raise ValueError("invalid warmup")
    seen = bytearray(total + 1)
    distinct = duplicates = 0
    latency = []
    moment = 0
    last = 0
    for identity, stamp, at, valid in d["events"]:
        if not 1 <= identity <= total or valid is not True:
            return finish("invalid", "identity_or_payload")
        plan, sent, ack = sends[(identity - 1) // TX]
        if stamp != sent or at < sent or at < last:
            return finish("invalid", "timestamp")
        last = at
        if seen[identity]:
            duplicates += 1
            continue
        seen[identity] = 1
        distinct += 1
        if phase != "snapshot" and identity != distinct:
            return finish("invalid", "order")
        # Each row contributes one unit of backlog from acknowledgement until
        # observation. Integrate (t - midpoint) over that interval exactly so
        # periodic transactions cannot alias against the resource sampler.
        left, right = max(warm, ack), min(end, at)
        if left < right:
            moment += (right - left) * (left + right - warm - end)
        if plan >= warm:
            latency.append(at - sent)
    result.update(distinct=distinct, duplicates=duplicates)
    if distinct != total or duplicates:
        return finish("invalid", "missing_or_duplicate")
    if d["replay_ok"] is not True:
        return finish("invalid", "independent_replay")
    samples = d["samples"]
    if any(
        len(s) != 6
        or not all(type(x) in (int, float) and math.isfinite(x) for x in s)
        or min(s[1:]) < 0
        or max(s[1:3]) > total
        for s in samples
    ):
        raise ValueError("invalid samples")
    if len(samples) < 2:
        return finish("inconclusive", "samples_missing")
    if (
        any(b[1] < a[1] or b[2] < a[2] for a, b in itertools.pairwise(samples))
        or samples[-1][1] != total
    ):
        return finish("inconclusive", "observer_counters")
    # Sample columns: time, acknowledged input, distinct visible, RSS, WAL distance, CPU.
    backlog = [(t, max(0, arrived - visible)) for t, arrived, visible, *_ in samples]
    gaps = [b[0] - a[0] for a, b in itertools.pairwise(samples)]
    result.update(
        poll_ms=round(d["poll_gap"] / 1000, 2),
        sample_ms=round(max(gaps) / 1000, 2),
        peak_backlog=max(n for _, n in backlog),
        peak_rss=max(s[3] for s in samples),
        peak_wal=max(s[4] for s in samples),
        cpu_s=round(samples[-1][5], 3),
        visible_ms=round(last / 1000, 2),
        replay_rps=d["replay_rps"],
        checkpoint_ops=d["checkpoint_ops"],
        batch_ops=d.get("batch_ops"),
        batch_us=d.get("batch_us"),
        checkpoint_us=d.get("checkpoint_us"),
    )
    if "timed_rows" in d:
        for stage in STAGES:
            result[stage + "_us_per_row"] = round(d[stage + "_us_total"] / total, 3)
    if phase == "snapshot":
        result["rows"] = result.pop("rate")
        return finish("observed", "cold_snapshot")
    window = [(t / SECOND, n) for t, n in backlog if warm <= t < end]
    if (
        len(window) < 3
        or min(gaps) <= 0
        or max(gaps) > LIMITS["sample_ms"] * 1000
        or samples[0][0] > warm
        or samples[-1][0] < end
        or d["poll_gap"] > LIMITS["poll_ms"] * 1000
    ):
        return finish("inconclusive", "observer_gap")
    latency.sort()
    late = percentile([sent - plan for plan, sent, _ in sends], 0.99)
    # The integrated squared time deviation is window_length**3 / 12.
    slope = 6 * SECOND * moment / (end - warm) ** 3
    drain = max(0, last - sends[-1][2])
    result.update(
        growth_rps=round(slope, 2),
        drain_ms=round(drain / 1000, 2),
        late_ms=round(late / 1000, 2),
        **{
            f"p{q}_ms": round(latency[math.ceil(len(latency) * q / 100) - 1] / 1000, 2)
            for q in (50, 95, 99)
        },
    )
    if late > LIMITS["late_ms"] * 1000 or sends[-1][2] > end:
        return finish("inconclusive", "generator_late")
    if d["replay_rps"] < rate:
        return finish("inconclusive", "observer_capacity")
    if phase == "outage":
        if len(d["pause"]) != 2:
            return finish("inconclusive", "pause_missing")
        start, resume = d["pause"]
        before = [n for t, n in backlog if warm <= t < start]
        if (
            not before
            or resume - start < 3 * SECOND
            or not any(start < t < resume for _, t, _ in sends)
        ):
            return finish("inconclusive", "outage_unverified")
        band = statistics.median(before) + TX
        if not any(start < t < resume and n > band for t, n in backlog):
            return finish("inconclusive", "outage_unverified")
        result.update(pause_ms=round((resume - start) / 1000, 2), recovery_band=band)
        for (t, n), (t2, n2) in itertools.pairwise(backlog):
            if t >= resume and max(n, n2) <= band:
                result["recovery_ms"] = round((t2 - resume) / 1000, 2)
                return finish(
                    "observed", "recovered" if t2 < end else "drained_after_input"
                )
        return finish("inconclusive", "recovery_timeout")
    for key, value in (
        ("p99_ms", latency[math.ceil(len(latency) * 0.99) - 1] / 1000),
        ("growth_rps", slope),
        ("drain_ms", drain / 1000),
        ("rss", result["peak_rss"]),
        ("wal", result["peak_wal"]),
    ):
        if value > LIMITS[key]:
            return finish("overloaded", key)
    return finish("sustained", "within_budget")


def bracket(rows, repeats, rates=None):
    passing = None
    for rate in rates or sorted({r["rate"] for r in rows}):
        step = [r for r in rows if r["rate"] == rate]
        outcomes = {r["verdict"] for r in step}
        if len(step) != repeats or {r["repeat"] for r in step} != set(range(repeats)):
            return {"highest_pass": passing, "unresolved": rate}
        if outcomes == {"overloaded"}:
            return {"highest_pass": passing, "next_failure": rate}
        if outcomes != {"sustained"}:
            return {"highest_pass": passing, "unresolved": rate}
        passing = rate
    return {"highest_pass": passing, "next_failure": None}


def filename(data):
    return "{phase}-{profile}-{rate}-{repeat}.json.gz".format_map(data)


def report(folder):
    manifest = json.loads((folder / "manifest.json").read_text())
    rows = []
    for path in sorted(folder.glob("*.json.gz")):
        with gzip.open(path) as raw:
            data = json.load(raw)
            validate_plan(manifest, data)
            if path.name != filename(data):
                raise ValueError("filename does not match trial")
            row = assess(data)
            del data
        print(json.dumps(row, sort_keys=True))
        rows.append(row)
    if not rows or not (folder / "complete").exists():
        raise SystemExit("incomplete suite; no bracket")
    required = {("snapshot", "one_second")} | {
        ("outage", p) for p in manifest["outage_profiles"]
    }
    observed = [(r["phase"], r["profile"]) for r in rows if r["phase"] != "steady"]
    if (
        set(observed) != required
        or len(observed) != len(required)
        or any(r["verdict"] == "invalid" for r in rows)
    ):
        raise SystemExit("missing or invalid trials")
    if {r["profile"] for r in rows if r["phase"] == "steady"} != set(PROFILES):
        raise SystemExit("missing profile")
    for profile in PROFILES:
        group = [r for r in rows if r["phase"] == "steady" and r["profile"] == profile]
        for rate in sorted({r["rate"] for r in group}):
            values = [r["p99_ms"] for r in group if r["rate"] == rate and "p99_ms" in r]
            if values:
                print(
                    profile,
                    rate,
                    f"p99 ms min/median/max (n={len(values)})",
                    min(values),
                    round(statistics.median(values), 2),
                    max(values),
                )
        if manifest["mode"] == "matrix":
            limits = bracket(group, manifest["repeats"], manifest["rates"])
            upper = "unresolved" if "unresolved" in limits else "next_failure"
            print(
                f"{profile}   highest pass {limits['highest_pass'] or 'none'} rows/s   {upper.replace('_', ' ')} {limits[upper] or 'unbounded'}"
            )


if __name__ == "__main__":
    report(Path(sys.argv[1]))
