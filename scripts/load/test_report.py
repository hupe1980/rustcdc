"""Run with python3 -m unittest discover -s scripts/load."""

import unittest

from report import LIMITS, SECOND, TX, assess, bracket


def fixture():
    sends = [[t, t, t + 1000] for t in range(0, 6 * SECOND, SECOND)]
    return {
        "phase": "steady",
        "profile": "transactional",
        "repeat": 0,
        "rate": TX,
        "seconds": 6,
        "limits": LIMITS,
        "warmup": 3,
        "stop": "complete",
        "sends": sends,
        "committed": 6 * TX,
        "events": [
            [i + 1, i // TX * SECOND, i // TX * SECOND + 2000, True]
            for i in range(6 * TX)
        ],
        "samples": [
            [
                t,
                ((t + SECOND - 1) // SECOND) * TX,
                ((t + SECOND - 1) // SECOND) * TX,
                100,
                100,
                t / SECOND,
            ]
            for t in range(0, 6 * SECOND + 1, 250000)
        ],
        "pause": [],
        "replay_ok": True,
        "replay_rps": 10000,
        "checkpoint_ops": 6,
        "poll_gap": 20000,
    }


class Evidence(unittest.TestCase):
    def test_control(self):
        self.assertEqual(assess(fixture())["verdict"], "sustained")

    def test_stage_costs_use_all_rows_and_preserve_missing_evidence(self):
        d = fixture()
        self.assertNotIn("prepare_us_per_row", assess(d))
        d.update(
            prepare_us_total=1500,
            send_us_total=12000,
            flush_us_total=3000,
            timed_rows=6000,
        )
        row = assess(d)
        self.assertEqual(row["prepare_us_per_row"], 0.25)
        self.assertEqual(row["send_us_per_row"], 2)
        self.assertEqual(row["flush_us_per_row"], 0.5)
        for key, bad in [
            ("timed_rows", 5999),
            ("send_us_total", -1),
            ("prepare_us_total", True),
            ("flush_us_total", "secret"),
        ]:
            with self.assertRaises(ValueError):
                assess(d | {key: bad})
        del d["timed_rows"]
        with self.assertRaises(ValueError):
            assess(d)

    def test_metrics_require_exact_unique_series(self):
        from report import read_metrics

        def series(name, value):
            return f'rustcdc_{name}{{sink="kafka"}} {value}'

        lines = [
            series("runtime_checkpoint_commit_ops_total", 2),
            series("runtime_batch_delivery_ops_total", 2),
            series("runtime_batch_delivery_latency_seconds_avg", 0.01),
            series("runtime_checkpoint_commit_latency_seconds_avg", 0.002),
            series("runtime_prepare_latency_seconds_sum", 0.0015),
            series("runtime_prepare_latency_seconds_count", 6000),
            series("sink_send_latency_seconds_sum", 0.012),
            series("sink_send_latency_seconds_count", 6000),
            series("sink_flush_latency_seconds_sum", 0.003),
        ]
        noise = series("sink_flush_latency_seconds_sum_extra", 42)
        self.assertEqual(read_metrics(lines + [noise])["flush_us_total"], 3000)
        for bad in (
            lines[:-1] + [noise],
            lines + lines[:1],
            lines[:-1] + [lines[-1].replace("0.003", "NaN")],
            lines[:-2] + [lines[-2].replace("6000", "5999"), lines[-1]],
        ):
            with self.assertRaises(ValueError):
                read_metrics(bad)

    def test_delivery_faults(self):
        for fault in (
            "drop",
            "duplicate",
            "swap",
            "wrong_id",
            "stamp",
            "payload",
            "late_duplicate",
        ):
            with self.subTest(fault=fault):
                d = fixture()
                events = d["events"]
                if fault == "drop":
                    events.pop()
                if fault == "duplicate":
                    events.append(events[-1])
                if fault == "swap":
                    events[5], events[6] = events[6], events[5]
                if fault == "wrong_id":
                    events[0][0] = 0
                if fault == "stamp":
                    events[0][1] += 1
                if fault == "payload":
                    events[0][3] = False
                if fault == "late_duplicate":
                    d["replay_ok"] = False
                self.assertEqual(assess(d)["verdict"], "invalid")

    def test_incomplete_evidence(self):
        for change in (
            {"poll_gap": SECOND},
            {"replay_rps": 999},
            {"committed": 1000},
            {"samples": []},
            {"stop": "timeout"},
        ):
            self.assertEqual(assess(fixture() | change)["verdict"], "inconclusive")
        d = fixture()
        d["sends"][-1][1:] = [5100000, 5101000]
        for event in d["events"][-TX:]:
            event[1:3] = [5100000, 5102000]
        self.assertEqual(assess(d)["reason"], "generator_late")
        d = fixture()
        del d["samples"][13:19]
        self.assertEqual(assess(d)["reason"], "observer_gap")

    def test_budget_and_overload(self):
        d = fixture()
        d["samples"][10][3] = LIMITS["rss"] + 1
        self.assertEqual(assess(d)["verdict"], "overloaded")
        d = fixture()
        d["rate"] = 5000
        d["committed"] = 30000
        d["sends"] = [[t, t, t + 1000] for t in range(0, 6 * SECOND, 200000)]
        d["events"] = [
            [i + 1, t, t + (200000 if t >= 5 * SECOND else 2000), True]
            for i in range(30000)
            for t in [(i // TX) * 200000]
        ]
        for row in d["samples"]:
            row[1] *= 5
            row[2] *= 5
        self.assertEqual(assess(d)["reason"], "growth_rps")
        d = fixture()
        d["rate"] = 1_000_000
        with self.assertRaises(ValueError):
            assess(d)

    def test_metadata_is_not_free_text(self):
        for key in ("profile", "phase", "repeat", "checkpoint_ops", "endpoint"):
            with self.subTest(field=key), self.assertRaises(ValueError):
                assess(fixture() | {key: "postgres://sentinel:private@host"})

    def test_bracket_stops_at_uncertainty(self):
        rows = [
            {"rate": r, "repeat": n, "verdict": v}
            for r, v in [(1000, "sustained"), (2000, "overloaded"), (3000, "sustained")]
            for n in range(2)
        ]
        self.assertEqual(bracket(rows, 2), {"highest_pass": 1000, "next_failure": 2000})
        rows[3]["verdict"] = "sustained"
        self.assertEqual(bracket(rows, 2), {"highest_pass": 1000, "unresolved": 2000})
        self.assertIsNone(bracket(rows[1:], 2)["highest_pass"])

    def test_outage_requires_measured_backlog_and_recovery(self):
        d = fixture() | {"phase": "outage", "warmup": 0, "pause": [SECOND, 4 * SECOND]}
        self.assertEqual(assess(d)["reason"], "outage_unverified")
        for sample in d["samples"]:
            if SECOND < sample[0] < 4 * SECOND:
                sample[2] = TX
        self.assertEqual(assess(d)["reason"], "recovered")
        for sample in d["samples"]:
            if sample[0] >= 4 * SECOND:
                sample[2] = TX
        self.assertEqual(assess(d)["reason"], "recovery_timeout")

    def test_hard_stops(self):
        from report import check_resources

        check_resources(1, 1, 1, 3_000_000_000)
        for args in [
            (1, 1, 1, 0),
            (1, 3 << 30, 1, 3 << 30),
            (1, 1, 4 << 30, 3 << 30),
            (1_200_001, 1, 1, 3 << 30),
        ]:
            with self.assertRaises(RuntimeError):
                check_resources(*args)
        self.assertEqual(assess(fixture() | {"stop": "resource"})["reason"], "resource")

    def test_trial_plan_cannot_be_relabelled(self):
        from report import plan, validate_plan

        d = fixture() | {"rate": 2000, "seconds": 15}
        validate_plan(plan("matrix"), d)
        for key, bad in [("warmup", 12), ("seconds", 6), ("repeat", 2), ("rate", 9000)]:
            with self.assertRaises(ValueError):
                validate_plan(plan("matrix"), d | {key: bad})
        with self.assertRaises(ValueError):
            validate_plan(plan("matrix") | {"rates": [2000]}, d)

    def test_missing_lower_step(self):
        self.assertIsNone(
            bracket(
                [{"verdict": "sustained", "repeat": 0, "rate": 5000}], 1, [2000, 5000]
            )["highest_pass"]
        )

    def test_bad_sample_counters(self):
        for index in (1, 2):
            d = fixture()
            d["samples"][3][index] = 5000
            self.assertEqual(assess(d)["reason"], "observer_counters")

    def test_source_ack_cannot_follow_next_dispatch(self):
        d = fixture()
        d["sends"][0][2] = 2 * SECOND
        self.assertEqual(assess(d)["reason"], "source_clock")

    def test_observer_failure_shows_measured_gap(self):
        d = fixture() | {"poll_gap": 104914}
        row = assess(d)
        self.assertEqual(row["verdict"], "inconclusive")
        self.assertEqual(row["poll_ms"], 104.91)

    def test_offline_report_rejects_misfiled_trial(self):
        import gzip
        import json
        import tempfile
        from pathlib import Path

        from report import plan, report

        with tempfile.TemporaryDirectory() as td:
            folder = Path(td)
            (folder / "manifest.json").write_text(json.dumps(plan("matrix")))
            trial = fixture() | {"rate": 2000, "seconds": 15, "stop": "timeout"}
            with gzip.open(folder / "steady-per_batch-2000-0.json.gz", "wt") as out:
                json.dump(trial, out)
            with self.assertRaisesRegex(ValueError, "filename"):
                report(folder)

    def test_growth_uses_time_outstanding_between_samples(self):
        d = fixture()
        baseline = assess(d)["growth_rps"]
        # The same periodic stream sampled during its last brief backlog spike.
        d["samples"][-4][0] = 5 * SECOND + 1500
        d["samples"][-4][2] -= TX
        self.assertEqual(assess(d)["verdict"], "sustained")
        self.assertEqual(assess(d)["growth_rps"], baseline)
        # A step of 1000 outstanding rows over the final second of a 3 s window
        # has least-squares slope 1000 / (3**3 / 12) rows/s.
        d["sends"][-1][2] = 5 * SECOND
        for event in d["events"][-TX:]:
            event[2] = 6 * SECOND
        for e in d["events"][:-TX]:
            e[2] = e[1] + 1000
        self.assertEqual(assess(d)["growth_rps"], 444.44)
