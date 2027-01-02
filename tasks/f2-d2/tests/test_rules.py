"""Offline tests of result.py and of the check rules in native_grader/; no container is started."""
import argparse
from collections import deque
from concurrent.futures import Future
import csv
import importlib.util
import itertools
import json
import os
from pathlib import Path
import random
import re
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import threading
from types import SimpleNamespace
import time
import unittest
from unittest import mock

import yaml

HERE = Path(__file__).resolve().parent
TEMPORARY = tempfile.TemporaryDirectory()
unittest.addModuleCleanup(TEMPORARY.cleanup)
STAGE = Path(TEMPORARY.name)
sys.path.insert(0, str(HERE))

from native_grader import promparse, run as grading  # noqa: E402
from native_grader.context import Inconclusive, InfraError, TestFailure  # noqa: E402
from native_grader.f2 import api, inference, operations, paired, registry, wire, workloads  # noqa: E402
from native_grader.f2.context import InferenceContext  # noqa: E402
from native_grader.f2.device import Device  # noqa: E402
import result  # noqa: E402

PARAMS = json.loads((HERE / "package/tests/params.json").read_text())
PROFILE = json.loads((HERE / "profile.json").read_text())
PLAN = yaml.safe_load((HERE / "package/tests/tests.yaml").read_text())
MS = 1_000_000
SECOND = 1000 * MS


def fake(depth=2, **members):
    """A check context whose collaborators are the given members."""
    ctx = SimpleNamespace(**{"depth": depth, "params": PARAMS["params"], "cal": PARAMS["calibration"], "notes": {},
                             "check": wire.require, "quick": False, "seed": 1, "faults": [], **members})
    ctx.note = ctx.notes.__setitem__
    return ctx


class Clock:
    """The time of a check without its waiting: sleep() only moves the clock on."""

    def __init__(self):
        self.now = 1000 * SECOND

    def monotonic_ns(self):
        return self.now

    def monotonic(self):
        return self.now / 1e9

    def sleep(self, seconds):
        self.now += round(seconds * 1e9)


def overloaded(**changes):
    error = {"error": {"message": "x", "type": "overloaded", "param": None, "code": None}}
    return wire.Response(**{"status": 503, "headers": {"retry-after": "1"}, "raw": json.dumps(error).encode(),
                            **changes})


class Plan(unittest.TestCase):
    """The check plan, the profile, the requirement texts and the records for maintainers agree."""

    def test_every_check_runs_the_function_that_the_plan_names(self):
        self.assertEqual([(row["id"], row["gate"]) for row in PLAN], [(row["id"], row["gate"]) for row in PROFILE["checks"]])
        for row in PLAN:
            module, name = row["implementation_entry"].split(":")
            self.assertIs(registry.resolve(row["id"]), getattr(importlib.import_module(module), name), row["id"])

    def test_requirement_texts_and_records(self):
        task, hidden = HERE.parent / "environment/task", HERE / "package/hidden"
        load = lambda path: yaml.safe_load(path.read_text())  # noqa: E731
        texts = {row["id"]: row["text"] for row in load(task / "reqs.yaml")}
        self.assertEqual(texts, dict(re.findall(r"^\*\*(REQ-F2-[A-Z]+-\d+)\*\* \([^)]*\): (.*)$",
                                                (task / "spec.md").read_text(), re.M)))
        sentences = {f"{key}#{number}": text for key, entry in load(hidden / "reqs.sentences.yaml").items()
                     for number, text in entry["sentences"].items()}
        records = {row["id"]: row for row in load(hidden / "requirements.yaml")}
        self.assertEqual({key: row["text"] for key, row in records.items()}, sentences)
        for key, text in texts.items():
            self.assertEqual(" ".join(sentences[name] for name in sentences if name.split("#")[0] == key), text)
        covered = {key: [row["id"] for row in PLAN if key in row["reqs"]] for key in sentences}
        self.assertEqual({key: row["checks"] for key, row in records.items()}, covered)
        self.assertTrue(all(covered.values()))
        with (hidden / "trace.csv").open(newline="") as stream:
            traced = [(f"{row['req']}#{row['sentence']}", row["test"]) for row in csv.DictReader(stream)]
        self.assertEqual(traced, [(key, row["id"]) for row in PLAN for key in row["reqs"]])
        self.assertEqual(load(hidden / "contract_constants.yaml"), PARAMS["calibration"])


class Result(unittest.TestCase):
    def build(self, statuses, default="PASS"):
        with tempfile.TemporaryDirectory() as directory:
            out = Path(directory)
            (out / "native").mkdir()
            (out / "driver.log").write_text("log\n")
            rows = [{"id": row["id"], "status": statuses.get(row["id"], default)} for row in PROFILE["checks"]]
            (out / "native/tests.json").write_text(json.dumps([row for row in rows if row["status"]]))
            document = result.build(PROFILE, out)
        self.assertEqual([row["id"] for row in document["checks"]], [row["id"] for row in PROFILE["checks"]])
        self.assertTrue(all(row["detail"] for row in document["checks"]))
        self.assertIn("driver.log", document["evidence"])
        return document

    def test_status_follows_the_mandatory_checks(self):
        passed = self.build({})
        self.assertEqual((passed["status"], passed["success"], passed["score_valid"]), ("PASS", True, True))
        failed = self.build({"F2-D2-LEAF-001": "FAIL", "F2-D2-COMP-001": "ERROR_INFRA"})
        self.assertEqual((failed["status"], failed["success"]), ("FAIL", False))
        verdicts = {row["id"]: row["status"] for row in failed["checks"]}
        self.assertEqual(verdicts["F2-D2-COMP-001"], "INCONCLUSIVE")
        self.assertEqual(verdicts["F2-D2-COMP-002"], "PASS")

    def test_missing_rows_and_failed_build(self):
        unobserved = self.build({"F2-D2-OPS-002": None})
        self.assertEqual((unobserved["status"], unobserved["success"], unobserved["score_valid"]),
                         ("INCONCLUSIVE", None, False))
        self.assertEqual(self.build({}, default="BLOCKED")["status"], "FAIL")

    def test_diagnostic_check_does_not_change_the_verdict(self):
        self.assertEqual(self.build({"F2-D2-LEAF-008": None})["status"], "PASS")


class PairedLatency(unittest.TestCase):
    def setUp(self):
        self.ctx = fake(test={"id": "F2-D2-SLO-001"})
        self.ctx.cal = dict(self.ctx.cal, ttft_mult=1, tpot_mult=1, tpot_add_ms=0)
        self.ctx.params = {"device": {"latency_ns": dict(c0=100, c1=0, c2=0, c3=0, c4=0)}}
        self.ctx.note("workload", dict(name="CONV", warmup_s=60, window_s=300, measured=203))

    @staticmethod
    def sample(offset, first=100, gap=100, n=16):
        start = 1_000_000 + offset
        return wire.Response(status=200, body={"model": "sim-7b-v1", "stream": True}, tenant="bench",
                             expected=dict(prompt_tokens=5, completion_tokens=n, finish_reason="length"),
                             scheduled_ns=start, sent_ns=start + 10,
                             event_ns=[start + 10] + [start + first + i * gap for i in range(n)])

    def measured(self, count=203):
        rows = [self.sample(60 * SECOND + i * SECOND) for i in range(count)]
        self.ctx.slo_schedule = [self.sample(i) for i in range(252 - count)] + rows
        self.ctx.notes["workload"]["measured"] = count
        return rows

    def test_joint_p95_uses_scheduled_origin_and_excludes_only_warmup(self):
        responses = self.measured()
        # Rank 193 of 203. Ten slower TTFTs precede the critical TPOT in descending order.
        for i in range(10):
            responses[i].event_ns = self.sample(60 * SECOND + i * SECOND, first=250).event_ns
        responses[10].event_ns = self.sample(70 * SECOND, gap=180).event_ns
        short = self.sample(71 * SECOND, n=15, gap=999)
        responses[11].event_ns, responses[11].expected = short.event_ns, short.expected
        self.ctx.slo_schedule[0].event_ns = self.sample(0, first=500).event_ns
        workloads.judge_slo(self.ctx, responses, 0)
        notes = self.ctx.notes
        self.assertEqual(notes["performance_metrics"], {"slo_001_joint_p95": 1.8})
        self.assertEqual(notes["slo"], {"requests": 203, "tpot_requests": 202, "p95_rank": 193,
                                        "misses": 11, "absolute_pass": False})
        self.assertRegex(notes["performance_workload"], "^[0-9a-f]{64}$")
        previous = notes["performance_workload"]
        self.ctx.slo_schedule[0].body["temperature"] = .7
        workloads.judge_slo(self.ctx, responses, 0)
        self.assertNotEqual(previous, notes["performance_workload"])
        self.assertEqual(notes["performance_metrics"]["slo_001_joint_p95"], 1.8)

    def test_drain_covers_warmup_and_is_tied_to_last_planned_arrival(self):
        for late in (False, True):
            device = SimpleNamespace(step_lateness=lambda *_: {"wake_late_p99_ns": MS})
            ctx = fake(test={"id": "F2-D2-SLO-001"}, verify=mock.Mock(), devices=[device])
            origin = 1_000_000_000
            clock = SimpleNamespace(monotonic_ns=lambda: origin, monotonic=lambda: 3.0)
            # Two observations, one warm-up. Only the warm-up can violate the bound.
            deadline = origin + (1 + ctx.cal["slo_drain_s"]) * 1_000_000_000
            def send(body, **kwargs):
                end = deadline + int(body["warmup"] and late)
                return wire.Response(status=200, body=body, ended_ns=end)
            ctx.chat = send
            with mock.patch.object(workloads, "Workloads") as generator, mock.patch.object(workloads, "time", clock):
                generator.return_value.schedule.return_value = [(i, {"warmup": not i}, "bench", {}) for i in range(2)]
                if late:
                    with self.assertRaisesRegex(TestFailure, "scheduled drain"):
                        workloads.replay(ctx, "CONV", rate=1, window=1, warmup=1)
                else:
                    measured = workloads.replay(ctx, "CONV", rate=1, window=1, warmup=1)
                    self.assertEqual(measured, ctx.slo_schedule[1:])
                    self.assertEqual(len(ctx.slo_schedule), 2)
                self.assertEqual(ctx.verify.call_count, 2)

    def test_simulator_late_wake_requires_a_retry(self):
        def replay(wake, release):
            device = Device.__new__(Device)
            device.sync = mock.Mock()
            # The extra observation outside the window must not change rank 99.
            device.steps = {i: (i, 1, 0, 0, 99 if i == 0 else 101, 0, 0, release, late)
                            for i, late in enumerate([10 * MS] + [0] * 98 + [wake, 10 * MS])}
            ctx = fake(test={"id": "F2-D2-SLO-001"}, devices=[device], verify=mock.Mock(),
                       chat=lambda *a, **k: wire.Response(status=200, ended_ns=102))
            clock = SimpleNamespace(monotonic_ns=mock.Mock(side_effect=[100, 103]), monotonic=lambda: 1)
            with mock.patch.object(workloads, "Workloads") as generator, mock.patch.object(workloads, "time", clock):
                generator.return_value.schedule.return_value = [(0, {}, "bench", {})]
                workloads.replay(ctx, "CONV", rate=1, window=1)
            return ctx.notes["simulator_timing"]
        self.assertEqual(replay(MS, 2 * MS), {"steps": 100, "wake_late_p99_ns": MS, "release_late_p99_ns": 2 * MS})
        with self.assertRaisesRegex(InfraError, "wake-up P99"):
            replay(MS + 1, 900000)

    def test_nearest_rank_boundaries_and_incomplete_windows(self):
        for n, rank in ((199, 190), (200, 190), (201, 191), (203, 193)):
            with self.subTest(n=n):
                rows = self.measured(n)
                for i in range(n - rank):
                    rows[i].event_ns = self.sample(60 * SECOND + i * SECOND, first=200).event_ns
                workloads.judge_slo(self.ctx, rows, 0)
                self.assertEqual(self.ctx.notes["slo"]["p95_rank"], rank)
                self.assertTrue(self.ctx.notes["slo"]["absolute_pass"])
                self.assertEqual(self.ctx.notes["performance_metrics"]["slo_001_joint_p95"], 1.0)
        for invalid in ([], rows[:-1], rows[1:] + [rows[-1]]):
            with self.assertRaises(InfraError):
                workloads.judge_slo(self.ctx, invalid, 0)
        self.ctx.slo_schedule.pop(0)
        with self.assertRaises(InfraError):
            workloads.judge_slo(self.ctx, rows, 0)

    def test_digest_covers_order_and_outcome_but_not_observed_time_or_tags(self):
        def digest(rows):
            return paired.workload_digest(self.ctx, rows)
        rows = [self.sample(0), self.sample(12, n=1)]
        target = digest(rows)
        for row in rows:
            row.scheduled_ns += 100000
            row.tag = "fresh"
            row.ended_ns = 12345
        self.assertEqual(target, digest(list(reversed(rows))))
        rows[1].scheduled_ns += 1
        self.assertNotEqual(target, digest(rows))
        rows[1].scheduled_ns -= 1
        rows[1].expected["completion_tokens"] = 2
        self.assertNotEqual(target, digest(rows))
        rows[1].scheduled_ns = rows[0].scheduled_ns
        self.assertNotEqual(digest(rows), digest(list(reversed(rows))))

    def test_invalid_timing_and_non_streaming_production(self):
        row = self.sample(0)
        row.event_ns.pop()
        with self.assertRaises(InfraError):
            paired.normalized_samples(self.ctx, [row], 0)
        row.body["stream"] = False
        tokens = [{"position": i, "produced_ns": row.scheduled_ns + 100 + i * 200} for i in range(16)]
        self.ctx.tokens = lambda tag: [{"position": 0, "produced_ns": row.scheduled_ns + 9999}] + tokens[::-1]
        self.assertEqual(paired.normalized_samples(self.ctx, [row], 0), [(1, 2)])

    def test_only_hard_pass_with_complete_evidence_is_exported(self):
        identity = self.ctx.test["id"]
        fields = {"slo_001_joint_p95": 1.23}
        note = {"performance_metrics": fields, "performance_workload": "a" * 64}
        with tempfile.TemporaryDirectory() as directory:
            out = Path(directory)
            (out / "native").mkdir()
            def export(status, sample):
                rows = [{"id": identity, "status": status, "notes": [sample]},
                        {"id": "F2-D2-FLT-001", "status": "FAIL"}]
                (out / "native/tests.json").write_text(json.dumps(rows))
                return result.build(PROFILE, out)
            doc = export("PASS", note)
            self.assertEqual(doc["status"], "FAIL")
            self.assertEqual(doc["performance_metrics"], fields)
            self.assertEqual(doc["performance_workloads"], {identity: "a" * 64})
            for status, sample in (("FAIL", note), ("PASS", {}),
                                   ("PASS", dict(note, performance_metrics={"slo_001_joint_p95": -1})),
                                   ("PASS", dict(note, performance_workload=""))):
                doc = export(status, sample)
                self.assertEqual(doc["performance_metrics"], {})
                self.assertEqual(doc["performance_workloads"], {})


class Grading(unittest.TestCase):
    """Grader.run with the deployment and the checks replaced."""

    def grade(self, deploys, check=lambda ctx: None):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name)
        shutil.copytree(HERE / "package", root / "package")
        shutil.copytree(HERE.parent / "environment/task", root / "package/task")
        (root / "submission").mkdir()
        outcomes = iter(deploys)

        class Stub(grading.Grader):
            attempts = 0

            def host_requirements(self):
                pass

            def build(self):
                return True

            def teardown(self):
                pass

            def _canary(self):
                return None

            def _deploy(self, config, stability_s):
                self.attempts += 1
                outcome = next(outcomes, None)
                if outcome is not None:
                    raise outcome
                self.deployed = True
                self.endpoints = {"services": {}}

            def load_entry(self, entry):
                return check

        cpus = ",".join(map(str, sorted(os.sched_getaffinity(0))[-3:]))
        grader = Stub(argparse.Namespace(task=root / "package", submission=root / "submission", out=root / "native",
                                         backend="containers", tools_bin=None, sut_cpus="0", grader_cpus=cpus,
                                         rss_limit_gib=None, quick=False, tests=None, suites=None, canary="record",
                                         build="docker"))
        with mock.patch("builtins.print"):
            grader.run()
        grader.logf.close()
        rows = {row["id"]: row for row in json.loads((root / "native/tests.json").read_text())}
        self.assertEqual(len(rows), len(PROFILE["checks"]))
        return grader, rows

    def test_simulator_identity_follows_case_and_seed_even_after_retry(self):
        cases = []
        def record(ctx):
            cases.append((ctx.test["id"], ctx.seed, os.environ.get("ICB_PAIR_CASE")))
            if len(cases) == 1:
                raise InfraError("transient deployment error")
        with mock.patch.dict(os.environ, ICB_PAIR_SEED="a" * 64, ICB_PAIR_CASE="F2-D2-SETUP:0"):
            _, rows = self.grade([], check=record)
        self.assertEqual(cases[0], cases[1])
        self.assertTrue(all(actual == f"{key}:{seed}" for key, seed, actual in cases))
        self.assertEqual({key for key, _, _ in cases}, set(rows))
        self.assertEqual({row["status"] for row in rows.values()}, {"PASS"})

    def test_failed_first_deployment_leaves_the_checks_running(self):
        for error in (grading.DeployFailed("up exited 1"), InfraError("docker"), RuntimeError("bug")):
            grader, rows = self.grade([error])
            self.assertEqual({row["status"] for row in rows.values()}, {"PASS"})
            self.assertEqual(grader.first_deploy_error, "up exited 1" if isinstance(error, grading.DeployFailed) else None)

    def test_hopeless_deployments_stop_after_three_attempts(self):
        grader, rows = self.grade([grading.DeployFailed("no")] * 50)
        self.assertEqual(grader.attempts, 3)
        self.assertEqual({row["status"] for row in rows.values()}, {"FAIL"})

    def test_one_bad_check_costs_only_itself(self):
        for error, status in ((TestFailure("odd \ud800"), "FAIL"), (ValueError("odd \ud800"), "VERIFIER_BUG"),
                              (Inconclusive("x"), "INCONCLUSIVE"), (grading.TestTimeout(), "FAIL")):
            def check(ctx, error=error):
                if ctx.test["id"] == "F2-D2-LEAF-003":
                    raise error
            _, rows = self.grade([], check)
            self.assertEqual({key for key, row in rows.items() if row["status"] != "PASS"}, {"F2-D2-LEAF-003"})
            self.assertEqual(rows["F2-D2-LEAF-003"]["status"], status)


    def test_premature_readiness_waits_for_the_load_and_is_kept(self):
        states = deque(["LOADED_LOADING", "LOADED_LOADING", "LOADED_LOADED"])
        device = SimpleNamespace(rpc=lambda method: {"item": [{"release": "sim-7b-v1", "state": states.popleft()}]})
        with tempfile.TemporaryDirectory() as directory:
            cluster = SimpleNamespace(deploy_dir=Path(directory), devices=[device], events=lambda: [],
                                      inventory=lambda *a: {"nodes": [{"address": "h"}]})
            (cluster.deploy_dir / "endpoints.json").write_text('{"services": {"admin": ["h:1"]}}')
            grader = grading.Grader.__new__(grading.Grader)
            grader.__dict__.update(family="F2", topology={}, task={"id": "F2-D2", "depth": 2}, hidden=PARAMS, deployed=False,
                                   pkg=HERE.parent / "environment", cluster=cluster, provision=lambda: None,
                                   deployer=lambda *a: SimpleNamespace(returncode=0, stdout=b'{"ready": true}', stderr=b""))
            with mock.patch.object(grading.jsonschema, "validate"), mock.patch.object(grading, "http_status", return_value=200):
                grader._deploy({}, 0)
        self.assertTrue(grader.deployed)
        self.assertIn("0/1", cluster.premature_readiness)


class Adapter(unittest.TestCase):
    """evaluate.py with the Docker CLI replaced."""

    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        environment = {"CB_F2_TRIAL": temporary.name, "CB_F2_KIT": "/kit", "CB_SINGLE_HOST_RUN": "r", "CB_F2_NETWORK": "n"}
        with mock.patch.dict(os.environ, environment):
            spec = importlib.util.spec_from_file_location("f2_d2_evaluate", HERE / "evaluate.py")
            self.evaluate = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(self.evaluate)
        (self.root / "submission").mkdir()

    def build(self, wait):
        grader = self.evaluate.SingleHostGrader.__new__(self.evaluate.SingleHostGrader)
        grader.__dict__.update(sub=self.root / "submission", app=self.root / "app", out=self.root, deployment_prefix="p")
        calls = []

        def run(command, **kwargs):
            calls.append(command[1])
            if command[1] == "wait" and wait is None:
                raise subprocess.TimeoutExpired(command, 900)
            return SimpleNamespace(stdout=wait or b"", stderr=b"")
        with mock.patch.object(self.evaluate.subprocess, "run", side_effect=run), mock.patch.object(os, "chown"):
            return grader.build(), calls

    def test_build(self):
        self.assertTrue(self.build(b"0\n")[0])
        shutil.rmtree(self.root / "app")
        self.assertFalse(self.build(b"1\n")[0])
        shutil.rmtree(self.root / "app")
        built, calls = self.build(None)
        self.assertFalse(built)
        self.assertEqual(calls, ["run", "wait", "kill", "logs", "rm"])
        self.assertTrue(json.loads((self.root / "build.json").read_text())["timeout"])

    def test_deploy_uses_the_declared_interpreter(self):
        for script, mode in (("#!/usr/bin/env python3\nimport sys\nprint(sys.argv[1])\n", 0o755),
                             ("#!/usr/bin/env bash\necho \"$1\"\n", 0o755), ("echo \"$1\"\n", 0o644)):
            with self.subTest(script=script, mode=mode):
                path = self.root / "submission/deploy.sh"
                path.write_text(script)
                path.chmod(mode)
                with mock.patch.object(self.evaluate, "container") as container:
                    self.build(b"0\n")
                args = container.call_args.args
                build = args[args.index(self.evaluate.BUILD) + 1:]
                app = self.root / "app"
                output = subprocess.check_output(build, cwd=app, env=dict(os.environ, HOME=str(self.root)))
                self.assertEqual(output, b"build\n")
                cluster = self.evaluate.SingleHostCluster.__new__(self.evaluate.SingleHostCluster)
                cluster.deployer_name = "local-test"
                for command in ("up", "status", "down"):
                    with mock.patch.object(subprocess, "run") as capture:
                        cluster.deployer([command, "--inventory", "file name"], 10)
                    args = capture.call_args.args[0]
                    deploy = args[args.index(cluster.deployer_name) + 1:]
                    output = subprocess.check_output(deploy, cwd=app, env=dict(os.environ, HOME=str(self.root)))
                    self.assertEqual(output, command.encode() + b"\n")
                shutil.rmtree(app)

    def test_tree_that_cannot_be_copied_is_a_failed_build(self):
        os.mkfifo(self.root / "submission/pipe")
        built, calls = self.build(b"0\n")
        self.assertEqual((built, calls), (False, []))
        self.assertIn("pipe", (self.root / "build.log").read_text())

    def test_stop_outlives_a_stuck_engine(self):
        cluster = self.evaluate.SingleHostCluster.__new__(self.evaluate.SingleHostCluster)
        (self.root / "device").mkdir()
        cluster.__dict__.update(root=self.root, nodes=[SimpleNamespace(container="a")], deployer_name="b", device_name="c",
                                oracle=SimpleNamespace(close=lambda: None))
        with mock.patch.object(self.evaluate.subprocess, "run", side_effect=subprocess.TimeoutExpired("docker", 60)), \
                mock.patch("builtins.print"):
            cluster.stop()


class Judged(unittest.TestCase):
    def rejects(self, function, *args, **kwargs):
        with self.assertRaises(TestFailure):
            function(*args, **kwargs)


class Rules(Judged):
    def test_sampling_parameters_even_without_a_seed(self):
        def check(kind, wrong=None):
            sequences, records = {}, []
            device = SimpleNamespace(seqs=sequences.__getitem__)
            ctx = fake(test={"id": "F2-D2-" + kind}, rng=random.Random(7), devices=[device],
                       body=lambda **k: k, records=records, tokens=lambda tag: [{"token": int(tag)}])
            def chat(body):
                tag = str(len(records))
                records.append(wire.Response(body=body, tag=tag))
                bits = lambda key: struct.unpack("<I", struct.pack("<f", body[key]))[0]  # noqa: E731
                seq = {"seed": body.get("seed", 123) % 2**64, "temp_bits": bits("temperature"), "top_p_bits": bits("top_p")}
                sequences[tag] = [seq, seq.copy()]
                if wrong:
                    sequences[tag][1][wrong] ^= 1
                return records[-1]
            ctx.chat = chat
            inference.semantics(ctx)
            return records
        for kind in ("COMP-007", "COMP-009"):
            records = check(kind)
            self.assertEqual(len(records), 24)
            for key in ("temp_bits", "top_p_bits"):
                self.rejects(check, kind, key)
        self.rejects(check, "COMP-009", "seed")
        unseeded = check("COMP-007", "seed")   # the server chooses its own seed
        for i in range(6):
            for field, offset in (("temperature", 6), ("top_p", 12)):
                a, b = unseeded[i].body, unseeded[i + offset].body
                self.assertNotIn("seed", b)
                self.assertNotEqual(a[field], b[field])
                self.assertEqual({**a, field: b[field]}, b)

    def test_token_pacing(self):
        lags = lambda late, n: [wire.Response(lag_ns=[250 * MS] * (n - late) + [251 * MS] * late)]  # noqa: E731
        inference.pacing(fake(), lags(1, 100))
        inference.pacing(fake(), lags(0, 1) + lags(3, 299))
        self.rejects(inference.pacing, fake(), lags(1, 99))
        self.rejects(inference.pacing, fake(), lags(2, 100))
        self.rejects(inference.pacing, fake(), [])

    def test_slo_check_judges_the_pacing_of_the_whole_run(self):
        for lag, accepted in ((MS, True), (2000 * MS, False)):   # 2 s: a response that is sent in one piece
            measured = [wire.Response(lag_ns=[MS] * 10)]
            ctx = fake(test={"id": "F2-D2-SLO-001"}, devices=[], records=[wire.Response(lag_ns=[lag] * 10), *measured])
            with mock.patch.object(inference, "replay", return_value=measured), \
                    mock.patch.object(inference, "judge_slo"):
                inference.objectives(ctx) if accepted else self.rejects(inference.objectives, ctx)

    def test_verify_bounds_the_response_time_and_records_the_lag(self):
        expected = {"completion_tokens": 1, "prompt_tokens": 5, "tokens": [7]}
        token = {"position": 4, "token": 7, "produced_ns": 10, "model_release": 1, "lora_release": 0}
        for seconds, scheduled, accepted in ((119, 0, True), (121, 0, False), (121, 1, True)):
            ctx = InferenceContext.__new__(InferenceContext)
            ctx.depth, ctx.documents, ctx.faults = 2, {}, []
            ctx.tokens = lambda tag: [token]
            ctx._get_cluster = lambda: SimpleNamespace(oracle=SimpleNamespace(
                expected=lambda *a, **k: (expected, ["x"]), release_ids=lambda release: (1, 0)))
            response = wire.Response(status=200, body={"model": "sim-7b-v1", "stream": True}, sent_ns=1, body_sent_ns=2,
                                     event_ns=[5, 30], ended_ns=2 + seconds * 10**9, scheduled_ns=scheduled)
            with mock.patch.object(wire, "completion"):
                ctx.verify(response) if accepted else self.rejects(ctx.verify, response)
            self.assertEqual(response.lag_ns, [20] if accepted else [])

    def test_a_token_may_be_produced_again_only_after_a_device_error(self):
        expected = {"completion_tokens": 2, "prompt_tokens": 5, "tokens": [7, 8]}

        def verify(*productions, fault=None):
            ctx = InferenceContext.__new__(InferenceContext)
            ctx.depth, ctx.documents, ctx.faults = 2, {}, [] if fault is None else [fault]
            ctx.tokens = lambda tag: [{"position": position, "token": token, "produced_ns": at, "model_release": 1,
                                       "lora_release": 0} for position, token, at in productions]
            ctx._get_cluster = lambda: SimpleNamespace(oracle=SimpleNamespace(
                expected=lambda *a, **k: (expected, ["x", "y"]), release_ids=lambda release: (1, 0)))
            response = wire.Response(status=200, body={"model": "sim-7b-v1", "stream": True}, sent_ns=40 * SECOND,
                                     body_sent_ns=40 * SECOND, event_ns=[(41 + i) * SECOND for i in range(5)],
                                     ended_ns=46 * SECOND)
            with mock.patch.object(wire, "completion"):
                ctx.verify(response)
            return response.lag_ns
        first, again, second = (4, 7, 41 * SECOND), (4, 7, 43 * SECOND), (5, 8, 43 * SECOND)
        verify(first, second)
        self.rejects(verify, first, again, second)
        self.assertEqual(verify(first, again, second, fault=42 * SECOND), [SECOND, 0])   # the earliest production counts
        verify(first, again, second, fault=11 * SECOND)              # sent less than 30 s after the fault
        for productions in ((first, again, second, (6, 9, 44 * SECOND)),       # beyond the end of the generation
                            (first, (4, 9, 40 * SECOND), second), (first,)):   # another token first; a token without a production
            self.rejects(verify, *productions, fault=42 * SECOND)
        self.rejects(verify, first, again, second, fault=9 * SECOND)           # the fault was over long before

    def test_device_accounting_is_read_to_the_end(self):
        rows = [{"tag": tag, "device_ns": charged} for tag, charged in (("a", "5"), ("b", "6"), ("c", "7"))]
        pages = {0: {"tag": rows[:2], "next_tag_id": "2", "tags_total": "3"},
                 2: {"tag": rows[2:], "next_tag_id": "3", "tags_total": "3"}}
        device = Device.__new__(Device)
        device.rpc = lambda method, body: pages[body["first_tag_id"]]
        self.assertEqual([row["tag"] for row in device.tags()], ["a", "b", "c"])
        self.assertEqual(device.total_charged(), 18)
        device._events, syncs = {"a": [1, 2]}, []
        device.sync = lambda: syncs.append(1)
        self.assertEqual(device.productions(["a", "b"]), {"a": [1, 2], "b": []})
        self.assertEqual((device.token_events("a"), len(syncs)), ([1, 2], 2))

    def test_start_is_judged_against_the_end_of_the_load(self):
        second = 10**9
        ready = lambda status, end=5: wire.Response(status=status, ended_ns=end * second)  # noqa: E731
        chat = lambda end, make=overloaded, sent=4, **k: make(  # noqa: E731
            body_sent_ns=int(sent * second), ended_ns=int(end * second), **k)
        served = lambda **k: wire.Response(status=200, **k)  # noqa: E731
        seen = lambda *probes, file=1, refused=(): {"file_ns": file * second, "refused": list(refused),  # noqa: E731
                                                    "last_missing_ns": file * second - MS,
                                                    "load_end_ns": 7 * second, "probes": list(probes)}
        inference.judge_start(fake(), seen((ready(503), chat(4.1)), (ready(200, 8), chat(8, served, sent=6.5))))
        for bad in (seen((ready(200), chat(4.1))), seen((ready(503), chat(4.1, served))),
                    seen((ready(503), chat(5.5))), seen((ready(503), chat(8, served)),),
                    seen((ready(503), chat(4.1, headers={}))), seen((ready(503), chat(4.1)), file=8),
                    seen((ready(503), chat(4.1)), refused=["a"])):
            self.rejects(inference.judge_start, fake(), bad)
        with self.assertRaises(InfraError):
            inference.judge_start(fake(), {})
        with self.assertRaises(InfraError):
            inference.judge_start(fake(), seen())
        crossing = (ready(200, 8), chat(7.1, served, sent=6.999))
        with self.assertRaises(InfraError):
            inference.judge_start(fake(), seen(crossing, file=6.998))
        self.rejects(inference.judge_start, fake(), seen(crossing, file=7.002))
        self.rejects(inference.judge_start, fake(), seen((ready(200, 6.999), crossing[1]), file=6.998))

    def watch(self, ready_status, chat_status):
        """watch_load against a local server whose model is loaded after 0.6 s."""
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        begin = time.monotonic_ns()
        end = begin + 600 * MS

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(200 if time.monotonic_ns() > end else ready_status)
                self.end_headers()

            def log_message(self, *args):
                pass
        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        address = "127.0.0.1:%d" % server.server_address[1]
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)

        def rpc(method):
            loaded = time.monotonic_ns() > end
            return {"item": [{"release": "sim-7b-v1", "state": "LOADED_LOADED" if loaded else "LOADED_LOADING",
                              "t_load_end_ns": str(end if loaded else 0)}]}

        def chat(body, **kwargs):
            now = time.monotonic_ns()
            return overloaded(body_sent_ns=now, ended_ns=now + 1, status=200 if now > end else chat_status)
        ctx = fake(cluster=SimpleNamespace(name="old"), chat=chat, body=lambda **k: k, pkg=HERE.parent / "environment")

        def redeploy():
            ctx.cluster = None
            time.sleep(.05)
            ctx.cluster = SimpleNamespace(deploy_dir=Path(directory.name), devices=[SimpleNamespace(rpc=rpc)])
            path = Path(directory.name) / "endpoints.json"
            path.write_text("{")
            time.sleep(.05)
            path.write_text(json.dumps({"services": {name: [address] for name in ("llm", "admin", "metrics")}}))
            time.sleep(1.2)
        ctx.redeploy = redeploy
        inference.observe_start(ctx)
        return ctx.notes["start"]

    def test_start_is_observed_during_the_load(self):
        self.assertGreaterEqual(self.watch(503, 503)["chats"], 1)
        self.rejects(self.watch, 200, 503)
        self.rejects(self.watch, 503, 200)

    def test_startup_chat_does_not_wait_for_readiness_or_tcp_probes(self):
        sent, clock, seen = threading.Event(), Clock(), {}
        loaded = clock.now + 10 * MS
        def chat(*args, **kwargs):
            sent.set()
            return overloaded(body_sent_ns=clock.now, ended_ns=clock.now+MS)
        def ready(*args, **kwargs):
            self.assertTrue(sent.wait(1))
            return wire.Response(status=200, ended_ns=loaded+MS)
        def connect(*args, **kwargs):
            self.assertTrue(sent.wait(1))
            return mock.Mock()
        def rpc(method):
            return {"item": [{"release": "sim-7b-v1", "state": "LOADED_LOADED", "t_load_end_ns": loaded}]}
        with tempfile.TemporaryDirectory() as directory, mock.patch.object(wire, "request", ready), \
                mock.patch.object(socket, "create_connection", connect), mock.patch.object(inference, "time", clock):
            cluster = SimpleNamespace(deploy_dir=Path(directory), devices=[SimpleNamespace(rpc=rpc)])
            services = {name: ["127.0.0.1:1234"] for name in ("llm", "admin", "metrics")}
            (cluster.deploy_dir / "endpoints.json").write_text(json.dumps({"services": services}))
            ctx = fake(cluster=cluster, body=lambda **k: k, chat=chat, pkg=HERE.parent / "environment")
            inference.watch_load(ctx, None, threading.Event(), seen)
            inference.judge_start(ctx, seen)
            self.assertEqual(ctx.notes["start"]["chats"], 1)

    def test_metrics_follow_the_responses_and_the_device(self):
        def answered(status, tokens=0, **members):
            model = "sim-7b-v1" if status == 200 else "missing-model"
            return wire.Response(status=status, body={"model": model}, expected={"completion_tokens": tokens}, **members)
        responses = [answered(200, 1), answered(200, 9), answered(404), answered(200, cancelled=True)]

        def reconcile(ok=3, missing=1, tokens=15, ttft=2, tpot=1, queue=0, used=4, unseen=0):
            """Two answers have 10 tokens together; the client of the last stream left after 5."""
            expositions = deque(["", f'llm_requests_total{{model="sim-7b-v1",code="200"}} {ok}\n'
                                     f'llm_requests_total{{model="unknown",code="404"}} {missing}\n'
                                     f'llm_tokens_generated_total{{model="sim-7b-v1"}} {tokens}\n'
                                     f'llm_ttft_seconds_count {ttft}\nllm_tpot_seconds_count {tpot}\n'])
            produced = deque([{"sys:probe": 3}, {"sys:probe": 8, "a": 1, "b": 9, "c": 5}])
            device = SimpleNamespace(stats=lambda: {"kv_blocks_allocated": 4}, tags=lambda: [
                {"tag": tag, "tokens_produced": str(count)} for tag, count in produced.popleft().items()])
            ctx = fake(devices=[device], sleep=lambda s: None, metrics=lambda: [promparse.parse(expositions.popleft())],
                       metric={"queue_depth": queue, "kv_blocks_used": used}.get)
            inference.reconcile(ctx, inference.accounts(ctx), responses, unseen)
        reconcile()
        for wrong in (dict(ok=2, missing=2),      # the right total under the wrong codes
                      dict(ok=4), dict(ok=2), dict(tokens=10), dict(ttft=3), dict(tpot=2), dict(queue=1), dict(used=3)):
            self.rejects(reconcile, **wrong)
        reconcile(unseen=2)                       # the server may have counted a client that left unseen, or not
        reconcile(ok=5, unseen=2)
        self.rejects(reconcile, ok=6, unseen=2)
        self.rejects(reconcile, ok=2, unseen=2)

    def test_latency_histograms_have_the_measured_means(self):
        # A stream with its tokens after 100, 200 and 300 ms, and a response in one piece with tokens after 300 and 500 ms.
        stream = wire.Response(body={"stream": True}, body_sent_ns=SECOND, expected={"completion_tokens": 3},
                               event_ns=[SECOND + at * MS for at in (50, 100, 200, 300, 301, 302)])
        whole = wire.Response(body={}, body_sent_ns=SECOND, expected={"completion_tokens": 2})
        ctx = fake(tokens=lambda tag: [{"position": 5, "produced_ns": SECOND + 500 * MS},
                                       {"position": 4, "produced_ns": SECOND + 300 * MS}])

        def means(ttft, tpot):
            readings = [{"ttft_seconds_count": count, "ttft_seconds_sum": 7 + count * ttft,
                         "tpot_seconds_count": count, "tpot_seconds_sum": 7 + count * tpot} for count in (0, 2)]
            inference.latency_means(ctx, [stream, whole], *readings)
        for near in ((.2, .15), (.11, .08), (.29, .22)):
            means(*near)
        for far in ((.09, .15), (.31, .15), (.2, .07), (.2, .23)):
            self.rejects(means, *far)

    def test_flushes_during_the_load_and_directly_after_it(self):
        order, flushed = [], threading.Event()
        ctx = fake(flush=flushed.set, empty=lambda flush=True: order.append("flush" if flush else "look"), sleep=lambda s: None,
                   chat=lambda body, verify=True: order.append(body if verify else "answer"),
                   verify=lambda response: order.append("compare"))
        probes = ["utf8", "stop", "seed"]
        def load(_ctx, mix, clients, seconds):
            self.assertEqual(order, probes)
            self.assertEqual((mix, clients, seconds), ("MIX", 32, 60))
            self.assertTrue(flushed.wait(10))

        with (mock.patch.object(inference, "utf8_holdback_case", return_value=("utf8", None)),
              mock.patch.object(inference, "cross_token_stop_case", return_value="stop"),
              mock.patch.object(inference, "high_seed_case", return_value="seed"),
              mock.patch.object(inference, "closed", load),
              mock.patch.object(inference, "Workloads") as workload):
            workload.return_value.sample.return_value = ({}, "bench", [])
            inference.flush_under_load(ctx)
        self.assertEqual(order, probes + ["answer"] * 32 + ["flush"] + ["compare"] * 32 + ["look"])

    def test_metrics_exist_before_the_first_request(self):
        plain = "".join(f"# TYPE {name} {kind}\n{sample} 0\n" for name, kind, sample in (
            ("llm_ttft_seconds", "histogram", "llm_ttft_seconds_count"),
            ("llm_tpot_seconds", "histogram", "llm_tpot_seconds_count"),
            ("llm_queue_depth", "gauge", "llm_queue_depth"), ("llm_kv_blocks_used", "gauge", "llm_kv_blocks_used")))
        labelled = ('# TYPE llm_requests_total counter\nllm_requests_total{model="m",code="200"} 1\n'
                    '# TYPE llm_tokens_generated_total counter\nllm_tokens_generated_total{model="m"} 2\n')

        def schema(first, count=2):
            texts, sent = deque([first, plain + labelled]), []
            lengths = deque([1, count])
            api.metrics_schema(fake(pkg=HERE / "package", metrics=lambda: [promparse.parse(texts.popleft())],
                                    body=lambda **k: k, chat=sent.append,
                                    oracle=SimpleNamespace(expected=lambda b: ({"completion_tokens": lengths.popleft()}, []))))
            self.assertIn("probe 1", sent[0]["messages"][0]["content"])   # probe 0 ends with its first token
        schema(plain)
        self.rejects(schema, "")

    def test_validation_order_and_defaults(self):
        calls = []

        def answer(ctx, body, code=400, error="", detail=None, *, raw=None, headers=()):
            calls.append((code, detail, bool(headers), raw is not None, body))
        ctx = fake(body=lambda **k: {"model": "sim-7b-v1", "messages": "short", "max_tokens": 32, **k},
                   prompt=lambda n: n, chat=lambda body: calls.append((200, None, False, False, body)),
                   pkg=STAGE)
        with mock.patch.object(api, "rejected", side_effect=answer):
            api.validation_order(ctx)
            api.dependent_members(ctx)
        for code, detail, bad_tag, oversized, body in calls:
            unknown = body["model"] != "sim-7b-v1"
            invalid = {"n", "temperature", "stop", "response_format", "stream_options"} & set(body) \
                or body["max_tokens"] == 0 or isinstance(body["messages"], list)
            self.assertEqual((code, detail), (413, None) if oversized else (400, None) if bad_tag or invalid
                             else (404, "model_not_found") if unknown else ("two rules expected", body))

    @unittest.skipUnless(os.environ.get("SIMACCEL_LIB"), "needs the oracle's library (SIMACCEL_LIB, SIMTOK_LIB)")
    def test_oracle_searches(self):
        from cbtools.runtime.simaccel import OraclePool
        for salt in (b"a" * 16, b"b" * 16, b"c" * 16):
            ctx = fake(oracle=OraclePool(salt), rng=random.Random(1),
                       body=lambda **k: {"model": "sim-7b-v1", "messages": [{"role": "user", "content": "Hi"}], **k},
                       prompt=lambda n, **k: InferenceContext.prompt(ctx, n, **k))
            case = inference.overlapping_stops_case(ctx, ctx.body(stream=True, max_tokens=48, temperature=1.5, seed=1))
            shorter, longer = case["stop"]
            text = ctx.oracle.expected({**case, "stop": []})[0]["text"]
            stopped = ctx.oracle.expected(case)[0]["text"]
            self.assertTrue(longer.endswith(shorter) and stopped + longer == text[:len(stopped) + len(longer)])
            ended = inference.eos_case(ctx, ctx.body(stream=True, max_tokens=512, temperature=1.0))
            length = ctx.oracle.expected(ended)[0]["completion_tokens"]
            self.assertEqual(ctx.oracle.expected({**ended, "max_tokens": length})[0]["finish_reason"], "stop")
            body = inference.lasting(ctx, 224, stream=True, max_tokens=256)
            generation = ctx.oracle.expected(body)[0]
            self.assertEqual((generation["prompt_tokens"], generation["completion_tokens"]), (224, 256))
            body = inference.holding(ctx, 40, 64, stream=True, max_tokens=96)
            (_, held), (_, plain) = (ctx.oracle.expected({**body, "stop": stop}) for stop in (body["stop"], []))
            self.assertEqual("".join(held), "".join(plain))   # no text is lost
            for count in range(41, 97):
                if 0 < len("".join(plain[40:count]).encode()) <= 112:   # the four stop strings begin with 112 bytes or more
                    self.assertLess(len("".join(held[:count])), len("".join(plain[:count])))
            ctx.oracle.close()


class Operations(Judged):
    """The checks with clients that leave, device faults, overload and shutdown, against fakes of the server and the device."""

    def test_services_survive_the_fault_scenarios(self):
        def scenario(kind, offset):
            now = int(time.time() * 1000)
            cluster = SimpleNamespace(nodes=["n1"], events=lambda node: [{"kind": kind, "time_ms": now + offset}])
            ctx = fake(test={"id": "F2-D2-FLT-007", "suite": "flt"}, cluster=cluster)
            with mock.patch.dict(registry.CHECKS, {"FLT-007": lambda ctx: None}):
                registry.run(ctx)
        scenario("start", 5000)
        scenario("exit", -5000)
        self.rejects(scenario, "exit", 5000)
        self.rejects(scenario, "restart", 5000)

    def test_service_is_back_within_fifteen_seconds(self):
        def back(seconds, *, elapsed=0, duration=.5):
            clock = Clock()
            affected_end = clock.now
            up = clock.now + seconds * SECOND
            clock.sleep(elapsed)

            def chat(body, verify, timeout, deadline_ns):
                sent = clock.now
                self.assertLessEqual(deadline_ns, min(sent + 2 * SECOND, affected_end + 15 * SECOND))
                self.assertAlmostEqual(timeout, (deadline_ns - sent) / SECOND)
                clock.sleep(duration)
                if clock.now >= up:
                    return wire.Response(status=200, events=["[DONE]"], sent_ns=sent, ended_ns=clock.now)
                return overloaded()
            with mock.patch.object(operations, "time", clock):
                ctx = fake(chat=chat, body=lambda **k: k, verify=lambda response: None)
                operations.recover(ctx, ended_ns=affected_end)
                self.assertEqual(ctx.notes["recovery"]["attempts"][-1]["ended_ns"], clock.now)
        back(0)
        back(14)
        back(14, elapsed=14.5)
        self.rejects(back, 16)
        self.rejects(back, 14, elapsed=14.8)
        self.rejects(back, 0, duration=2.001)
        self.rejects(back, 0, elapsed=15)

    def test_read_stops_at_absolute_deadline(self):
        with socket.create_server(("127.0.0.1", 0)) as server:
            address = "127.0.0.1:%d" % server.getsockname()[1]
            def serve():
                with server.accept()[0] as conn:
                    conn.recv(4096)
                    conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\ndata: {")
                    conn.settimeout(3)
                    # A partial event has no terminating LF. Only the client can end the read.
                    while conn.recv(4096):
                        pass
            thread = threading.Thread(target=serve, daemon=True)
            thread.start()
            deadline = time.monotonic_ns() + 100 * MS
            response = wire.request(address, "/", {"stream": True}, timeout=2, deadline_ns=deadline)
            thread.join(3)
            self.assertFalse(thread.is_alive())
            self.assertTrue(response.cancelled)
            self.assertLess(response.ended_ns, deadline + SECOND)

    def test_client_looks_at_its_response_and_leaves(self):
        with socket.create_server(("127.0.0.1", 0)) as server:
            ctx = fake(addr=lambda: "127.0.0.1:%d" % server.getsockname()[1])

            def visit():
                client = operations.Client(ctx, {"model": "sim-7b-v1"})
                connection, _ = server.accept()
                self.addCleanup(connection.close)
                request = b""
                while not request.endswith(b'{"model": "sim-7b-v1"}'):
                    request += connection.recv(4096)
                self.assertIn(f"X-IDD-Request-Id: {client.tag}\r\n".encode(), request)
                return client, connection

            def answer(client):
                while (first := client.answer()) is None:
                    time.sleep(.01)
                return first
            client, connection = visit()
            self.assertIsNone(client.answer())
            connection.sendall(b"HTTP/1.1 200 OK\r\n")
            self.assertEqual(answer(client)[9:12], b"200")
            self.assertEqual(client.ended_ns, 0)
            client.leave()
            left = client.ended_ns
            client.leave()
            self.assertTrue(client.sent_ns <= left == client.ended_ns)
            client, connection = visit()
            connection.close()
            self.assertEqual(answer(client), b"")   # the server hung up without a response
            client.leave()

    def test_request_is_gone_one_second_after_its_client_left(self):
        clock = Clock()
        first, second = (wire.Response(tag=tag, ended_ns=clock.now + at) for tag, at in (("a", 0), ("b", SECOND // 2)))

        def gone(held=None, last=SECOND, closed=SECOND, reopened=False):
            """`last` is the time from the first client's end to the last token of its request."""
            def rpc(method, body):
                self.assertGreaterEqual(clock.now, second.ended_ns + SECOND)
                return {"tag": [{"tag": tag, "seqs_open": int(tag == held)} for tag in body["tag"]]}
            tokens = {"a": [{"produced_ns": first.ended_ns + at} for at in (-MS, last)], "b": []}
            seq = {"tag": "a", "opened": first.ended_ns - MS,
                   "closed": first.ended_ns + closed if closed is not None else None}
            sequences = {1: seq}
            if reopened:
                sequences[2] = dict(seq, opened=first.ended_ns + SECOND, closed=None)
            device = SimpleNamespace(rpc=rpc, sequences=sequences, productions=lambda tags: {tag: tokens[tag] for tag in tags})
            with mock.patch.object(operations, "time", clock):
                self.assertEqual(operations.gone(fake(devices=[device]), [first, second]), tokens)
        gone()
        gone(closed=None)   # a reset can remove a sequence without a CloseSeq record
        self.rejects(gone, closed=1200 * MS)
        self.rejects(gone, reopened=True)
        self.rejects(gone, held="b")
        self.rejects(gone, last=SECOND + 1)   # the other client left half a second later, which changes nothing for this one

    def test_clients_leave_as_planned(self):
        def leave(key, cancelled=True):
            planned = []

            def chat(body, verify, cancel_after):
                planned.append(cancel_after)
                return wire.Response(status=200, body=body, cancelled=cancelled and cancel_after is not None)
            ctx = fake(test={"id": "F2-D2-" + key}, rng=random.Random(1), chat=chat, body=lambda **k: k, prompt=lambda n: n,
                       verify=lambda response: self.assertFalse(response.cancelled), empty=lambda: None,
                       oracle=SimpleNamespace(expected=lambda body: ({"completion_tokens": body["max_tokens"]}, [])))
            with mock.patch.multiple(operations, time=Clock(), lasting=lambda ctx, prompt_tokens, **members: members,
                                     Client=mock.DEFAULT, Workloads=mock.DEFAULT, gone=mock.DEFAULT, no_open_sequences=mock.DEFAULT,
                                     recover=mock.DEFAULT) as fakes:
                fakes["Client"].return_value.ended_ns = 0
                fakes["Workloads"].return_value.sample.return_value = ({"temperature": .5, "max_tokens": 64}, "bench", [])
                operations.disconnects(ctx)
            early = [call.args[1]["messages"] for call in fakes["Client"].call_args_list]
            self.assertEqual([len(call.args[1]) for call in fakes["gone"].call_args_list], [8 + len(early)])
            self.assertEqual([len(call.args[1]) for call in fakes["no_open_sequences"].call_args_list],
                             [1] * 9 if early else [8])
            return early, sorted(event for event in planned if event), planned.count(None)
        self.assertEqual(leave("FLT-004"), ([], [2] * 8, 0))
        self.assertEqual(leave("FLT-005"), ([7800], list(range(2, 10)), 4))
        self.rejects(leave, "FLT-005", cancelled=False)   # a stream that ended although its client was to leave

    def interrupted(self, check, *, before=4, pause=2.0, failed=False, effect=1, held=0, last=0,
                    early=False, status=0, target_tokens=1):
        """Run a check with a DEVICE_ERROR. Responses have 8 tokens, `before` of them when the fault comes, the next after `pause`
        seconds. The request of a client that leaves at the fault has `held` sequences and gets its last token `last` ns later."""
        clock, faults, applied, numbers, produced = Clock(), [], threading.Event(), itertools.count(), {}
        begin = clock.now

        def inject(kind):
            faults.append(clock.now)
            applied.set()
            return {"applied_ns": str(clock.now), "first_effect_ns": str(effect)}

        targets = []
        def chat(body, verify=True, on_sent=None, on_event=None, interrupt=None):
            tag = f"r{next(numbers)}"
            if interrupt:
                targets.append(tag)
                if early and len(targets) == 1:
                    on_sent(begin)
                    return wire.Response(status=200, body=body, tag=tag, body_sent_ns=begin, ended_ns=begin + MS,
                                         events=["[DONE]"], expected={"completion_tokens": 1200})
                left = threading.Event()
                interrupt.close = left.set
                on_sent(begin)
                self.assertTrue(left.wait(10))
                return wire.Response(status=status, body=body, tag=tag, cancelled=True, ended_ns=faults[-1])
            if on_sent is not None:
                on_sent(begin)
            if on_event is not None:
                on_event(SimpleNamespace(events=[None] * 900))
            if verify:
                return None
            self.assertTrue(applied.wait(10))
            times = [faults[0] + (index - before) * MS + (0 if index < before else round(pause * SECOND)) for index in range(8)]
            produced[tag] = [{"position": 4 + index, "produced_ns": at} for index, at in enumerate(times)]
            return wire.Response(status=500 if failed else 200, body=body, tag=tag, body_sent_ns=begin, event_ns=[begin, *times],
                                 expected={"completion_tokens": 8})

        device = SimpleNamespace(inject=inject, stats=lambda: {"step_in_flight": 1}, sequences={},
                                 rpc=lambda method, body: {"tag": [{"tag": tag, "seqs_open": held} for tag in body["tag"]]},
                                 productions=lambda tags: {tag: [{"produced_ns": faults[0] + last, "position": i}
                                                                 for i in range(target_tokens)] for tag in tags})
        ctx = fake(devices=[device], rng=random.Random(1), chat=chat, body=lambda **k: k, prompt=lambda n, prefix="": n,
                   tokens=produced.__getitem__, verify=lambda response: wire.require(response.status == 200, "failed"),
                   empty=lambda: None)
        with mock.patch.multiple(operations, time=clock, lasting=lambda ctx, prompt_tokens, **members: members,
                                 holding=lambda ctx, tokens, prompt_tokens, **members: members,
                                 accounts=mock.DEFAULT, reconcile=mock.DEFAULT) as fakes:
            check(ctx)
        return ctx, fakes["reconcile"]

    def test_finished_stream_gets_counted_and_another_client_leaves(self):
        for early in (False, True):
            for status in (0, 200):
                with self.subTest(early=early, status=status):
                    _, reconcile = self.interrupted(operations.generations_go_on, early=early, status=status)
                    (_, _, responses), options = reconcile.call_args
                    self.assertEqual(len([r for r in responses if not r.cancelled]), 7 + int(early))
                    self.assertEqual(len([r for r in responses if r.cancelled]), int(bool(status)))
                    self.assertEqual(options["unseen"], int(not status))
                    self.assertEqual(sum(r.events == ["[DONE]"] for r in responses), int(early))
        with self.assertRaisesRegex(InfraError, "cancellation boundary"):
            self.interrupted(operations.generations_go_on, target_tokens=1200)

    def test_device_error_during_a_prefill(self):
        self.interrupted(operations.prefill_fault, before=0)
        self.rejects(self.interrupted, operations.prefill_fault, before=0, failed=True)
        for premise in (dict(before=0, effect=0), dict(before=1)):   # the fault aborted no Step, or a Step after the first token
            with self.assertRaises(InfraError):
                self.interrupted(operations.prefill_fault, **premise)

    def test_streams_go_on_after_a_device_error(self):
        for check, faults in ((operations.interrupted_batch, 2), (operations.generations_go_on, 1)):
            with self.subTest(check=check.__name__):
                ctx, _ = self.interrupted(check)
                self.assertEqual((len(ctx.faults), set(ctx.notes["pauses_ms"])), (faults, {2000}))
                self.interrupted(check, pause=5)
                self.rejects(self.interrupted, check, pause=5.001)
                self.rejects(self.interrupted, check, failed=True)
                with self.assertRaises(InfraError):
                    self.interrupted(check, before=0)   # no stream had begun
        _, reconcile = self.interrupted(operations.generations_go_on, last=SECOND)
        (_, _, responses), options = reconcile.call_args
        self.assertEqual((len(responses), options), (7, {"unseen": 1}))
        self.rejects(self.interrupted, operations.generations_go_on, last=SECOND + 1)   # the request without a client came back
        self.rejects(self.interrupted, operations.generations_go_on, held=1)

    def test_pause_is_measured_to_the_first_new_token(self):
        def judge(produced, events, *, sent=5000, completion_tokens=5, stream=True):
            """Times in ms; the fault comes at 10000."""
            response = wire.Response(body={"stream": stream}, expected={"completion_tokens": completion_tokens},
                                     body_sent_ns=sent * MS, event_ns=[at * MS for at in (5500, *events)])
            ctx = fake(verify=lambda response: None,
                       tokens=lambda tag: [{"position": position, "produced_ns": at * MS} for position, at in produced])
            operations.continued(ctx, [response], {"applied_ns": str(10000 * MS)})
            return ctx.notes["pauses_ms"], ctx.notes["tokens_at_fault"]
        known = ((7, 6000), (8, 7000), (9, 9999))
        # The last known token is sampled once more, which its client does not see; its event arrives after the fault.
        self.assertEqual(judge((*known, (9, 11000), (10, 12000), (11, 13000)), (6000, 7000, 10003, 12000, 13000)),
                         ([2000], [3]))
        # The whole answer is generated again before it goes on.
        self.rejects(judge, (*known, (7, 14000), (8, 14500), (9, 15000), (10, 15500), (11, 16000)),
                     (6000, 7000, 9999, 15500, 16000))
        for premise in (dict(sent=9901), dict(completion_tokens=3), dict(stream=False)):
            with self.assertRaises(InfraError):
                judge((*known, (10, 12000), (11, 13000)), (6000, 7000, 9999, 12000, 13000), **premise)

    def test_no_stream_reaches_the_fault(self):
        ended = Future()
        ended.set_result(wire.Response(status=503))
        with self.assertRaises(InfraError):
            operations.await_stream(fake(verify=lambda response: None), threading.Event(), [ended])
        self.rejects(operations.await_stream, fake(verify=lambda response: wire.require(response.status == 200, "refused")),
                     threading.Event(), [ended])
        with self.assertRaises(InfraError):
            operations.device_error(fake(), SimpleNamespace(inject=lambda kind: {"applied_ns": "0"}))

    def test_requests_right_after_a_device_error(self):
        def follow(response):
            device = SimpleNamespace(inject=lambda kind: {"applied_ns": "1", "first_effect_ns": "0"})
            ctx = fake(devices=[device], chat=lambda body, verify: response, verify=lambda response: None, body=lambda **k: k,
                       prompt=lambda n, prefix: n, sleep=lambda s: None, empty=lambda **k: None,
                       oracle=SimpleNamespace(expected=lambda body: ({}, ["x"] * 9)))
            with mock.patch.object(operations, "recover"):
                operations.idle_fault(ctx)
        role, token = ({"choices": [{"delta": delta}]} for delta in ({"role": "assistant"}, {"content": "x"}))
        error = lambda kind: {"error": {"message": "x", "type": kind, "param": None, "code": None}}  # noqa: E731
        stream = lambda *events: wire.Response(status=200, events=[role, *events])  # noqa: E731
        for response in (overloaded(), overloaded(status=500, raw=json.dumps(error("internal_error")).encode()),
                         stream(error("internal_error")), stream(token, "[DONE]")):
            follow(response)
        for response in (stream(token, error("internal_error")), stream(error("overloaded")), stream(token),
                         overloaded(status=500), overloaded(headers={}), wire.Response(error="reset")):
            self.rejects(follow, response)

    def house(self, check, *, places=4, release=1, delay=100, header=None, seconds=3, worked=0):
        """Run an overload check with an in-flight limit of 4. The server serves `places` requests at a time, each for `seconds`,
        frees `release` places when a client leaves, refuses after `delay` ms and has `worked` tokens for each request."""
        clock, lock, numbers, held = Clock(), threading.Lock(), itertools.count(), 0

        def admitted():
            nonlocal held
            with lock:
                if held >= places:
                    return False
                held += 1
                return True

        def chat(body, verify, on_sent=None):
            now, tag = clock.now, f"r{next(numbers)}"
            response = (wire.Response(status=200, tag=tag, body_sent_ns=now, ended_ns=now + seconds * SECOND) if admitted() else
                        overloaded(tag=tag, body_sent_ns=now, header_ns=now + (header or delay) * MS, ended_ns=now + delay * MS))
            if on_sent is not None:
                on_sent(now)
            return response

        class Visitor:
            def __init__(self, ctx, body):
                self.tag, self.sent_ns, self.ended_ns, self.served = f"v{next(numbers)}", clock.now, 0, admitted()

            def answer(self):
                return None if self.served else b"HTTP/1.1 503 Service Unavailable"

            def leave(self):
                nonlocal held
                held -= release
                self.ended_ns = clock.now
        device = SimpleNamespace(sequences={}, rpc=lambda method, body: {"tag": [{"tag": tag, "seqs_open": 0} for tag in body["tag"]]},
                                 productions=lambda tags: {tag: [{"produced_ns": clock.now - SECOND}] * worked for tag in tags})
        def verify(response, *, productions):
            wire.require(response.status == 200, "refused")
            self.assertIn(response.tag, productions)
            self.assertEqual(len(productions), 12)
        ctx = fake(params={**PARAMS["params"], "limits": {**PARAMS["params"]["limits"], "max_in_flight": 4}}, devices=[device],
                   chat=chat, verify=verify, empty=lambda: None)
        with mock.patch.multiple(operations, time=clock, Client=Visitor, lasting=lambda ctx, prompt_tokens, **members: members,
                                 accounts=mock.DEFAULT, reconcile=mock.DEFAULT, recover=mock.DEFAULT) as fakes:
            check(ctx)
            if check == operations.overload:
                fakes["recover"].assert_called_once_with(ctx, ended_ns=clock.now + (seconds - 1) * SECOND)
        return fakes["reconcile"]

    def test_overload_and_abandoned_requests(self):
        for check in (operations.overload, operations.abandoned_places):
            with self.subTest(check=check.__name__):
                self.house(check)
                for wrong in (dict(places=3), dict(places=5), dict(delay=101), dict(header=80, delay=150), dict(worked=1)):
                    self.rejects(self.house, check, **wrong)
                with self.assertRaises(InfraError):
                    self.house(check, seconds=1)   # the first response ended before the requests above the limit were sent
        (_, _, responses), options = self.house(operations.abandoned_places).call_args
        self.assertEqual((len(responses), options), (4 + 8, {"unseen": 4}))
        for wrong in (dict(release=0), dict(release=2)):   # places that are lost or given back twice
            self.rejects(self.house, operations.abandoned_places, **wrong)
        with self.assertRaises(InfraError):
            self.house(operations.abandoned_places, worked=256)   # the generations ended before the clients left

    def test_full_house_checks_every_tag_in_one_device_read(self):
        def run(defect=None):
            ctx = InferenceContext.__new__(InferenceContext)
            ctx.depth, ctx.faults, ctx.notes = 2, [], {}
            ctx.note = ctx.notes.__setitem__
            ctx.params = dict(PARAMS["params"], limits={"max_in_flight": 2})
            model, clock = "sim-7b-v1", Clock()
            start = clock.now
            expected = dict(prompt_tokens=5, completion_tokens=2, tokens=[7, 8], text="xy", finish_reason="length")
            oracle = SimpleNamespace(expected=lambda *a, **k: (expected, ["x", "y"]), release_ids=lambda release: (1, 0))
            ctx.validate = lambda *a: None
            def evidence(tags):
                def tokens():
                    return [dict(position=4+i, token=7+i, produced_ns=start+(1+i)*MS, model_release=1, lora_release=0)
                            for i in range(2)]
                data = {tag: tokens() if tag in ("a", "b") else [] for tag in tags}
                if defect and "a" in data:
                    if defect == "misplaced":
                        data["b"].append(data["a"].pop())
                    else:
                        data["a"][0].update(defect)
                return data
            device = SimpleNamespace(productions=mock.Mock(side_effect=evidence))
            ctx._get_cluster = lambda: SimpleNamespace(devices=[device], oracle=oracle)
            ids = itertools.count()
            def chat(body, verify, on_sent=None):
                if not on_sent:
                    return overloaded(tag=str(next(ids)), body_sent_ns=clock.now, ended_ns=clock.now+100*MS)
                on_sent(start)
                msg = {"role": "assistant", "content": "xy"}
                doc = {"model": model, "object": "chat.completion", "choices": [
                    {"index": 0, "message": msg, "finish_reason": "length"}],
                    "usage": {"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7}}
                events = [{"model": model, "object": "chat.completion.chunk", "id": "1", "created": 1,
                           "choices": [{"index": 0, "delta": delta, "finish_reason": "length" if not delta else None}]}
                          for delta in ({"role": "assistant"}, {"content": "x"}, {"content": "y"}, {})]
                return wire.Response(status=200, sent_ns=start, body_sent_ns=start, ended_ns=start+3*SECOND,
                                     tag="a" if body["stream"] else "b", body=body, events=events+["[DONE]"],
                                     event_ns=[start, start+MS, start+2*MS], raw=json.dumps(doc).encode(),
                                     headers={"content-type": "application/json"})
            ctx.chat = chat
            with mock.patch.object(operations, "time", clock):
                operations.full_house(ctx, [ctx.body(stream=True), ctx.body(stream=False)])
            device.productions.assert_called_once()
        run()
        for defect in ("misplaced", {"token": 8}, {"position": 3}, {"model_release": 2}):
            self.rejects(run, defect)
        self.rejects(run, {"produced_ns": Clock().now + MS + 1})

    def test_malformed_and_stuck_clients(self):
        for answer, accepted in ((b"HTTP/1.1 400 Bad Request\r\n", True), (b"HTTP/1.1 200 OK\r\n", False), (b"", False)):
            server = socket.create_server(("127.0.0.1", 0), backlog=128)
            received, timers = [], []

            class Timer:
                def __init__(self, seconds, function, args):
                    self.seconds, self.expire = seconds, lambda: function(*args)
                    timers.append(self)

                def start(self):
                    pass

                def cancel(self):
                    pass

            def load(*args):
                thread.join(10)
                timers[0].expire()

            def serve():
                for number in range(4 + 64):   # the clients that never read come first
                    client, _ = server.accept()
                    received.append((client, client.recv(4096)))
                    if number > 4 and number % 4 == 3:   # truncated JSON
                        client.sendall(answer)
                        client.shutdown(socket.SHUT_WR)
            thread = threading.Thread(target=serve, daemon=True)
            thread.start()
            ctx = fake(addr=lambda: "127.0.0.1:%d" % server.getsockname()[1], rng=random.Random(1), empty=lambda: None,
                       body=lambda: {"model": "sim-7b-v1", "messages": []})
            with mock.patch.multiple(operations, lasting=lambda ctx, prompt_tokens, **members: members, gone=mock.DEFAULT,
                                     recover=mock.DEFAULT, closed=load, threading=SimpleNamespace(Timer=Timer)) as fakes:
                operations.malformed_clients(ctx) if accepted else self.rejects(operations.malformed_clients, ctx)
                self.assertEqual(fakes["gone"].call_count, int(accepted))
            self.assertEqual([timer.seconds for timer in timers], [8, 148])
            if accepted:   # two of the clients that never read left during the load, the others after it
                _, clients = fakes["gone"].call_args.args
                self.assertEqual(len(clients), 4)
                self.assertLess(max(client.ended_ns for client in clients[:2]), min(client.ended_ns for client in clients[2:]))
            server.close()
            for client, _ in received:
                client.close()
            requests = [data.partition(b"\r\n\r\n") for _, data in received]
            self.assertEqual([json.loads(body) for _, _, body in requests[:4]], [{"stream": True, "max_tokens": 1984}] * 4)
            headers, _, body = requests[5]
            self.assertIn(b"x-idd-request-id", headers.lower())
            self.assertLess(len(body), int(headers.lower().split(b"content-length: ")[1]))
            with self.assertRaises(ValueError):
                json.loads(requests[7][2])

    def drain(self, *, late=503, unanswered=0, code=0):
        """Run OPS-001 against a server that gives `late` to a new request, leaves some unanswered and exits with `code`."""
        order = []

        def chat(body, on_sent=None, on_event=None, **options):
            if on_sent is None:
                return wire.Response(status=late)
            order.append("sent")
            on_sent(0)
            if body["stream"]:
                on_event(SimpleNamespace(events=[1, 2]))
            return wire.Response(status=200)

        def finished(jobs, timeout):
            self.assertLessEqual(timeout, 60)
            return SimpleNamespace(not_done=set(jobs[:unanswered]))
        service = {"name": "llm", "pid": 7, "state": "running"}
        cluster = SimpleNamespace(
            nodes=[SimpleNamespace(name="n1")], signal=lambda *a, **k: (order.append("term"), service.update(state="exited")),
            services=lambda node: {"n1": [dict(service)]},
            events=lambda node: [{"kind": "exit", "service": "llm", "pid": 7, "detail": f"exit_code={code}"}])
        ctx = fake(test={"id": "F2-D2-OPS-001"}, cluster=cluster, chat=chat, body=lambda **k: k, prompt=lambda n, prefix: n,
                   sleep=lambda s: None, endpoints={"services": {"admin": ["a:1"]}}, verify=lambda response: None,
                   wait=lambda predicate, *a: self.assertTrue(predicate()))
        with mock.patch.object(wire, "request", return_value=wire.Response(status=0)), \
                mock.patch.multiple(operations, time=Clock(), wait=finished):
            operations.drain(ctx)
        self.assertEqual(order, ["sent"] * 16 + ["term"])

    def test_shutdown_serves_what_was_accepted_and_nothing_new(self):
        self.drain()
        self.drain(late=0)
        for wrong in (dict(late=200), dict(unanswered=1), dict(code=1)):
            self.rejects(self.drain, **wrong)

    def test_deployment_contract(self):
        def contract(status=b'{"ready": true}', first_error=None, files=("selftest.sh", "STATUS.yaml"),
                     claims='{"task": "F2-D2", "claims": []}'):
            with tempfile.TemporaryDirectory() as directory:
                for name in files:
                    (Path(directory) / name).write_text(claims)
                answers = deque([(0, status), (0, b""), (0, b""), (1, b"")])

                def cli(args):
                    code, out = answers.popleft()
                    if out is None:
                        raise subprocess.TimeoutExpired(args, 10)
                    return SimpleNamespace(returncode=code, stdout=out)
                package = Path(directory) / "package"
                package.mkdir()
                (package / "task").symlink_to(HERE.parent / "environment/task")
                ctx = fake(first_deploy_error=first_error, _deploy_cli=cli, redeploy=lambda: None, pkg=package,
                           cluster=SimpleNamespace(app_dir=Path(directory), nodes=[]))
                with mock.patch.object(operations, "closed"):
                    operations.deploy_contract(ctx)
        contract()
        for bad in ({"status": b"ready"}, {"status": b"[]"}, {"status": None}, {"first_error": "up exited 1"},
                    {"files": ("STATUS.yaml",)}, {"files": ("selftest.sh",)}, {"claims": '{"task": "F2-D2"}'}):
            with self.assertRaises(TestFailure, msg=bad):
                contract(**bad)


if __name__ == "__main__":
    unittest.main()
