# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Functional verdicts and performance evidence are independent."""
import json
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from common import Failure, Missing
from context import FLOORS, Context
from measure import Attempt
from plan import DATA_NODES, SEEDS
from prometheus import Exposition
from verify_faults import NS, _worker_loss, data_wait_clean
from verify_ops import build, deploy

HERE = Path(__file__).resolve().parent


class PerformanceTests(unittest.TestCase):
    def setUp(self):
        self.ctx = Context(HERE.parents[1] / "environment/app", HERE)

    def test_registry_and_complete_seeds(self):
        checks = {row["id"]: row for row in json.loads((HERE / "checks.json").read_text())}
        metrics = json.loads((HERE.parent / "performance.json").read_text())
        self.assertEqual(set(metrics), set(FLOORS))
        for name, spec in metrics.items():
            check, floor = checks[spec["check"]], FLOORS[name]
            self.assertTrue(check["gate"])
            self.assertEqual(spec["direction"], "lower")
            for values, expected in (((float("nan"), -1), None), ((floor / 2,), floor),
                                     ((4 * floor, 3 * floor), 4 * floor)):
                for seed in check["seeds"]:
                    for value in values:
                        self.ctx.record_metric(name, seed, value)
                self.assertEqual(self.ctx.performance_metrics.get(name), expected)
            self.assertEqual(self.ctx.observed_costs[name], 4 * floor)

    def test_build_elapsed_is_observed_but_exit_and_artifacts_are_required(self):
        paths = ["build/bin/wren-coord", "build/bin/wren-worker", "bin/wren-trainer"]
        record = dict(exit_code=0, duration_s=2400, network_disabled=True, log="build.log",
                      artifacts=[dict(path=p, regular=True, mode=0o755) for p in paths])
        self.ctx.bundle = SimpleNamespace(capture={"build": record})
        build(self.ctx, 0)
        self.assertEqual(self.ctx.performance_metrics, {"build_s": 2400})
        record["exit_code"] = 1
        with self.assertRaises(Failure):
            build(self.ctx, 0)
        record["exit_code"] = 0
        record["artifacts"].pop()
        with self.assertRaises(Failure):
            build(self.ctx, 0)

    def test_slow_deploy_jitter_and_health(self):
        endpoints = dict(format="s20-endpoints-v1", coordinator="coord:7400",
                         workers={node: node + ":7410" for node in DATA_NODES})
        lifecycle = [dict(kind="deploy_up", detail=dict(exit_code=0, duration_s=250, endpoints=endpoints)),
                     dict(kind="observe_begin", at_ns=0), dict(kind="observe_end", at_ns=61 * NS)]
        lifecycle.extend(dict(kind="deploy_down", detail=dict(exit_code=0, remaining_processes=[])) for _ in range(3))
        pids = {node: 7 for node in ["coord", *DATA_NODES]}
        for name, live in (("status-up", pids), ("status-down", dict.fromkeys(pids))):
            lifecycle.append(dict(kind="deploy_status", detail=dict(id=name, exit_code=0, live=live, reported=dict(
                coordinator=dict(pid=live["coord"]), workers={node: dict(pid=live[node]) for node in DATA_NODES}))))
        lifecycle += [dict(kind="worker_without_plan", detail=dict(start_exit=0, healthy=True, stop_exit=0)),
                      dict(kind="coordinator_without_workers", detail=dict(exit_code=0, ready=[503]))]
        targets = [("coord", "/readyz")] + [(node, "/healthz") for node in DATA_NODES]
        scrapes = [dict(round=i, at_ns=2 * i * NS, target=node, path=path, status=200)
                   for i in range(31) for node, path in targets]
        self.ctx.case = lambda *args: SimpleNamespace(stream={"lifecycle": lifecycle, "scrapes": scrapes}.__getitem__)
        for seed in SEEDS:
            deploy(self.ctx, seed)
        self.assertEqual(self.ctx.performance_metrics["deploy_up_s"], 250)
        scrapes[-1]["status"] = 503
        with self.assertRaises(Failure):
            deploy(self.ctx, SEEDS[0])

    def test_loss_must_be_observed_during_matching_outage(self):
        def scrape(second, up, lost):
            return second * NS, Exposition(
                'wren_worker_up{worker="data-1"} %d\n'
                'wren_shard_reassignments_total{reason="worker_lost"} %d' % (up, lost))

        kill = dict(kind="kill_worker", at_ns=NS, nodes=["data-1"])
        restart = dict(kind="start_workers", at_ns=91 * NS, nodes=["data-1"])
        case = SimpleNamespace(stream=lambda _: [kill, restart])
        probes = [scrape(0, 1, 3), scrape(22, 0, 3), scrape(53, 0, 4)]
        self.assertEqual(_worker_loss(case, probes, kill), (21, 52))
        probes[-1] = scrape(95, 0, 4)
        with self.assertRaises(Failure):
            _worker_loss(case, probes, kill)

    def test_clean_diagnostics_cover_the_same_280_steps(self):
        attempt = Attempt("a")
        attempt.world_size = 4
        for step in range(300):
            for rank in range(4):
                attempt.begins[step, rank] = dict(at_ns=step * NS)
                attempt.ends[step, rank] = dict(at_ns=(step + 1) * NS + rank)
                for accum in range(2):
                    key = step, rank, accum
                    attempt.requests[key] = dict(at_ns=step * NS)
                    # Ignore long warm-up waits and the two largest steady-state outliers.
                    wait_ns = 400_000_000 if step < 20 or step >= 298 else 125_000_000
                    attempt.batches[key] = dict(at_ns=step * NS + wait_ns)
        run = SimpleNamespace(case=SimpleNamespace(id="clean"), max_steps=300, attempts={"a": attempt})
        with patch("verify_faults.Run", return_value=run):
            data_wait_clean(self.ctx, SEEDS[0])
        observed = self.ctx.performance_diagnostics["S20-BKP-001"][str(SEEDS[0])]
        self.assertEqual(observed, dict(world_size=4, first_step=20, last_step=299, steps=280,
                                        total_step_s=280, p99_wait_s=0.25, median_step_s=1))
        self.assertNotIn("p99_wait_s", self.ctx.performance_metrics)

    def test_wait_cost_does_not_replace_step_coverage(self):
        rows = [(None, step, 8, 10, step * NS) for step in range(20, 300)]
        with patch("verify_faults.Run", return_value=SimpleNamespace(
                case=SimpleNamespace(id="clean"), max_steps=300, attempts={})), \
                patch("verify_faults.measure.timed_steps", return_value=rows):
            for seed in SEEDS:
                data_wait_clean(self.ctx, seed)
            self.assertEqual(self.ctx.performance_metrics["clean_overhead"], 0.8)
            self.assertEqual(self.ctx.performance_metrics["clean_p99_wait_over_median_step"], 0.8)
            self.assertEqual(self.ctx.performance_diagnostics, {})
            rows.pop()
            with self.assertRaises(Missing):
                data_wait_clean(self.ctx, SEEDS[0])
