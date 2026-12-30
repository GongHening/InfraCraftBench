# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Exercise scheduling and error propagation without Docker, Torch or a dataset."""
import os
from pathlib import Path
import sys
from threading import Barrier, get_ident
from types import SimpleNamespace as Row
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import context
from model import Incomplete, InfraError, Violation
import replay


class ParallelReplay(unittest.TestCase):
    def setUp(self):
        self.main = get_ident()
        self.cases = {}
        opts = Row(python=replay.TRUSTED_LAUNCHER, driver=replay.TRUSTED_DRIVER,
                   dataset=Path("dataset"), runtime_lock=Path("lock"))
        self.ctx = context.Context(Path("submission"), Path("out"), opts, None)
        self.ctx.evidence = Row(case=self.case)
        self.ctx.view = self.view
        env = patch.dict(os.environ, CB_SINGLE_HOST_RUN="test")
        env.start()
        self.addCleanup(env.stop)
        affinity = patch.object(os, "sched_getaffinity", return_value={2, 5}, create=True)
        self.affinity = affinity.start()
        self.addCleanup(affinity.stop)

    def case(self, family, seed, completed):
        self.assertEqual(get_ident(), self.main)
        if (family, seed) not in self.cases:
            raise Incomplete("missing case")
        return self.cases[family, seed]

    def view(self, case, job):
        self.assertEqual(get_ident(), self.main)
        return case.views[job["job_id"]]

    def add_case(self, family, seed, updates, symbols=("A",)):
        # Different clusters can legitimately choose the same job ID.
        jobs = [{"job_id": "j-" + symbol, "symbol": symbol} for symbol in symbols]

        def schedule():
            self.assertEqual(get_ident(), self.main)
            return [{"update": i, "groups": []} for i in range(updates)]

        views = {job["job_id"]: Row(initial=1, total=updates, spec={"seed": seed}, job_id=job["job_id"], probes=[],
                                    schedule=schedule, extra_groups=lambda: []) for job in jobs}
        self.cases[family, seed] = Row(key=f"{family}:{seed}", view=views["j-A"], views=views, jobs=lambda: jobs)
        return {"family": family, "seed": seed}

    def test_replays_planned_cases_in_parallel_and_reuses_only_their_results(self):
        small = self.add_case("adaptive_a", 13, 10)
        long = self.add_case("clean", 13, 16)
        self.add_case("clean", 29, 16)
        plan = [small, long, small, {"family": "tenancy", "seed": 13}]
        barrier = Barrier(2, timeout=5)
        submitted = []

        class Pool(context.ThreadPoolExecutor):
            def submit(pool, fn, *args):
                submitted.append(args[2])
                return super().submit(fn, *args)

        def run(python, request, directory, dataset, lock):
            self.assertNotEqual(get_ident(), self.main)
            barrier.wait()
            return {"updates": len(request["schedule"])}

        with patch.object(context, "ThreadPoolExecutor", Pool), patch.object(replay, "run", side_effect=run) as calls:
            stats = self.ctx.prefetch_replays(plan)
            self.assertEqual(stats["deferred"], {"tenancy:13": "Incomplete: missing case"})
            self.assertEqual(stats["errors"], {})
            self.assertEqual(stats["completed"], 2)
            self.assertEqual(submitted, [Path("out/replay/clean-13-0"), Path("out/replay/adaptive_a-13-0")])
            for family, total in (("clean", 16), ("adaptive_a", 10)):
                case = self.cases[family, 13]
                self.assertEqual(self.ctx.replay(case, case.view), {"updates": total})
            self.assertEqual(calls.call_count, 2)

    def test_every_job_of_a_case_has_its_own_replay(self):
        planned = self.add_case("tenancy", 29, 4, symbols=("A", "B", "CO1"))
        case = self.cases["tenancy", 29]
        case.views["j-B"].schedule = Mock(side_effect=Violation("no attempt finished"))

        def run(python, request, directory, *args):
            if request["job_id"] == "j-CO1":
                raise InfraError("launcher failed")
            return {"directory": directory}

        with patch.object(replay, "run", side_effect=run) as calls:
            stats = self.ctx.prefetch_replays([planned])
            self.assertEqual((stats["submitted"], stats["completed"]), (2, 1))
            self.assertEqual((set(stats["deferred"]), set(stats["errors"])), ({"tenancy:29:B"}, {"tenancy:29:CO1"}))
            self.assertEqual(self.ctx.replay(case, case.views["j-A"]), {"directory": Path("out/replay/tenancy-29-0")})
            for name, error in (("j-B", Violation), ("j-CO1", InfraError)):
                with self.assertRaises(error):
                    self.ctx.replay(case, case.views[name])
            self.assertEqual(calls.call_count, 2)

    def test_missing_evidence_and_failed_worker_never_become_cache_hits(self):
        plan = [self.add_case("clean", seed, 24) for seed in (13, 29, 71)]
        del self.cases["clean", 29]

        def run(python, request, *args):
            if request["seed"] == 13:
                raise InfraError("launcher failed")
            return {"seed": request["seed"]}

        with patch.object(replay, "run", side_effect=run) as calls:
            stats = self.ctx.prefetch_replays(plan)
            self.assertIn("clean:29", stats["deferred"])
            self.assertIn("clean:13", stats["errors"])
            self.assertEqual(stats["completed"], 1)
            with self.assertRaises(Incomplete):
                self.ctx.case("clean", 29)
            failed = self.cases["clean", 13]
            for _ in range(2):
                with self.assertRaisesRegex(InfraError, "launcher failed"):
                    self.ctx.replay(failed, failed.view)
            good = self.cases["clean", 71]
            self.assertEqual(self.ctx.replay(good, good.view), {"seed": 71})
            self.assertEqual(calls.call_count, 2)

    def test_unavailable_pool_surfaces_as_infrastructure_failure(self):
        plan = [self.add_case("clean", 13, 16)]
        case = self.cases["clean", 13]
        with patch.object(context, "ThreadPoolExecutor", side_effect=RuntimeError("no threads")):
            stats = self.ctx.prefetch_replays(plan)
            self.assertIn("clean:13", stats["errors"])
            with self.assertRaisesRegex(InfraError, "no threads"):
                self.ctx.replay(case, case.view)

    def test_affinity_cap_and_serial_fallback(self):
        driver, launcher = replay.TRUSTED_DRIVER, replay.TRUSTED_LAUNCHER
        self.assertEqual(replay.prefetch_workers(driver, launcher), 2)
        self.affinity.return_value = set(range(128))
        self.assertEqual(replay.prefetch_workers(driver, launcher), replay.MAX_REPLAY_WORKERS)
        self.assertEqual(replay.prefetch_workers(Path("other"), launcher), 1)
        with patch.dict(os.environ, CB_SINGLE_HOST_RUN=""):
            self.assertEqual(replay.prefetch_workers(driver, launcher), 1)
        self.ctx.options.python = Path("external-python")
        plan = [self.add_case("clean", 13, 16)]
        case = self.cases["clean", 13]
        with patch.object(replay, "run", return_value={"serial": True}) as run:
            self.assertEqual(self.ctx.prefetch_replays(plan)["workers"], 1)
            run.assert_not_called()
            self.assertEqual(self.ctx.replay(case, case.view), {"serial": True})
            self.assertEqual(run.call_count, 1)
            self.assertEqual(run.call_args.args[2], Path("out/replay"))


if __name__ == "__main__":
    unittest.main()
