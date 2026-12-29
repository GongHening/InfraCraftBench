"""F3-D3 no-fault throughput is checked per world size, in serial time windows."""
from copy import deepcopy
from pathlib import Path
import runpy
import sys
import unittest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[2] / "grader"))
try:
    import f3_throughput as trial
finally:
    sys.path.pop(0)

request = runpy.run_path(str(HERE / "grading/plan.py"))["request"]
SECOND = 10**9


def example(plan, start=SECOND, seconds=2):
    job = plan["job"]
    world, steps = job["world_size"], job["max_steps"]
    case = dict(id=plan["id"], kind="single", config=deepcopy(job), job_id="j", outcome="collected",
                faults=[], recoveries=[], attempts=[dict(attempt_id="a", rank=r, restore_step=None) for r in range(world)],
                commits=[dict(step=i, durable_ns=start + 1000 + i) for i in [*range(9, steps, 10), steps - 1]],
                final=dict(durable_ns=start + 2000),
                status_history=[dict(at_ns=start - 1, value=dict(job_id="j", state="RUNNING")),
                                dict(at_ns=start + seconds * SECOND, live_worker_pids=[],
                                     value=dict(job_id="j", state="SUCCEEDED", current_step=steps - 1))])
    audit = []
    for rank in range(world):
        # The last rank starts first. A rank-0 clock or a sum of rank rates would be wrong.
        def emit(event, at, **payload):
            record = dict(attempt_id="a", job_id="j", W=world, rank=rank, resumed_from_step=None,
                          skip_ranges=[], event=event, **payload)
            audit.append(dict(record=record, at_ns=start + at + world - rank - 1))
        emit("process_start", -1)
        for step in range(steps):
            emit("step_begin", step * 10, step=step)
            emit("step_end", step * 10 + 5, step=step)
        emit("process_end", 2010, next_step=steps)
    return case, sorted(audit, key=lambda r: r["at_ns"])


def side(origin, seconds):
    measurements = [trial.measure(plan, *example(plan, origin + i * 5 * SECOND, seconds))
                    for i, plan in enumerate(trial.single_cases(request()))]
    return dict(task="F3-D3", diagnostic_only=True, format=trial.FORMAT, runtime_sha256="runtime",
                measurements=measurements)


class DistributedDiagnostics(unittest.TestCase):
    def test_original_schedule_and_global_batch_once_per_update(self):
        self.assertEqual(len(request()["cases"]), 13)
        ref, sub = side(SECOND, 2), side(20 * SECOND, 4)
        self.assertEqual(ref["measurements"][-1]["first_step_ns"], 11 * SECOND)
        rows = trial.pair("F3-D3", ref, sub)
        self.assertEqual([(row["world_size"], row["samples"]) for row in rows], [(1, 1312), (2, 1312), (4, 1952)])
        self.assertEqual([row["submission_over_reference"] for row in rows], [0.5] * 3)

    def test_no_partial_cohort_or_stale_attempt(self):
        plan = trial.single_cases(request())[-1]
        for field, value in (("rank", 4), ("attempt_id", "stale"), ("W", 2), ("resumed_from_step", 9)):
            case, rows = example(plan)
            rows[12]["record"][field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                trial.measure(plan, case, rows)

    def test_no_overlap_cross_world_or_stale_measurements(self):
        ref = side(SECOND, 2)
        with self.assertRaises(ValueError):
            trial.pair("F3-D3", ref, side(SECOND, 2))
        for edit in (lambda s: s.update(runtime_sha256="different"),
                     lambda s: s["measurements"].reverse(),
                     lambda s: s["measurements"][0].update(samples=32),
                     lambda s: s["measurements"][1].update(job_sha256="other"),
                     lambda s: s["measurements"][2].update(samples_per_second=float("inf")),
                     lambda s: s["measurements"].pop()):
            sub = side(20 * SECOND, 4)
            edit(sub)
            with self.subTest(edit=edit), self.assertRaises(ValueError):
                trial.pair("F3-D3", ref, sub)


if __name__ == "__main__":
    unittest.main()
