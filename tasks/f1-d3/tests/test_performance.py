"""The paired workload includes the actual backing filesystem."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import result

TESTS = Path(__file__).resolve().parent


class AdapterTest(unittest.TestCase):
    def export(self, backend=None, plan=None, missing=False):
        profile = TESTS / "profile.json"
        config = json.loads(profile.read_text())
        owner = config["task"] + "-B-SLO-001"
        seed = config["seeds"][0]
        note = {"performance_metrics": {"a_get_p99_ns": 100, "a_put_p99_ns": 20,
                                        "idle_put_p99_ns": 1, "unexpected": 0},
                "performance_workload": plan or {"rate": 12000, "window": 600}}
        rows = [{"id": owner, "status": "PASS", "notes": [note],
                 "observed_runs": [{"case": owner + "/run-1", "seed": seed, "status": "PASS"}],
                 "missing_seeds": [seed] if missing else []},
                {"id": config["task"] + "-B-SLO-003", "status": "FAIL", "notes": [note]}]
        with TemporaryDirectory() as directory:
            out = Path(directory)
            (out / "native").mkdir()
            (out / "native/tests.json").write_text(json.dumps(rows))
            if backend:
                (out / "volume-backend.txt").write_text(backend + "\n")
            self.assertEqual(result.main(profile, out), 1)
            return json.loads((out / "result.json").read_text())

    def test_d3_digest_binds_the_actual_volume_backend(self):
        tmp = self.export("tmpfs")
        ext = self.export("ext2/ext3")
        self.assertEqual(self.export()["performance_metrics"], {})
        self.assertEqual(set(tmp["performance_workloads"]), {"F1-D3-B-SLO-001"})
        self.assertNotEqual(tmp["performance_workloads"], ext["performance_workloads"])
