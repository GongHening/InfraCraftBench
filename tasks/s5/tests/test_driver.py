from concurrent.futures import ThreadPoolExecutor
import io
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

if __package__:
    from . import driver
else:
    import driver
with patch.object(sys, "path", [str(driver.GRADING), *sys.path]):
    import grader


class FixtureTopologyTest(unittest.TestCase):
    def test_already_stopped_container_is_not_a_verified_kill(self):
        def failed_kill(argv, *, check, **kwargs):
            result = subprocess.CompletedProcess(argv, 1)
            if check:
                result.check_returncode()
            return result

        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = driver.Fixture(root / "trial", "meta-failover", 52711, root / "app", root / "grading")
            fixture.nodes = {"meta-a": {}}
            fixture.started.add("meta-a")
            driver.write_json(fixture.fabric / "controls.json", {"offline": []})
            request = fixture.private / "control-001.request"
            driver.write_json(request, {"kind": "kill", "target": "meta-a"})
            with patch.object(subprocess, "run", side_effect=failed_kill), patch.object(driver, "output", return_value="false"):
                with self.assertRaises(subprocess.CalledProcessError):
                    fixture.request(request)
            self.assertIn("meta-a", fixture.started)
            self.assertFalse((fixture.path / "docker.jsonl").exists())
            self.assertFalse(request.with_suffix(".reply").exists())

    def test_native_coverage_roles_are_not_cluster_nodes(self):
        expected = {"meta-a": ("meta", "r1"), "meta-b": ("meta", "r2"), "w1": ("witness", "r3")}
        expected.update({f"c{i:02d}": ("chunk", f"r{(i - 1) // 4 + 1}") for i in range(1, 13)})
        self.assertEqual(set(driver.PROFILE["roles"]) - expected.keys(), {"native-checks", "native-participant"})
        addresses = {name: f"172.21.{rack[1:]}.{i + 2}" for i, (name, (_, rack)) in enumerate(expected.items())}

        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = driver.Fixture(root / "trial", "rack-partition", 52711, root / "app", root / "grading")
            launches = {}

            def output(*args):
                if args[0] == "run":
                    role = args[-1]
                    launches[role] = args[args.index("--network") + 1]
                if args[0] == "inspect":
                    role = args[-1].removeprefix(fixture.name + "-")
                    return addresses[role]
                return args[-1]

            def docker(*args, **kwargs):
                if args[0] == "start" and args[1] == fixture.relay:
                    (fixture.fabric / "relay-ready").touch()

            with patch.object(driver, "output", side_effect=output), patch.object(driver, "docker", side_effect=docker):
                fixture.start()

            inventory = json.loads((fixture.path / "inventory.json").read_text())["nodes"]
            relay = json.loads((fixture.fabric / "fabric.json").read_text())
            self.assertEqual(set(fixture.networks), {"r1", "r2", "r3", "core"})
            self.assertEqual({row["id"]: (row["role"], row["rack"]) for row in inventory}, expected)
            self.assertEqual(launches, {name: fixture.networks[rack] for name, (_, rack) in expected.items()})
            self.assertEqual(relay.keys(), expected.keys())
            inventory_by_role = {row["id"]: row for row in inventory}
            for i, (name, (kind, rack)) in enumerate(expected.items()):
                port = 7500 + 2*i
                self.assertEqual(inventory_by_role[name]["url"], f"http://relay:{port}")
                row = {"rack": rack, "port": port, "backend_ip": addresses[name]}
                if kind == "chunk":
                    row["peer"] = port + 1
                    self.assertEqual(inventory_by_role[name]["peer_url"], f"http://relay:{port + 1}")
                self.assertEqual(relay[name], row)
            self.assertEqual({row["id"]: row["features"] for row in inventory if "features" in row},
                             {"meta-a": {"ec_migrate": False}, "meta-b": {"ec_migrate": True}})
            self.assertTrue(all((fixture.state / name / ".start").is_file() for name in expected))


class VerdictTest(unittest.TestCase):
    def test_every_check_is_run_by_exactly_one_suite(self):
        self.assertEqual({row["id"]: row["gate"] for row in driver.PROFILE["checks"]},
                         {ident: row["gate"] for ident, row in driver.DEFS.items()})
        self.assertEqual(driver.NATIVE, {"S5-BLD-001", *grader.SDK_CHECKS, *grader.LOCAL_ORDER})
        for ident in driver.DEFS.keys() - driver.NATIVE:
            self.assertLessEqual(set(driver.DEFS[ident]["plans"]), set(driver.PLANS))

    def test_one_lost_trial_costs_only_its_checks(self):
        native = {ident: {"id": ident, "status": "PASS"} for ident in driver.NATIVE}
        passed = {row["id"]: {"status": "PASS"} for row in driver.PROFILE["checks"]}
        trials = {f"{plan}/{seed}": passed for plan in driver.PLANS for seed in driver.PROFILE["seeds"]}
        self.assertEqual(driver.conclude(driver.judge(native, trials)),
                         ({"status": "PASS", "complete": True, "score_valid": True, "success": True}, 0))
        lost = driver.judge(native, {**trials, "replica-aba/52711": {"error": "no relay"}})
        self.assertEqual([row["id"] for row in lost if row["status"] != "PASS"], ["S5-RBK-003"])
        self.assertEqual(driver.conclude(lost)[1], 2)
        failed = driver.judge(native, {}, "build.sh exited 1")
        self.assertEqual({row["status"] for row in failed if row["id"] in driver.NATIVE}, {"PASS"})
        self.assertEqual({row["status"] for row in failed if row["id"] not in driver.NATIVE}, {"FAIL"})
        conclusion, code = driver.conclude(failed)
        self.assertEqual((conclusion["status"], conclusion["success"], code), ("FAIL", False, 1))
        self.assertTrue(all(row["detail"] for row in driver.judge({}, {})))

    def test_trial_is_set_up_again_only_before_submitted_code_runs(self):
        for released, runs in ((False, 2), (True, 1)):
            calls = []

            def run(fixture):
                calls.append(fixture)
                (fixture.private / "verdicts.json").write_text('{"S5-SLO-001": {"status": "PASS"}}')
                fixture.released = released
                raise RuntimeError("collector lost")

            with TemporaryDirectory() as temporary, patch.object(driver.Fixture, "run", run), \
                    patch.object(driver.Fixture, "close"):
                result = driver.trial(Path(temporary), "slow-disk", 52711, None, None)
            self.assertEqual(len(calls), runs)
            self.assertEqual(result, {"S5-SLO-001": {"status": "PASS"}, "error": "RuntimeError: collector lost"})

    def test_failed_build_or_native_container_is_isolated(self):
        with TemporaryDirectory() as temporary, ThreadPoolExecutor(1) as pool:
            root = Path(temporary)
            with patch.object(driver, "build", side_effect=OSError("special file")):
                self.assertEqual(driver.trials(pool, root, root, root), ({}, "no build: special file"))
            suite = root / "suite"
            (suite / "native").mkdir(parents=True)
            row = {"id": "S5-BLD-001", "status": "PASS"}
            (suite / "native/partial-results.json").write_text(json.dumps([row]))
            grading = root / "grading"
            grading.mkdir()
            with patch.dict(sys.modules, cb_sandbox=unittest.mock.Mock()), \
                    patch.object(driver, "run_native", side_effect=RuntimeError("container died")):
                self.assertEqual(driver.native(suite, root, grading), {"S5-BLD-001": row})

    def test_unfit_host_leaves_no_result(self):
        missing = subprocess.CompletedProcess([], 1, stdout="")
        with TemporaryDirectory() as temporary, patch.object(driver, "docker", return_value=missing), \
                patch.object(sys, "argv", ["driver.py", "--repo", temporary, "--out", temporary + "/out"]), \
                patch.object(sys, "path", [*sys.path]), patch.object(sys, "stdout", io.StringIO()) as printed:
            self.assertEqual(driver.main(), 3)
            self.assertFalse((Path(temporary) / "out/result.json").exists())
        self.assertIn("cannot be graded here", printed.getvalue())


if __name__ == "__main__":
    unittest.main()
