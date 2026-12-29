"""run ends with exit code 3 while it only checked the host, and with a complete result.json afterwards."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

HERE = Path(__file__).resolve().parent
STUBS = {
    "bin/sudo": 'shift; exec "$@"',
    "bin/df": "echo Avail; echo 99999999999",
    "bin/go": 'while [ "$1" != -o ]; do shift; done; echo proxy > "$2"; mkdir -p "$GOCACHE"',
    "bin/docker": 'case "$1" in run) stat -c %d:%i /usr ;; image) echo sha256:0 ;; esac',
    # The interpreter of the frozen runtime only runs the native grader here.
    "runtime/venv/bin/python": 'while [ "$1" != --out ]; do shift; done; [ -z "$NATIVE" ] && exit 9\n'
                               'mkdir "$2"; cp "$NATIVE" "$2/result.json"; exit 1',
}


class RunTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.tests, self.out = self.root / "task/tests", self.root / "out"
        for name in ("grading", "locks", "sharedproxy", "python/multinode"):
            (self.tests / name).mkdir(parents=True)
        for name in ("scratch", "corpus", "submission"):
            (self.root / name).mkdir()
        for name in ("run", "result.py", "profile.json"):
            shutil.copy(HERE / name, self.tests / name)
        for name, body in STUBS.items():
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("#!/bin/sh\n" + body + "\n")
            path.chmod(0o755)
        (self.tests / "python/multinode/multinode_preflight.py").write_text(
            "import os, sys\nprint('RuntimeError: no tracefs')\nsys.exit(int(os.environ['PREFLIGHT']))\n")
        (self.root / "runtime/runtime-lock.json").write_text("{}")
        (self.tests / "locks/runtime-lock.json").write_text("{}")
        (self.tests / "grading/evaluator-lock.json").write_text("{}")
        digest = hashlib.sha256(b"{}").hexdigest()
        (self.tests / "inputs.SHA256").write_text(
            f"{digest}  grading/evaluator-lock.json\n{digest}  locks/runtime-lock.json\n")
        cpu = str(min(os.sched_getaffinity(0)))
        self.environment = {
            "PATH": f"{self.root}/bin:/usr/bin:/bin", "CB_DOCKER": "docker", "CB_F3_D3_IMAGE": "image",
            "CB_F3_RUNTIME": f"{self.root}/runtime", "CB_F3_D3_CORPUS": f"{self.root}/corpus",
            "CB_F3_D3_SCRATCH": f"{self.root}/scratch", "CB_F3_D3_CPUSET": cpu, "CB_F3_D3_CASE_CPUSETS": cpu,
            "CB_F3_D3_EVALUATOR_CPUSET": cpu, "PREFLIGHT": "0", "NATIVE": ""}

    def grade(self, **changes):
        done = subprocess.run([str(self.tests / "run"), "--repo", str(self.root), "--out", str(self.out),
                               "--submission", str(self.root / "submission")], text=True, stdout=subprocess.PIPE,
                              stderr=subprocess.STDOUT, env={**self.environment, **changes}, timeout=60)
        return done.returncode, done.stdout.strip().splitlines()[-1]

    def test_unfit_host_gets_exit_code_3_and_no_result(self):
        for changes, reason in (({"CB_F3_D3_IMAGE": ""}, "CB_F3_D3_IMAGE is not set"),
                                ({"CB_F3_D3_SCRATCH": str(self.root / "absent")}, "40 GiB"),
                                ({"CB_F3_D3_CORPUS": str(self.root / "absent")}, "corpus is missing"),
                                ({"PREFLIGHT": "1"}, "no tracefs")):
            with self.subTest(reason=reason):
                code, last = self.grade(**changes)
                self.assertEqual(code, 3)
                self.assertIn("F3-D3 cannot be graded on this host: ", last)
                self.assertIn(reason, last)
                self.assertFalse((self.out / "result.json").exists())
                self.assertEqual(list((self.root / "scratch").iterdir()), [])
                shutil.rmtree(self.out)

    def test_diagnostic_adapter_uses_one_pool_and_skips_scoring(self):
        runtime = self.root / "runtime/venv/bin/python"
        runtime.write_text(
            '#!/bin/sh\nset -eu\n'
            '[ "$CB_F3_D3_CASE_CPUSETS" = "0,1,2,3,4,5" ]\n'
            '[ "$CB_F3_D3_CPUSET" = "$CB_F3_D3_CASE_CPUSETS" ]\n'
            'case "$*" in *--throughput-trial) ;; *) exit 9 ;; esac\n'
            'while [ "$1" != --out ]; do shift; done\n'
            'mkdir "$2"; echo true > "$2/throughput.json"\n')
        cmd = [self.tests / "run", "--repo", self.root, "--out", self.out,
               "--submission", self.root / "submission", "--throughput-trial", "0,1,2,3,4,5"]
        done = subprocess.run(cmd, text=True, capture_output=True, env=self.environment, timeout=60)
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertTrue(json.loads((self.out / "throughput.json").read_text()))
        self.assertFalse((self.out / "result.json").exists())

    def test_native_grader_without_a_result_still_reports_every_check(self):
        code, _ = self.grade()
        result = json.loads((self.out / "result.json").read_text())
        self.assertEqual((code, result["status"]), (2, "INCONCLUSIVE"))
        self.assertEqual(len(result["checks"]), 20)
        self.assertIn("f3-d3-evidence/run.log", result["evidence"])

    def test_native_failure_is_the_result(self):
        checks = json.loads((HERE / "profile.json").read_text())["checks"]
        native = self.root / "native.json"
        native.write_text(json.dumps({"infrastructure": [], "checks": [
            {**row, "status": "FAIL", "detail": "submission symlink not allowed: x"} for row in checks]}))
        code, _ = self.grade(NATIVE=str(native))
        result = json.loads((self.out / "result.json").read_text())
        self.assertEqual((code, result["status"], result["success"]), (1, "FAIL", False))
        self.assertNotIn("errors", result)


if __name__ == "__main__":
    unittest.main()
