"""The host requirements that are checked before a submission is read."""
import json
from pathlib import Path
import sys
import unittest

TESTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(TESTS))
import preflight

TOPOLOGY = json.loads((TESTS.parent / "environment/app/task/topology.json").read_bytes())
FIT = {"kernel": (5, 19), "cpu_flags": set(preflight.X86_64_V3), "cpus": 16, "memory_bytes": 36 << 30, "inotify": 8192,
       "cgroup_files": {"memory.peak", "cgroup.kill"}, "btf": True, "tracefs": True, "process_connector": True,
       "tools": {"kind", "kubectl", "openssl", "nsenter", "ss"}, "docker_free": 36 << 30, "output_free": 4 << 30}


class Preflight(unittest.TestCase):
    def test_a_host_with_everything_is_accepted(self):
        self.assertEqual(preflight.missing(FIT, TOPOLOGY), [])

    def test_each_lack_is_named(self):
        for change, text in (
                ({"inotify": 128}, "fs.inotify.max_user_instances is 128, at least 8192 needed"),
                ({"kernel": (5, 15)}, "Linux 5.15"), ({"cpu_flags": {"avx"}}, "x86-64-v3"),
                ({"cpus": 8}, "8 CPUs, at least 16"), ({"memory_bytes": 16 << 30}, "16.0 GiB of memory, at least 36"),
                ({"cgroup_files": {"memory.peak"}}, "cgroup.kill"), ({"btf": False}, "BTF"), ({"tracefs": False}, "tracefs"),
                ({"process_connector": False}, "process connector"), ({"tools": FIT["tools"] - {"kind"}}, "program kind"),
                ({"docker_free": None}, "Docker engine"), ({"docker_free": 0}, "Docker root"), ({"output_free": 0}, "output")):
            with self.subTest(text):
                problem, = preflight.missing(FIT | change, TOPOLOGY)
                self.assertIn(text, problem)


if __name__ == "__main__":
    unittest.main()
