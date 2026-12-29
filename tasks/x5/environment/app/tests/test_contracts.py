# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Consistency of the task contract files shipped in this repository."""
import json
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TASK = ROOT / "task"


class ContractTest(unittest.TestCase):
    def test_requirements_appear_in_spec(self):
        requirements = json.loads((TASK / "requirements.json").read_text())
        spec = (TASK / "spec.md").read_text()
        self.assertGreater(len(requirements), 40)
        for requirement in requirements:
            self.assertRegex(requirement["id"], r"^REQ-X5-[A-Z]{3}-\d{3}$")
            self.assertIn("**%s** (%s)" % (requirement["id"], requirement["level"]), spec)

    def test_interface_json_parses(self):
        for path in sorted((TASK / "interfaces").glob("*.json")):
            with self.subTest(path=path.name):
                value = json.loads(path.read_text())
                self.assertIsInstance(value, dict)

    def test_models_catalog_consistent(self):
        catalog = json.loads((TASK / "interfaces" / "models.json").read_text())
        releases = {item["release"]: item for item in catalog["releases"]}
        for item in releases.values():
            self.assertRegex(item["release"], r"^[A-Za-z0-9][A-Za-z0-9._-]{0,30}-v[0-9]+$")
            if item["kind"] == "adapter":
                self.assertIn(item["base"], releases)

    def test_workload_is_immutable_copy_set(self):
        names = sorted(p.name for p in (ROOT / "codebase" / "workload").iterdir())
        self.assertEqual(names, ["audit.py", "corpus.py", "distributed.py", "loader_probe.py", "sampling.py",
                                 "state.py", "tinygpt.py", "train.py"])

    def test_no_runbook_is_shipped_complete(self):
        for name in ("planned-switchover.json", "region-loss.json", "failback.json"):
            path = ROOT / "runbooks" / name
            if path.exists():
                value = json.loads(path.read_text())
                self.assertEqual(value.get("format"), "twl-runbook-v1")
                self.assertTrue(all(re.fullmatch(r"[a-z0-9-]{1,32}", s["id"]) for s in value["steps"]))


if __name__ == "__main__":
    unittest.main()
