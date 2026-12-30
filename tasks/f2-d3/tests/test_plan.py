"""The check plan, the table of the checks, the requirement texts and the records for maintainers agree."""
import csv
import importlib
import inspect
import json
import math
import re
from types import SimpleNamespace
import unittest
from unittest import mock

import yaml

from staging import HERE, HIDDEN

from native_grader.f2 import registry
import scenarios

PLAN = yaml.safe_load((HERE / "package/tests/tests.yaml").read_text())
PROFILE = json.loads((HERE / "profile.json").read_text())


class Plan(unittest.TestCase):
    def test_every_check_runs_the_function_that_the_plan_names(self):
        self.assertEqual([(row["id"], row["gate"]) for row in PLAN], [(row["id"], row["gate"]) for row in PROFILE["checks"]])
        self.assertEqual([f"{row['id']}/run-1" for row in PLAN], PROFILE["coverage"]["case_ids"])
        entries = {row["id"]: row["implementation_entry"].split(":") for row in PLAN}
        with mock.patch.dict(registry.CHECKS):
            scenarios.configure(SimpleNamespace(first_deploy_error=None))
            for key, (module, name) in entries.items():
                self.assertIs(inspect.unwrap(registry.resolve(key)), getattr(importlib.import_module(module), name), key)

    def test_the_services_are_watched_where_the_plan_says_so(self):
        def mark(requirement):
            def wrapper(check):
                watched = lambda ctx: None  # noqa: E731
                watched.judges = {requirement, *getattr(check, "judges", ())}
                return watched
            return wrapper
        alive, memory = "REQ-F2-ERR-003#s1", "REQ-F2-RES-001#s1"
        with mock.patch.dict(registry.CHECKS), \
                mock.patch.multiple(scenarios, keeps_running=mark(alive), within_memory=mark(memory)):
            scenarios.configure(SimpleNamespace(first_deploy_error=None))
            for row in PLAN:
                self.assertEqual(getattr(registry.resolve(row["id"]), "judges", set()), {alive, memory} & set(row["reqs"]), row["id"])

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
        self.assertEqual(load(hidden / "contract_constants.yaml"), HIDDEN["calibration"])

    def test_a_server_that_follows_the_contract_preempts_under_wl_f2_preempt(self):
        """spec.md Section 6.7 lets a server keep two blocks more for each request than its tokens fill. E2E-004, E2E-007, FLT-012 and
        FLT-013 need a preemption, so four requests must have room at their start all the same, and must outgrow the device."""
        card = yaml.safe_load((HERE.parent / "environment/task/workload/WL-F2-PREEMPT.yaml").read_text())
        prompt, generation = card["request"]["prompt_tokens"], card["request"]["max_tokens"]
        device = HIDDEN["params"]["device"]
        blocks = lambda tokens: math.ceil(tokens / device["block_tokens"])  # noqa: E731
        capacity = blocks(device["kv_capacity_tokens"])
        self.assertLessEqual(4 * (blocks(prompt["max"]) + 2), capacity)
        self.assertGreater(4 * blocks(prompt["min"] + generation["min"]), capacity)


if __name__ == "__main__":
    unittest.main()
