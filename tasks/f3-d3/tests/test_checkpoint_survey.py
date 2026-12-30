"""Regression tests for real checkpoint re-sampling across interrupted queries."""
from http.client import IncompleteRead
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent / "python"))
try:
    from multinode import multinode_checkpoints as ckpt
finally:
    sys.path.pop(0)


class SurveyTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.controller = Mock()
        self.survey = ckpt.CheckpointSurvey(self.controller, "http://localhost", self.root, "j",
                                            self.root / "survey", interval=.01)
        self.item = {"step": 24, "attempt_id": "a"}
        self.body = {"items": [self.item]}
        self.done = threading.Event()

    def publish(self):
        stage = self.root / "staging"
        stage.mkdir()
        records = []
        for name in ckpt.SHARDS:
            (stage / name).write_bytes(b"fixture")
            records.append({"path": name, "bytes": 7, "sha256": ckpt.file_digest(stage / name)})
        manifest = dict(self.item, format="f3-checkpoint-v2", job_id="j", files=records)
        (stage / "manifest.json").write_text(json.dumps(manifest))
        dest = self.root / "ckpt/j/24"
        dest.parent.mkdir(parents=True)
        stage.rename(dest)

    def run_survey(self, command, http, error=None):
        def execute(*args, **kwargs):
            try:
                return command(*args, **kwargs)
            finally:
                if self.survey.stop.is_set():
                    self.done.set()

        self.controller.command.side_effect = execute
        with patch.object(ckpt, "http", side_effect=http):
            with self.survey as survey:
                self.assertTrue(self.done.wait(3))
                if error:
                    with self.assertRaisesRegex(RuntimeError, error):
                        survey.finish()
                else:
                    survey.finish()
        return [json.loads(line) for line in (survey.out / "checkpoint-views.jsonl").read_text().splitlines()]

    def test_timeout_keeps_copying_until_a_reply_lists_the_commit(self):
        def execute(*args, **kwargs):
            self.assertEqual(kwargs["timeout"], 10)
            if self.controller.command.call_count == 1:
                self.publish()
                self.assertTrue(copied.wait(1))
                raise subprocess.TimeoutExpired(args, 10)
            self.survey.stop.set()
            return {"exit_code": 0, "stdout": json.dumps(self.body)}

        copied = threading.Event()
        inspect = self.survey.inspect

        def inspect_and_signal():
            result = inspect()
            if self.survey.snapshots:
                copied.set()
            return result

        with patch.object(self.survey, "inspect", side_effect=inspect_and_signal):
            fail, fresh = self.run_survey(execute, [(200, {"items": []}), (200, self.body), (200, self.body)])
        self.assertEqual((fail["stage"], fail["error_type"]), ("cli", "TimeoutExpired"))
        self.assertNotIn("after", fail)
        self.assertEqual(len(self.survey.snapshots), 1)
        self.assertEqual(self.survey.listed, {(24, "a"): fresh["at_ns"]})
        self.assertEqual(len(self.survey.views), 1)

    def test_one_complete_reply_lists_a_commit_but_makes_no_view(self):
        def command(*args, **kwargs):
            self.survey.stop.set()
            return {"exit_code": 0, "stdout": '{"items":[]}'}

        first, _ = self.run_survey(command, [(200, self.body), IncompleteRead(b'{'),
                                                 (200, self.body), (200, self.body)])
        self.assertEqual(first["stage"], "after")
        self.assertEqual(self.survey.listed, {(24, "a"): first["at_ns"]})
        # The real disagreement must remain visible to the verifier.
        self.assertEqual(self.survey.views[0]["cli_steps"], [])
        self.assertEqual(self.survey.views[0]["http_steps"], [24])

    def test_a_reply_that_is_no_json_is_neither_a_view_nor_an_error(self):
        def command(*args, **kwargs):
            if self.controller.command.call_count == 2:
                self.survey.stop.set()
            return {"exit_code": 0, "stdout": json.dumps(self.body)}

        rows = self.run_survey(command, [(200, '{"items": ['), (200, self.body), (200, self.body), (200, self.body)])
        self.assertEqual((len(rows), len(self.survey.views)), (2, 1))
        self.assertEqual(self.survey.listed, {(24, "a"): rows[0]["at_ns"]})

    def test_a_copy_that_was_cut_short_does_not_block_the_next_one(self):
        (self.survey.out / "snapshots").mkdir(parents=True)
        self.publish()
        with patch.object(ckpt.shutil, "copyfile", side_effect=FileNotFoundError):
            self.assertEqual(self.survey.inspect(), ([], [24]))
        self.assertEqual(self.survey.inspect(), ([24], []))

    def test_unrecovered_timeout_preserves_missing_evidence(self):
        def command(*args, **kwargs):
            self.survey.stop.set()
            raise subprocess.TimeoutExpired(args, 10)

        rows = self.run_survey(command, lambda *args: (200, self.body), "TimeoutExpired")
        self.assertEqual([row["stage"] for row in rows], ["cli", "cli"])
        self.assertEqual(self.survey.views, [])
        self.assertEqual(self.survey.listed, {(24, "a"): rows[0]["at_ns"]})

    def test_malformed_success_is_fatal(self):
        def command(*args, **kwargs):
            self.survey.stop.set()
            return {"exit_code": 0, "stdout": "not JSON"}

        rows = self.run_survey(command, lambda *args: (200, self.body), "JSONDecodeError")
        self.assertEqual(len(rows), 1)
        self.assertEqual(self.survey.views, [])


if __name__ == "__main__":
    unittest.main()
