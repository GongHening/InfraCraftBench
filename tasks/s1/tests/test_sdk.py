# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The SDK matrix against the bundled Python SDK. The Java column runs the same driver under Java's name."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE/"evaluator"))
import behavior  # noqa: E402

BUNDLED = HERE.parent/"solution/app/sdk/python"


class SdkTests(unittest.TestCase):
    def matrix(self, old="", new=""):
        sources = {name:(BUNDLED/name).read_text() for name in ("sdk-testee", "s1sdk.py")}
        self.assertTrue(any(old in text for text in sources.values()), old)
        with tempfile.TemporaryDirectory() as folder:
            for language in ("python", "java"):
                sdk = Path(folder)/"sdk"/language
                sdk.mkdir(parents=True)
                for name, text in sources.items():
                    text = text.replace('"lang": "python"', f'"lang": "{language}"')
                    (sdk/name).write_text(text.replace(old, new) if old else text)
                (sdk/"sdk-testee").chmod(0o755)
            return behavior.sdk_matrix(Path(folder), Path(folder), {**os.environ, "PYTHONDONTWRITEBYTECODE":"1"}, 7)

    def test_bundled_sdk(self):
        popen, children = subprocess.Popen, []

        def start(*args, **kwargs):
            child = popen(*args, **kwargs)
            children.append(child)
            return child

        with patch.object(behavior.subprocess, "Popen", start):
            self.assertEqual(len(self.matrix()), 22)
        self.assertEqual(len(children), 22)
        for child in children:
            self.assertEqual(child.returncode, 0)
            self.assertTrue(child.stdin.closed and child.stdout.closed)

    def test_launcher_cleanup(self):
        for failure in ("startup", "frame"):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as folder:
                server = behavior.ScriptServer([{}])
                logs, children = [], []

                def launch(language, endpoint, stderr):
                    logs.append(stderr)
                    if failure == "startup":
                        raise OSError("launcher unavailable")
                    # Send a bad length, then stay alive waiting for another command.
                    script = ("import sys; sys.stdin.buffer.read(1); "
                              "sys.stdout.buffer.write(bytes([255])*4); sys.stdout.buffer.flush(); "
                              "sys.stdin.buffer.read()")
                    child = subprocess.Popen([sys.executable, "-c", script], stdin=subprocess.PIPE,
                                             stdout=subprocess.PIPE, stderr=stderr)
                    children.append(child)
                    return child

                with patch.object(behavior, "ScriptServer", return_value=server):
                    error = OSError if failure == "startup" else ValueError
                    with self.assertRaises(error):
                        behavior.sdk_matrix(Path(folder), Path(folder), os.environ, 7, launcher=launch)
                self.assertEqual(server.fileno(), -1)
                self.assertTrue(logs[0].closed)
                if failure == "frame":
                    self.assertIsNotNone(children[0].returncode)
                    self.assertTrue(children[0].stdin.closed and children[0].stdout.closed)

    def test_defects(self):
        for old, new in (('"sdk_version": "0.7.0", ', ""),
                         ('elif kind == "close":', 'elif kind == "closed":'),
                         ("result.update(response)", 'result.update(response, definite=False)'),
                         ("timer.start()", "pass"),     # leaves a time limit for each read, and none for the whole answer
                         ('config.get("base_url", endpoints["gateway"])', 'endpoints["gateway"]')):
            with self.subTest(defect=new or old), self.assertRaises(AssertionError):
                self.matrix(old, new)


if __name__ == "__main__":
    unittest.main()
