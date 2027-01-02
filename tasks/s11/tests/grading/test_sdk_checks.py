# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The scripted SDK scenarios against the bundled Python SDK and against copies with one rule broken."""
import os
from pathlib import Path
import random
import shutil
import tempfile
import unittest

import sdk_checks
from evidence import Violation

TASK = Path(__file__).resolve().parents[2]
SDK = "codebase/sdk/python/fennel"


class RetryRules(unittest.TestCase):
    def build(self, *changes):
        root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, root)
        out = root / ".fennel-build/sdk/python"
        shutil.copytree(TASK / "environment/app" / SDK, out / "fennel")
        shutil.copytree(TASK / "solution/app" / SDK, out / "fennel", dirs_exist_ok=True)
        for name, old, new in changes:
            path = out / "fennel" / name
            source = path.read_text()
            self.assertEqual(source.count(old), 1, old)
            path.write_text(source.replace(old, new))
        testee = out / "sdk-testee"
        testee.write_text('#!/usr/bin/env bash\nexec python3 -B "$(dirname -- "$0")/fennel/testee.py"\n')
        testee.chmod(0o755)
        return root

    def run_scenarios(self, *changes):
        root = self.build(*changes)
        server = sdk_checks.new_server()
        self.addCleanup(server.close)
        testee = sdk_checks.start(root, "python", dict(os.environ), root / "testee.log", server)
        try:
            for scenario in (sdk_checks.retry_rules, sdk_checks.line_endings):
                scenario(testee, server, 41101, random.Random(1))
        finally:
            testee.close()
        self.assertEqual(server.errors, [])

    def test_bundled_sdk_follows_the_card(self):
        self.run_scenarios()

    def test_idle_timeout_precedes_server_disconnect(self):
        root = self.build()
        server = sdk_checks.new_server()
        self.addCleanup(server.close)
        testee = sdk_checks.start(root, "python", dict(os.environ), root / "testee.log", server)
        self.addCleanup(testee.close)
        for delay in (200, 400):
            sdk_checks.reconfigure(testee, server, idle_timeout_ms=delay)
            marks = sdk_checks.idle_timeout(testee, server, f"idle-{delay}", ["ok", "x"], delay)
            self.assertIsNotNone(marks["peer_close_ms"])
        # Leaving the default timeout in force waits for the scripted server to close.
        sdk_checks.reconfigure(testee, server)
        with self.assertRaisesRegex(Violation, "after server disconnect"):
            sdk_checks.idle_timeout(testee, server, "no-idle", ["ok", "x"], 200)

    def test_each_broken_rule_is_found(self):
        client = "_client.py"
        for message, change in {
            "expected success": (client, "RETRY_STATUSES = (409, 503)", "RETRY_STATUSES = (503,)"),
            "retry after": (client, "max(0.25, ", "max(0.0, "),
            "max_retries default: 3 requests": (client, "max_retries: int = 1", "max_retries: int = 2"),
            "503 that is not definite: 2 requests": (client, "if definite and response", "if response"),
            "generated request id": (client, '"fnl-" + secrets', '"req-" + secrets'),
            "retry body differs": (client, "            attempts += 1\n",
                                   "            attempts += 1\n            payload = payload + b' ' * attempts\n"),
            "events before the error": (client, 'str(payload["error"].get("code")), attempts=self.attempts, events=list(self.events)',
                                        'str(payload["error"].get("code")), attempts=self.attempts'),
        }.items():
            with self.subTest(message), self.assertRaisesRegex(Violation, message):
                self.run_scenarios(change)

    def test_failed_handshake_leaves_no_testee(self):
        root = self.build(("testee.py", '"lang": "python"', '"lang": "ruby"'))
        server = sdk_checks.new_server()
        self.addCleanup(server.close)
        with self.assertRaisesRegex(Violation, "reported lang"):
            sdk_checks.start(root, "python", dict(os.environ), root / "testee.log", server)


if __name__ == "__main__":
    unittest.main()
