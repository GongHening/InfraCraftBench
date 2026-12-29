# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Check the participant launch contract against the real driver without Docker."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import driver


class DeploymentTests(unittest.TestCase):
    def test_documented_launch(self):
        card = (driver.TASK / "environment/app/task/interfaces/deploy.md").read_text()
        section = card.split("## 8. Single-host grading interface", 1)[1]
        docker = Mock()
        with tempfile.TemporaryDirectory() as work, patch.object(Path, "is_socket", return_value=True):
            driver.launch(docker, "net", Path("artifacts"), Path(work), Path("model"), driver.PROFILE["seeds"][0])
        services = {"control", "billing", *driver.GATEWAYS, *driver.DEVICES}
        for call in docker.start.call_args_list:
            role, _, command = call.args
            if role not in services:
                continue
            services.remove(role)
            with self.subTest(role=role):
                self.assertIn("`" + " ".join(command) + "`", section)
                for key, value in call.kwargs["env"].items():
                    if key.startswith(("LF_", "IDD_")):
                        self.assertIn(f"`{key}`", section)
                    if key.endswith("_CONFIG"):
                        for field in json.loads(value):
                            self.assertIn(f"`{field}`", section)
        self.assertFalse(services)
