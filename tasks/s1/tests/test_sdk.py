# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The SDK matrix against the bundled Python SDK. The Java column runs the same driver under Java's name."""
import os
from pathlib import Path
import sys
import tempfile
import unittest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE/"evaluator"))
import behavior  # noqa: E402

BUNDLED = HERE.parent/"solution/app/sdk/python"


class SdkTests(unittest.TestCase):
    def matrix(self, old="", new=""):
        with tempfile.TemporaryDirectory() as folder:
            for language in ("python", "java"):
                sdk = Path(folder)/"sdk"/language
                sdk.mkdir(parents=True)
                driver = (BUNDLED/"sdk-testee").read_text().replace('"lang": "python"', f'"lang": "{language}"')
                self.assertIn(old, driver)
                (sdk/"sdk-testee").write_text(driver.replace(old, new) if old else driver)
                (sdk/"sdk-testee").chmod(0o755)
                (sdk/"s1sdk.py").write_text((BUNDLED/"s1sdk.py").read_text())
            return behavior.sdk_matrix(Path(folder), Path(folder), {**os.environ, "PYTHONDONTWRITEBYTECODE":"1"}, 7)

    def test_bundled_sdk(self):
        self.assertEqual(len(self.matrix()), 20)

    def test_defects(self):
        for old, new in (('"sdk_version": "0.7.0", ', ""),
                         ('elif kind == "close":', 'elif kind == "closed":'),
                         ("result.update(response)", 'result.update(response, definite=False)'),
                         ('config.get("base_url", endpoints["gateway"])', 'endpoints["gateway"]')):
            with self.subTest(defect=new or old), self.assertRaises(AssertionError):
                self.matrix(old, new)


if __name__ == "__main__":
    unittest.main()
