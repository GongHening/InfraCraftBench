# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
import json
import tempfile
import unittest
from pathlib import Path

from heron.config import ConfigError, JobSpec, StageConfig


def environment(spec_path, **overrides):
    env = {"HERON_JOB_ID": "j-0123456789ab", "HERON_ATTEMPT_ID": "j-0123456789ab-a1", "HERON_STAGE": "2",
           "HERON_STAGES": "4", "HERON_NODE_ID": "worker-2", "HERON_JOB_SPEC": str(spec_path),
           "HERON_MASTER_ADDR": "10.0.0.10", "HERON_MASTER_PORT": "29500"}
    env.update(overrides)
    return env


class ConfigTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.spec_path = Path(self.directory.name) / "spec.json"
        self.spec_path.write_text(json.dumps({"name": "demo", "seed": 9, "max_steps": 20, "micro_batch_size": 4,
                                              "seq_len": 128, "checkpoint_every_seconds": 30, "keep_last": 2}))

    def tearDown(self):
        self.directory.cleanup()

    def test_from_environ(self):
        cfg = StageConfig.from_environ(environment(self.spec_path))
        self.assertEqual((cfg.stage, cfg.stages, cfg.node_id), (2, 4, "worker-2"))
        self.assertEqual(cfg.spec.micro_batches, 8)
        self.assertFalse(cfg.owns_data)
        self.assertEqual(cfg.beacon_dir, Path("/dev/shm/heron/j-0123456789ab"))

    def test_missing_variable(self):
        env = environment(self.spec_path)
        del env["HERON_ATTEMPT_ID"]
        with self.assertRaises(ConfigError):
            StageConfig.from_environ(env)

    def test_stage_range(self):
        with self.assertRaises(ConfigError):
            StageConfig.from_environ(environment(self.spec_path, HERON_STAGE="4"))

    def test_spec_defaults(self):
        spec = JobSpec.from_dict({"name": "x", "seed": 1, "max_steps": 3, "micro_batch_size": 8})
        self.assertEqual((spec.seq_len, spec.keep_last, spec.checkpoint_every_seconds), (128, 3, 60))
        self.assertEqual(spec.codec_identity()["micro_batches"], 4)


if __name__ == "__main__":
    unittest.main()
