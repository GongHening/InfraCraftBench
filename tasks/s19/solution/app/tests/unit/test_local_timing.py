# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Local replay uses the elapsed time between two accepted step_end calls."""
from importlib.util import find_spec
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch


@unittest.skipUnless(all(find_spec(name) for name in ("torch", "numpy", "safetensors")),
                     "requires the stage runtime for the shard codec")
class LocalTimingTest(unittest.TestCase):
    def stage(self, cfg):
        import torch
        from heron.engine import PipelineEngine
        from heron.local_recovery import LocalRecovery

        module = torch.nn.Linear(1, 1)
        optimizer = Mock(param_groups=[{"lr": 0.1}])
        optimizer.state_dict.return_value = {"moment": torch.zeros(1)}
        scheduler = Mock()
        scheduler.state_dict.return_value = {}
        state = {"stage": cfg.stage, "module": module, "optimizer": optimizer, "scheduler": scheduler,
                 "dataset_manifest_sha256": "0" * 64,
                 "job": {"seed": 19, "micro_batches": 1, "seq_len": 128, "max_steps": 42}}
        engine = PipelineEngine(cfg, module, optimizer, scheduler, Mock(), Mock(), Mock())
        # Exercise the real timing and snapshot paths without a distributed group.
        engine.ops = ()
        engine._clip = Mock(return_value=None)
        return engine, state, LocalRecovery(cfg)

    def elapsed(self, engine, step, start, end):
        with patch("heron.engine.time") as clock:
            clock.monotonic.side_effect = [start, end]
            result = engine.train_step(step, before_update=lambda _: None)
        return result.wall_s

    def test_replay_includes_recovery_once(self):
        for replaced in (False, True):
            with self.subTest(replaced=replaced), tempfile.TemporaryDirectory() as root:
                cfg = SimpleNamespace(stage=1, stages=4, job_id="j-test", attempt_id="j-test-a1",
                                      ckpt_root=Path(root) / "shared",
                                      spec=SimpleNamespace(micro_batches=1, schedule="1f1b"))
                with patch.dict(os.environ, HERON_JOB_SPEC=str(Path(root) / "local" / "spec.json")):
                    engine, state, recovery = self.stage(cfg)
                    self.assertEqual(self.elapsed(engine, 39, 98.0, 100.0), 2.0)
                    recovery.save(state, 39, engine)
                    self.elapsed(engine, 40, 101.0, 107.0)  # discarded
                    if replaced:
                        with patch.dict(os.environ, HERON_REPLACES_PID="123"):
                            engine, state, recovery = self.stage(cfg)
                    self.assertEqual(recovery.restore(state, 40, engine), (39, 40))
                    self.assertEqual(self.elapsed(engine, 40, 117.0, 119.0), 19.0)
                    self.assertEqual(self.elapsed(engine, 41, 119.5, 121.0), 2.0)


if __name__ == "__main__":
    unittest.main()
