# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Launch configuration of one stage process.

The agent writes the job specification next to the job's local state and passes
everything else through HERON_* environment variables. Nothing in this module
imports torch, so the unit tests can exercise it on any interpreter.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import json
import os
from pathlib import Path

DEFAULT_CKPT_ROOT = "/shared/ckpt"
DEFAULT_DATASET = "/datasets/corpus-v1"
DEFAULT_LOCK = "/opt/heron/runtime-lock.json"
DEFAULT_MASTER_PORT = 29500
GLOBAL_BATCH = 32
SUPPORTED_SEQ_LENS = (128, 256, 512, 1024)


class ConfigError(ValueError):
    """Raised when the launch environment or job file is unusable."""


@dataclass(frozen=True)
class JobSpec:
    name: str
    seed: int
    max_steps: int
    micro_batch_size: int
    seq_len: int
    checkpoint_every_seconds: int = 60
    keep_last: int = 3
    api_version: str = "heron/v1"

    @property
    def micro_batches(self) -> int:
        # ceil: a short final micro-batch carries the remainder
        return -(-GLOBAL_BATCH // self.micro_batch_size)

    @classmethod
    def from_dict(cls, raw: dict) -> "JobSpec":
        if not isinstance(raw, dict):
            raise ConfigError("job specification must be an object")
        version = raw.get("api_version", "heron/v1")
        if version != "heron/v1":
            raise ConfigError("unsupported api_version %r" % (version,))
        try:
            spec = cls(name=str(raw["name"]), seed=int(raw["seed"]), max_steps=int(raw["max_steps"]),
                       micro_batch_size=int(raw["micro_batch_size"]), seq_len=int(raw.get("seq_len", 128)),
                       checkpoint_every_seconds=int(raw.get("checkpoint_every_seconds", 60)),
                       keep_last=int(raw.get("keep_last", 3)), api_version=version)
        except (KeyError, TypeError, ValueError) as exc:
            raise ConfigError("invalid job specification: %s" % exc) from exc
        if not 1 <= spec.micro_batch_size <= GLOBAL_BATCH:
            raise ConfigError("micro_batch_size out of range")
        if spec.seq_len not in SUPPORTED_SEQ_LENS:
            raise ConfigError("unsupported seq_len")
        if spec.max_steps < 1 or spec.seed < 0:
            raise ConfigError("max_steps/seed out of range")
        return spec

    def codec_identity(self) -> dict:
        """Job identity recorded in every shard by heron_workload.state."""
        return {"seed": self.seed, "micro_batches": self.micro_batches, "seq_len": self.seq_len,
                "max_steps": self.max_steps}


@dataclass(frozen=True)
class StageConfig:
    job_id: str
    attempt_id: str
    stage: int
    stages: int
    node_id: str
    spec: JobSpec
    master_addr: str
    master_port: int
    ckpt_root: Path
    dataset: Path
    runtime_lock: Path
    beacon_dir: Path
    agent_url: str
    extra: dict = field(default_factory=dict)

    @property
    def is_first(self) -> bool:
        return self.stage == 0

    @property
    def is_last(self) -> bool:
        return self.stage == self.stages - 1

    @property
    def owns_data(self) -> bool:
        return self.is_first or self.is_last

    @classmethod
    def from_environ(cls, environ=None) -> "StageConfig":
        env = os.environ if environ is None else environ

        def need(key):
            value = env.get(key)
            if not value:
                raise ConfigError("missing launch variable " + key)
            return value

        spec_path = Path(need("HERON_JOB_SPEC"))
        try:
            raw = json.loads(spec_path.read_text())
        except (OSError, ValueError) as exc:
            raise ConfigError("cannot read job specification %s: %s" % (spec_path, exc)) from exc
        stages = int(env.get("HERON_STAGES", "4"))
        stage = int(need("HERON_STAGE"))
        if stages != 4 or not 0 <= stage < stages:
            raise ConfigError("stage %d of %d is not supported" % (stage, stages))
        job_id = need("HERON_JOB_ID")
        return cls(job_id=job_id, attempt_id=need("HERON_ATTEMPT_ID"), stage=stage, stages=stages,
                   node_id=env.get("HERON_NODE_ID", "unknown"), spec=JobSpec.from_dict(raw),
                   master_addr=need("HERON_MASTER_ADDR"),
                   master_port=int(env.get("HERON_MASTER_PORT", DEFAULT_MASTER_PORT)),
                   ckpt_root=Path(env.get("HERON_CKPT_ROOT", DEFAULT_CKPT_ROOT)),
                   dataset=Path(env.get("HERON_DATASET", DEFAULT_DATASET)),
                   runtime_lock=Path(env.get("HERON_RUNTIME_LOCK", DEFAULT_LOCK)),
                   beacon_dir=Path(env.get("HERON_BEACON_DIR", "/dev/shm/heron/" + job_id)),
                   agent_url=env.get("HERON_AGENT_URL", "http://127.0.0.1:7401"))
