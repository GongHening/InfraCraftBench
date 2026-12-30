# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Launch configuration of one stage process.

The agent writes the job specification next to the job's local state and passes
everything else through HERON_* environment variables. Nothing in this module
imports torch, so the unit tests can exercise it on any interpreter.
"""
from __future__ import annotations

from dataclasses import dataclass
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
    micro_batches: int
    seq_len: int
    interval_steps: int
    keep_last: int
    schedule: str
    activation_recompute: bool
    checkpoint_every_seconds: int = 60
    recovery_mode: str = "pipeline"

    @classmethod
    def from_dict(cls, raw: dict) -> "JobSpec":
        if not isinstance(raw, dict):
            raise ConfigError("job specification must be an object")
        try:
            version = raw.get("api_version", "heron/v1")
            if version == "heron/v2":
                checkpoint = raw["checkpoint"]
                count, interval, keep = raw["micro_batches"], checkpoint["interval_steps"], checkpoint["keep_last"]
                if raw["stages"] != 4 or raw["global_batch"] != GLOBAL_BATCH:
                    raise ConfigError("unsupported stage count or global batch")
            elif version == "heron/v1":
                if "recovery_mode" in raw:
                    raise ConfigError("recovery_mode requires heron/v2")
                size = raw["micro_batch_size"]
                if type(size) is not int or size not in (1, 2, 4, 8, 16, 32):
                    raise ConfigError("invalid legacy micro_batch_size")
                count, interval, keep = GLOBAL_BATCH // size, 20, raw.get("keep_last", 3)
            else:
                raise ConfigError("unknown job specification version")
            spec = cls(raw["name"], raw["seed"], raw["max_steps"], count, raw.get("seq_len", 128),
                       interval, keep, raw.get("schedule", "1f1b"), raw.get("activation_recompute", False),
                       raw.get("checkpoint_every_seconds", 60), raw.get("recovery_mode", "pipeline"))
        except (KeyError, TypeError) as error:
            raise ConfigError(f"invalid job specification: {error}") from error
        if (type(count) is not int or not 1 <= count <= GLOBAL_BATCH or spec.seq_len not in SUPPORTED_SEQ_LENS
                or not 1 <= interval <= 10000 or not 1 <= keep <= 16 or not 1 <= spec.max_steps <= 100000
                or not 0 <= spec.seed < 2 ** 63 or spec.schedule not in ("1f1b", "gpipe")
                or spec.recovery_mode not in ("pipeline", "local_stage")
                or (spec.recovery_mode == "local_stage" and spec.schedule != "1f1b")
                or type(spec.activation_recompute) is not bool):
            raise ConfigError("invalid job parameters")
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
    incarnation: int = 0  # 1 for a stage process that replaces a dead one within the attempt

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
                   agent_url=env.get("HERON_AGENT_URL", "http://127.0.0.1:7401"),
                   incarnation=int(env.get("HERON_INCARNATION", "0")))
