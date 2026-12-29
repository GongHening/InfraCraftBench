# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Deployment discovery for trainer-side Wren clients."""
from __future__ import annotations

import json
import os
from pathlib import Path

DEFAULT_ENDPOINTS = "/run/wren/endpoints.json"
DATASETS = Path("/datasets")


def endpoints(path: str | None = None) -> dict:
    """Coordinator URL and worker URLs written by `deploy.sh up`."""
    location = Path(path or os.environ.get("WREN_ENDPOINTS", DEFAULT_ENDPOINTS))
    data = json.loads(location.read_text())
    coordinator = data.get("coordinator") or data.get("coord")
    workers = data.get("workers", {})
    if isinstance(workers, list):  # 1.2 endpoint files listed workers without ids
        workers = {f"worker-{i}": url for i, url in enumerate(workers)}
    if not coordinator or not workers:
        raise ValueError(f"{location}: endpoints file lacks coordinator or workers")
    return {"coordinator": coordinator.rstrip("/"), "workers": {k: v.rstrip("/") for k, v in workers.items()}}


def dataset_root(job: dict) -> Path:
    return DATASETS / job["data"]["dataset"]
