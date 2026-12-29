# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Settings from the environment that deploy/deploy.py passes through the node agent."""
from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path


@dataclass
class Settings:
    listen_host: str = "0.0.0.0"
    listen_port: int = 7100
    state_dir: Path = Path("/tmp/fennel-control")
    admin_token: str = ""
    internal_token: str = ""
    tenants: dict[str, str] = field(default_factory=dict)   # api key -> tenant id
    engines: list[str] = field(default_factory=list)        # expected engine node names
    heartbeat_timeout_s: float = 3.0

    @classmethod
    def from_env(cls) -> "Settings":
        listen = os.environ.get("FENNEL_CONTROL_LISTEN", "0.0.0.0:7100")
        host, _, port = listen.rpartition(":")
        try:
            tenants = {t["api_key"]: t["id"] for t in json.loads(os.environ.get("FENNEL_TENANTS", "[]"))}
            engines = list(json.loads(os.environ.get("FENNEL_ENGINES", "[]")))
            port_number = int(port)
        except (ValueError, KeyError, TypeError) as exc:
            raise ValueError(str(exc)) from exc
        state = Path(os.environ.get("FENNEL_STATE_DIR") or Path(os.environ.get("IDD_DATA_DIR", "/tmp")) / "fennel-control")
        admin = os.environ.get("FENNEL_ADMIN_TOKEN", "")
        if not admin:
            raise ValueError("FENNEL_ADMIN_TOKEN is required")
        return cls(listen_host=host or "0.0.0.0", listen_port=port_number, state_dir=state, admin_token=admin,
                   internal_token=os.environ.get("FENNEL_INTERNAL_TOKEN", ""), tenants=tenants, engines=engines)
