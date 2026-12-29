"""Construct private evaluator inventories from the bound X5 plan and region endpoints."""
from __future__ import annotations

import json
import os
from pathlib import Path
import secrets

REGIONS = ("east", "west")
REGION_FIELDS = ("kubeconfig", "context", "client_base", "peer_base", "witness_url", "otlp_endpoint", "registry")


def rebalance_account(probe, key, balance):
    # Alternating letters and digits cannot merge. One user turn adds four
    # template tokens, and max_tokens=1 makes the total independent of EOS.
    limit = 100 * (probe["content_bytes"] + 5)
    return {"key": key, "quota": {"inference_tokens": str(limit)}, "initial_nanos": balance}


def new_inventory(plan, family, endpoints, models_catalog, *, phase_draw=None):
    if family not in plan["families"]:
        raise ValueError(f"family is absent from the requested plan: {family}")
    config = plan["inventory"]
    formats = config["geo_format_max"].get(family, config["geo_format_max"]["default"])
    def token():
        return secrets.token_urlsafe(34)

    credentials = {
        "operator": token(), "health": token(),
        "replication": {direction: token() for direction in ("east_to_west", "west_to_east")},
        "witness": {region: token() for region in REGIONS},
    }
    regions = {}
    for region in REGIONS:
        hosts = [{"name": f"twl-{region}-worker" + (str(worker) if worker > 1 else ""),
                   "role": "device" if worker <= 2 else "training"} for worker in range(1, 5)]
        regions[region] = {key: endpoints[region][key] for key in REGION_FIELDS}
        regions[region].update(workers=hosts, geo_format_max=formats[region])
    inventory = {
        "format": "twl-inventory-v1", "namespace": "twl-sut", "initial_primary": config["initial_primary"],
        "models_catalog": str(models_catalog), "prices": dict(config["prices"]),
        "credentials": credentials, "regions": regions,
        "tenants": {name: {"key": token(), "quota": {"inference_tokens": tenant["quota_inference_tokens"]},
                           "initial_nanos": tenant["initial_nanos"]} for name, tenant in config["tenants"].items()},
    }
    if family == "partition":
        if phase_draw is None or "quota_rebalance" not in phase_draw:
            raise ValueError("partition inventory requires the quota_rebalance phase draw")
        probe = phase_draw["quota_rebalance"]
        balance = config["tenants"]["gamma"]["initial_nanos"]
        inventory["tenants"][probe["tenant"]] = rebalance_account(probe, token(), balance)
    return inventory


def write_private(path: Path, payload):
    """Create one new inventory, credential or salt file with evaluator-only access."""
    raw = payload if isinstance(payload, bytes) else (json.dumps(payload, indent=2) + "\n").encode()
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    with os.fdopen(fd, "wb") as stream:
        stream.write(raw)
