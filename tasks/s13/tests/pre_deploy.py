"""Verify the fresh devices and read their counters before participant deployment."""
import json
from pathlib import Path
import sys
import time

from capture import Clock
from device_capture import Audit
from evidence import HBM_BYTES

PROFILE = dict(hbm_bytes=HBM_BYTES, block_tokens=16, lora_slots=8, kv_transfer=False, simaccel_version="0.3")


def main():
    before, profiles = {}, {}
    for node in ("r1", "r2", "r3", "r4"):
        dev = Audit(node, Clock())
        deadline = time.monotonic() + 150
        while not dev.admin.exists():
            if time.monotonic() >= deadline:
                raise TimeoutError(f"{node} native daemon did not become ready")
            time.sleep(0.1)
        info = dev.rpc("GetAdminInfo")
        if (not info["startup_proof"]["expectation_matched"] or not info["startup_proof"]["passed"]
                or info["salt_kind"] != "SALT_KIND_RUN" or info["no_wait"] or info["time_scale"] != 1):
            raise RuntimeError(f"native device startup proof failed on {node}")
        public = dev.public_info()
        version = public["interface_version"]
        profiles[node] = dict(hbm_bytes=int(public["hbm_bytes"]), block_tokens=public["block_tokens"],
                              lora_slots=public["limits"]["max_loras"],
                              kv_transfer="kv_transfer" in public["capabilities"],
                              simaccel_version=f"{version['major']}.{version['minor']}")
        if profiles[node] != PROFILE:
            raise RuntimeError(f"unexpected device configuration on {node}: {profiles[node]}")
        before[node] = dev.counter()
        if before[node] != (0, 0, 0):
            raise RuntimeError(f"{node} ran public work before deployment")
    (Path(sys.argv[1]).with_name("device-profiles.json")).write_text(json.dumps(profiles))
    Path(sys.argv[1]).write_text(json.dumps(before))


if __name__ == "__main__":
    main()
