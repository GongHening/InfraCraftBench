"""Populate a compact trace directory from source URLs or an existing trace directory."""
import hashlib
import json
from pathlib import Path
import sys
import urllib.request


out = Path(sys.argv[1])
existing = Path(sys.argv[2]) if len(sys.argv) > 2 and sys.argv[2] else None
pins = json.loads(Path(__file__).with_name("trace-pins.json").read_text())
out.mkdir(parents=True, exist_ok=True)
for pin in pins:
    name = pin["file"]
    if existing is not None:
        payload = (existing / name).read_bytes()
    else:
        request = urllib.request.Request(pin["source"], headers={"User-Agent": "InfraCraftBench"})
        with urllib.request.urlopen(request, timeout=60) as response:
            payload = response.read(pin["bytes"] + 1)
    if len(payload) != pin["bytes"] or hashlib.sha256(payload).hexdigest() != pin["sha256"]:
        raise RuntimeError(f"source trace digest or size mismatch for {name}")
    (out / name).write_bytes(payload)
(out / "manifest.json").write_text(json.dumps({"version": 1, "files": {p["file"]: p["sha256"] for p in pins}},
                                              indent=2) + "\n")
