"""Validate the pinned assets from inside the untouched official grader image."""
import json
from pathlib import Path

from cbtools.runtime.f3 import assets

runtime = Path("/opt/infracraftbench/f3rt")
corpus = Path("/datasets/corpus-v1")
lock = json.loads(Path("/opt/idd/runtime-lock.json").read_text())
print(json.dumps({"lock": lock, "problems": assets.verify_lock(runtime, corpus, lock),
                  "installed_wheels": assets.installed_wheels(runtime)}))
