"""Check the corpus and record the selected evaluator environment."""
import json
from pathlib import Path

from training import assets

runtime = Path("/opt/infracraftbench/f3rt")
corpus = Path("/datasets/corpus-v1")
lock = json.loads(Path("/opt/idd/runtime-lock.json").read_text())
problems = []
if not assets.cpu_is_x86_64_v3():
    problems.append('host CPU is not x86-64-v3')
if assets.sha256_file(corpus / "manifest.json") != lock["dataset_manifest_sha256"]:
    problems.append("corpus manifest differs from the workload")
print(json.dumps({"lock": lock, "problems": problems, "installed_wheels": assets.installed_wheels(runtime)}))
