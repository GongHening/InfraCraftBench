# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Fetch a verified tenant corpus and the scheduler-selected complete checkpoint."""
from hashlib import file_digest
import json
from pathlib import Path
import shutil
from urllib.request import Request, urlopen

WORK = Path("/work")
DATASET = Path("/datasets/corpus-v1")


def download(url, key, destination):
    request = Request(url, headers={"Authorization": "Bearer " + key})
    with urlopen(request, timeout=60) as response, destination.open("wb") as file:
        shutil.copyfileobj(response, file, 1024 * 1024)


def checked(path, expected):
    with path.open("rb") as file:
        if file_digest(file, "sha256").hexdigest() != expected:
            raise RuntimeError(f"asset checksum failed: {path.name}")


def main():
    spec = json.loads(Path("/attempt/spec.json").read_text())
    key = spec.pop("tenant_key")
    dataset = spec.pop("dataset")
    root = spec["control_url"] + "/api/v1/objects/" + dataset["namespace"] + "/" + dataset["prefix"]
    DATASET.mkdir(parents=True, exist_ok=True)
    download(root + "/manifest.json", key, DATASET / "manifest.json")
    lock = json.loads(Path("/opt/idd/runtime-lock.json").read_text())
    checked(DATASET / "manifest.json", lock["dataset_manifest_sha256"])
    corpus = json.loads((DATASET / "manifest.json").read_text())
    for name in ("train.bin", "eval.bin", "tokenizer.json"):
        download(root + "/" + name, key, DATASET / name)
        expected = corpus["files"][name]
        checked(DATASET / name, expected if isinstance(expected, str) else expected["sha256"])
    if spec.get("resume"):
        association = spec["control_url"] + f"/api/v1/objects/checkpoints/{spec['job_id']}/{spec['resume']['generation']}"
        target = WORK / "resume"
        target.mkdir(exist_ok=True)
        for name in ("manifest.json", "model.safetensors", "optim.safetensors", "extra.json"):
            download(association + "/" + name, key, target / name)
    (WORK / "control.json").write_text(json.dumps(spec))
    job = {"script": "/opt/idd/train/train.py", "args": [], "world_size": 2, "seed": spec["seed"],
           "max_steps": spec["max_steps"], "checkpoint": {"interval_steps": spec["interval_steps"],
                                                           "keep_last": spec["keep_last"]}}
    (WORK / "job.json").write_text(json.dumps(job))


if __name__ == "__main__":
    main()
