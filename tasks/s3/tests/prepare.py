#!/usr/bin/env python3
"""Materialize the source with the single-host workload parameters."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import zipfile


HERE = Path(__file__).parent
IMAGE = "infracraftbench-toolchain:dev"


def update(path, replacements):
    source = path.read_text()
    for before, after in replacements:
        if before not in source:
            raise ValueError(f"{path}: scale parameter {before!r} is missing")
        source = source.replace(before, after)
    path.write_text(source)


def model_profile(workload):
    update(workload / "tinygpt.py", [
        ("nn.Linear(256, 768)", "nn.Linear(64, 192)"),
        ("nn.Linear(256, 256)", "nn.Linear(64, 64)"),
        ("4, 64).transpose", "4, 16).transpose"),
        ("math.sqrt(64)", "math.sqrt(16)"),
        ("nn.LayerNorm(256)", "nn.LayerNorm(64)"),
        ("nn.Linear(256, 1024)", "nn.Linear(64, 256)"),
        ("nn.Linear(1024, 256)", "nn.Linear(256, 64)"),
        ("nn.Embedding(4096, 256)", "nn.Embedding(4096, 64)"),
        ("nn.Embedding(128, 256)", "nn.Embedding(128, 64)"),
        ("nn.Linear(256, 4096", "nn.Linear(64, 4096"),
    ])


def shared_profile(workload):
    update(workload / "padding.py", [("1536 * 1024", "16 * 1024")])
    update(workload / "train.py", [
        ('job.get("state_pad_mb") != 1536', 'job.get("state_pad_mb") != 16'),
        ("(step + 1) % 50", '(step + 1) % (50 if job["max_steps"] in (220, 600) else 10)'),
    ])
    model_profile(workload)
    shutil.copy2(HERE / "phase.py", workload / "device_observation.py")
    update(workload / "train.py", [
        ("from audit import Audit\n", "from audit import Audit\nfrom device_observation import observe\n"),
        ('        audit.emit("step_begin", step=step)\n',
         '        observe("before_step", step=step, rank=ctx.rank, attempt=ctx.attempt_id, job=ctx.job_id)\n'
         '        audit.emit("step_begin", step=step)\n'
         '        observe("after_step_begin", step=step, rank=ctx.rank, attempt=ctx.attempt_id, job=ctx.job_id)\n'),
        ('        audit.emit("step_end", **payload)\n',
         '        audit.emit("step_end", **payload)\n'
         '        observe("after_step_end", step=step, rank=ctx.rank, attempt=ctx.attempt_id, job=ctx.job_id)\n'),
    ])


# The starting tree and the solution are found relative to this file, not through the checkout.
TASK = Path(__file__).resolve().parent.parent


def prepare(work):
    """Lay out the grader's own files. Nothing of a submission is touched here."""
    task = TASK
    base = task / "environment/app"
    shutil.copytree(base, work / "app", symlinks=True)
    shutil.copyfile(base / "task/topology.json", work / "topology.json")
    workload = work / "workload"
    shutil.copytree(base / "codebase/workload", workload)
    shared_profile(workload)
    oracle = work / "oracle"
    shutil.copytree(HERE / "oracle_workload", oracle / "oracle_workload")
    model_profile(oracle / "oracle_workload")
    shutil.copyfile(HERE / "replay.py", oracle / "replay.py")


def install(work, submission):
    """Put the tree under test over the starting tree."""
    application = work / "app"
    if submission is not None:
        shutil.copytree(submission, application, dirs_exist_ok=True)
    else:
        # The bundled reference is the starting tree with the solution applied.
        subprocess.run([str(TASK / "solution/solve.sh"), str(application)], check=True)


def sha(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def runtime(assets):
    lock = json.loads((assets / "runtime-lock.json").read_text())
    root, = assets.glob("cpython-*-linux-x86_64-gnu")
    corpus = assets / "corpus-v1"
    if sha(corpus / "manifest.json") != lock["dataset_manifest_sha256"]:
        raise ValueError("Incorrect corpus manifest digest")
    for name, digest in json.loads((corpus / "manifest.json").read_text())["files"].items():
        if sha(corpus / name) != digest:
            raise ValueError(f"Incorrect corpus digest for {name}")
    site = root / "lib/python3.13/site-packages"
    if not (root / ".installed").exists():
        for wheel in sorted((assets / "wheels").glob("*.whl")):
            with zipfile.ZipFile(wheel) as archive:
                archive.extractall(site)
        shutil.copytree(assets / "extra", site, dirs_exist_ok=True)
        (root / ".installed").touch()
        # The driver runs as root. The interpreter stays with the owner of its directory, who also removes it.
        owner = root.stat()
        for path in (root / ".installed", site, *site.rglob("*")):
            os.chown(path, owner.st_uid, owner.st_gid, follow_symlinks=False)
    return root


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--submission", type=Path)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    runtime(args.assets)
    prepare(args.out)
    install(args.out, args.submission)
