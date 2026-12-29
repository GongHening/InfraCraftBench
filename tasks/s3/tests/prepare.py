#!/usr/bin/env python3
"""Materialize the pinned source with the single-host workload parameters."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import zipfile


HERE = Path(__file__).parent
IMAGE = "infracraftbench-toolchain:abd627d7"
PYTHON = "cpython-3.13.16-linux-x86_64-gnu"
PYTHON_SHA = "47bf2894b1cfb09b4adf27f6edf8c507dccb3b9052793f5d80177b5a1bc6c81b"
IMAGE_ID = "sha256:abd627d722bb634367fedd8967dc5621675d9ffa9fec4b1edfd05fc126f97340"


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
    # Scale a private copy of the replay program pinned by F3-D3.
    shutil.copyfile(task.parent / "f3-d3/tests/grading/replay.py", oracle / "replay.py")
    update(oracle / "replay.py", [("(step + 1) % 50", "(step + 1) % (50 if args.steps in (220, 600) else 10)")])


def install(work, submission):
    """Put the tree under test over the starting tree."""
    application = work / "app"
    if submission is not None:
        shutil.copytree(submission, application, dirs_exist_ok=True)
    else:
        # The bundled reference is the starting tree with the solution applied.
        subprocess.run([str(TASK / "solution/solve.sh"), str(application)], check=True)
        # The numeric parameters are the profile contract. The checkpoint,
        # transport, supervision and recovery implementations remain in the overlay.
        update(application / "codebase/juniper_store.py", [
            ("PAD_BYTES = 1536 * CHUNK", "PAD_BYTES = 16 * 1024 * 1024"),
            ("CHUNK = 1024 * 1024", "CHUNK = 64 * 1024"),
        ])
        update(application / "codebase/controller/main.go", [
            ("s.PadMB != 1536", "s.PadMB != 16"),
            ("s.QuotaGB < 8", "s.QuotaGB < 0.225"),
        ])

        install_phase_observers(application / "codebase")


def install_phase_observers(codebase):
    shutil.copy2(HERE / "phase.py", codebase / "phase.py")
    update(codebase / "idtrain.py", [
        ("import torch\n", "from phase import observe\n\nimport torch\n"),
        ("    snapshot = capture(state, step)\n",
         '    snapshot = capture(state, step)\n    observe("after_snapshot_before_return", step=step, rank=_ctx.rank, attempt=_ctx.attempt_id, job=_ctx.job_id)\n'),
        ('        model, optim, extra = read_snapshot(directory / f"rank-{_ctx.rank}")\n',
         '        model, optim, extra = read_snapshot(directory / f"rank-{_ctx.rank}")\n'
         '        observe("after_first_state_read", step=selected, rank=_ctx.rank, attempt=_ctx.attempt_id, job=_ctx.job_id)\n'),
    ])
    update(codebase / "juniper_store.py", [
        ("import contextlib\n", "import contextlib\nfrom phase import observe\n"),
        ('                txn["ready"] = True\n',
         '                observe("reservation", job=job, attempt=attempt, step=step, ranks=txn["ranks"], terminal=step + 1 == s["spec"]["max_steps"])\n'
         '                txn["ready"] = True\n'),
        ('                with temporary.open("wb") as out:\n',
         '                observe("local_shard_open", job=job, attempt=attempt, step=step, rank=rank, path=str(temporary), role=name, expected_bytes=size)\n'
         '                with temporary.open("wb") as out:\n'),
        ("                            digest.update(data)\n                            remaining -= len(data)\n",
         "                            digest.update(data)\n                            remaining -= len(data)\n"
         '                            if name == "padding.bin" and (remaining == size * 3 // 4 or remaining == 0):\n'
         '                                out.flush()\n'
         '                                phase = "padding_write_25_percent" if remaining else "before_fsync"\n'
         '                                observe(phase, job=job, attempt=attempt, step=step, rank=rank, path=str(temporary), bytes=size-remaining)\n'),
        ("                        os.fsync(out.fileno())\n",
         '                        os.fsync(out.fileno())\n'
         '                        observe("shard_fsync", job=job, attempt=attempt, step=step, rank=rank, path=str(temporary), role=name)\n'),
        ('                atomic_json(stage / "manifest.json", manifest)\n',
         '                observe("all_files_synced_before_manifest", job=job, attempt=attempt, step=step, path=str(stage))\n'
         '                atomic_json(stage / "manifest.json", manifest)\n'),
        ('                for old in sorted(s["commits"], key=int)[:-s["spec"]["checkpoint"]["keep_last"]]:\n',
         '                observe("manifest_durable", job=job, attempt=attempt, step=step, path=str(dest))\n'
         '                for old in sorted(s["commits"], key=int)[:-s["spec"]["checkpoint"]["keep_last"]]:\n'),
    ])


def sha(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def runtime(assets):
    lock_file = HERE / "runtime-lock.json"
    if (assets / "runtime-lock.json").read_bytes() != lock_file.read_bytes():
        raise ValueError("Provided runtime lock differs from the original replay lock")
    lock = json.loads(lock_file.read_text())
    root = assets / PYTHON
    if sha(root / "bin/python3.13") != PYTHON_SHA:
        raise ValueError("Provided CPython executable differs from the pinned runtime")
    for module, digest in lock["wheel_sha256"].items():
        wheel, = (assets / "wheels").glob(f"{module}-*.whl")
        if sha(wheel) != digest:
            raise ValueError(f"Incorrect wheel digest for {module}")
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
