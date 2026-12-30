#!/usr/bin/env python3
"""Assemble the bundled reference and bind the independently supplied dataset."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

tests = Path(__file__).resolve().parent
assets, out = map(Path, sys.argv[1:3])
manifest = assets / 'dataset/manifest.json'
dataset = json.loads((tests / 'dataset.json').read_bytes())
data = json.loads(manifest.read_bytes())
digest = hashlib.sha256(manifest.read_bytes()).hexdigest()
if dataset['dataset_manifest_sha256'] != digest or dataset['init_param_sha256'] != data['init_param_sha256']:
    raise ValueError("unexpected dataset or initial parameters")
for name, expected in data['files'].items():
    if hashlib.sha256((manifest.parent / name).read_bytes()).hexdigest() != expected:
        raise ValueError(f"dataset payload differs from the manifest: {name}")
# Generate the runtime description from the selected images for this run only.
subprocess.run([sys.executable, '-B', str(tests / 'runtime/lock_runtime.py'),
                '--runtime', os.environ['CB_X3_RUNTIME_TAG'], '--builder', os.environ['CB_X3_SDK_IMAGE'],
                '--node', os.environ['CB_X3_KIND_IMAGE'], '--dataset', str(manifest.parent),
                '--out', str(out / 'runtime-lock.json')], check=True)
if len(sys.argv) == 3:
    # Without a submission the reference is graded: the starting tree with the solution applied.
    task = tests.parent
    reference = out / 'reference'
    shutil.copytree(task / 'environment/app', reference, symlinks=True)
    subprocess.run([str(task / 'solution/solve.sh'), str(reference)], check=True)
    sys.path.insert(0, str(tests / 'grading'))
    from evidence import source_digest

    observed = source_digest(reference)
    (out / 'reference-source.json').write_text(json.dumps({
        'submission_sha256': observed,
    }, indent=2) + '\n')
