#!/usr/bin/env python3
"""Assemble the bundled reference and bind the independently supplied dataset."""
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys

tests = Path(__file__).resolve().parent
assets, out = map(Path, sys.argv[1:3])
manifest = assets / 'dataset/manifest.json'
lock = json.loads((tests / 'runtime-lock.json').read_bytes())
data = json.loads(manifest.read_bytes())
digest = hashlib.sha256(manifest.read_bytes()).hexdigest()
if lock['dataset_manifest_sha256'] != digest or lock['init_param_sha256'] != data['init_param_sha256']:
    raise ValueError("the runtime lock does not bind this dataset")
for name, expected in data['files'].items():
    if hashlib.sha256((manifest.parent / name).read_bytes()).hexdigest() != expected:
        raise ValueError(f"dataset payload differs from the manifest: {name}")
# Docker backends use an OCI manifest or config ID for the same verified layers.
sys.path.insert(0, str(tests / 'driver'))
from image_evidence import verify

images = verify(json.loads((tests / 'image-evidence.json').read_bytes()))
(out / 'image-identities.json').write_text(json.dumps(images, indent=2) + '\n')
for field, tag in (('image_digest', 'x3-runtime:dev'), ('builder_image_digest', 'x3-builder:dev2')):
    if lock[field] != images[tag]['host_id']:
        raise ValueError(f"frozen runtime lock differs from the original {tag} image")
    lock[field] = images[tag]['guest_id']
(out / 'runtime-lock.json').write_text(json.dumps(lock, indent=2) + '\n')
if len(sys.argv) == 3:
    # Without a submission the reference is graded: the starting tree with the solution applied.
    task = tests.parent
    reference = out / 'reference'
    shutil.copytree(task / 'environment/app', reference, symlinks=True)
    subprocess.run([str(task / 'solution/solve.sh'), str(reference)], check=True)
    sys.path.insert(0, str(tests / 'grading'))
    from evidence import source_digest

    observed = source_digest(reference)
    historical = 'd67af5643ddff07fd4c7dabefb01d4dc773ee02d4f3f156fbc52ca4bafc1b95b'
    (out / 'reference-source.json').write_text(json.dumps({
        'base_overlay_commit': '209296b2f12170f0472857b7bda6517a59b6525d',
        'submission_sha256': observed, 'historical_submission_sha256': historical,
    }, indent=2) + '\n')
