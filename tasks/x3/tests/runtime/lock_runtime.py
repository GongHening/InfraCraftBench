"""Bind a locally installed X3 evaluator runtime to its actual image and dataset."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess


def docker(*args):
    return subprocess.check_output(['docker', *args], text=True).strip()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--runtime', required=True)
    parser.add_argument('--builder', required=True)
    parser.add_argument('--node', required=True)
    parser.add_argument('--dataset', type=Path, required=True)
    parser.add_argument('--out', type=Path, required=True)
    args = parser.parse_args()
    runtime = r"""
import hashlib, json, pathlib, platform
from importlib.metadata import version
packages = ('torch', 'numpy', 'safetensors')
wheels = {p.name.split('-')[0]: hashlib.file_digest(p.open('rb'), 'sha256').hexdigest()
          for p in pathlib.Path('/opt/x3/wheels').glob('*.whl')}
print(json.dumps({'python_version':platform.python_version(),
                  **{n+'_version':version(n) for n in packages},
                  'wheel_sha256':{n:wheels[n] for n in packages}}))
"""
    image = docker('image', 'inspect', '--format', '{{.Id}}', args.runtime)
    lock = json.loads(docker('run', '--rm', '--network=none', image, 'python3', '-c', runtime))
    manifest = (args.dataset / 'manifest.json').read_bytes()
    lock.update(format='x3-runtime-v1', cpu_isa='x86-64-v3',
                image_digest=image,
                builder_image_digest=docker('image', 'inspect', '--format', '{{.Id}}', args.builder),
                kind_node_image_digest=docker('image', 'inspect', '--format', '{{.Id}}', args.node),
                dataset_manifest_sha256=hashlib.sha256(manifest).hexdigest(),
                init_param_sha256=json.loads(manifest)['init_param_sha256'])
    with args.out.open('x') as stream:
        json.dump(lock, stream, indent=2)
        stream.write('\n')


if __name__ == '__main__':
    main()
