#!/usr/bin/env python3
"""Launch the X3 evaluator replay with the locked, network-disabled runtime image."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('-I', action='store_true', required=True)
    parser.add_argument('-B', action='store_true', required=True)
    parser.add_argument('script', type=Path)
    for argument in ('request', 'dataset', 'lock', 'out'):
        parser.add_argument('--' + argument, type=Path, required=True)
    args = parser.parse_args()
    if args.script.name != 'replay.py' or args.request.parent != args.out.parent:
        parser.error('expected the X3 replay script and one private replay output directory')
    options = ['docker', 'run', '--rm', '--network=none', '--cpus=1']
    for name in ('OMP_NUM_THREADS', 'MKL_NUM_THREADS', 'MKL_CBWR', 'ATEN_CPU_CAPABILITY',
                 'ONEDNN_MAX_CPU_ISA', 'PYTHONHASHSEED'):
        options.extend(['-e', f'{name}={os.environ[name]}'])
    mounts = [(args.script.parent, '/grade', True), (args.dataset, '/dataset', True),
              (args.lock, '/runtime-lock.json', True), (args.out.parent, '/out', False)]
    for path, target, readonly in mounts:
        options.extend(['--mount', f'type=bind,src={path.resolve()},dst={target}' + (',readonly' if readonly else '')])
    image = json.loads(args.lock.read_text())['image_digest']
    command = [*options, image, 'python3', '-I', '-B', '/grade/replay.py',
               '--request', '/out/' + args.request.name, '--dataset', '/dataset',
               '--lock', '/runtime-lock.json', '--out', '/out/' + args.out.name]
    os.environ['CB_X3_DOCKER_ROLE'] = 'native-replay'
    os.execvp(command[0], command)


if __name__ == '__main__':
    main()
