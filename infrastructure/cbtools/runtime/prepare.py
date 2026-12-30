"""Assemble runtime assets on the grading host; this command runs no experiments."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess

from cbtools.paths import repository_root
from cbtools.common.serialization import load_yaml

REPO=repository_root()
SIM=REPO/'infrastructure/simaccel'
TRACES=('AzureLLMInferenceTrace_conv.csv','AzureLLMInferenceTrace_code.csv','toolagent_trace.jsonl','BurstGPT_3.csv')


def digest(path):
    h=hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda:stream.read(1<<20),b''):
            h.update(block)
    return h.hexdigest()


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--build',action='store_true',help='build the node agent and simulator with the installed host toolchains')
    parser.add_argument('--images',action='store_true',help='build node and SDK runtime images from CB_BUILD_IMAGE')
    parser.add_argument('--traces',type=Path,help='directory containing the four original workload trace files')
    parser.add_argument('--stubs',type=Path,help='additional public gRPC stubs, with one directory per language')
    parser.add_argument('--go',default=os.environ.get('GO','go'))
    parser.add_argument('--out',type=Path,default=REPO/'build/f2-runtime')
    args=parser.parse_args(argv)
    root=args.out.resolve()
    root.mkdir(parents=True,exist_ok=True)
    if args.build:
        # This runtime uses the node agent and simulator. Its node binary lives in infrastructure/build/bin/.
        subprocess.run(['make','build-idnode','build-simaccel',f'GO={args.go}'],cwd=REPO/'infrastructure',check=True)
    copies={SIM/'client/build/libsimaccel.so':'shared/lib/libsimaccel.so',
            SIM/'simtok/build/libsimtok.so':'shared/lib/libsimtok.so',
            SIM/'interfaces/simaccel.h':'shared/include/simaccel.h',
            SIM/'interfaces/simtok.h':'shared/include/simtok.h',
            SIM/'interfaces/simaccel.proto':'shared/proto/simaccel.proto',
            SIM/'client/python/simaccel.py':'shared/python/simaccel.py',
            SIM/'simtok/python/simtok.py':'shared/python/simtok.py',
            SIM/'simtok/vocab/simtok-v0.merges':'shared/share/simtok-v0.merges'}
    for source,relative in copies.items():
        if not source.is_file():
            parser.error(f'missing native asset {source}; use --build on the grading host')
        destination=root/relative
        destination.parent.mkdir(parents=True,exist_ok=True)
        shutil.copy2(source,destination)
    # The committed Go device stubs are public interface code; admin/fabric stubs remain grader-only.
    go_stubs=root/'shared/stubs/go'
    go_stubs.mkdir(parents=True,exist_ok=True)
    for source in (SIM/'daemon/internal/pb/v0').glob('*.go'):
        shutil.copy2(source,go_stubs/source.name)
    if args.stubs:
        if not args.stubs.is_dir():
            parser.error('--stubs must be a directory containing language subdirectories')
        for source in args.stubs.rglob('*'):
            if source.is_symlink() or 'admin' in source.name.lower() or 'simfabric' in source.name.lower():
                parser.error(f'only public device bindings may be installed: {source}')
        shutil.copytree(args.stubs,root/'shared/stubs',dirs_exist_ok=True)
    # The early-depth model store is the public, immutable simulated model layout.
    subprocess.run([str(SIM/'daemon/bin/simaccel-mkstore'),'--root',str(root/'models'),
                    '--models','sim-7b-v1','--scale','8'],check=True)
    if args.traces:
        directory=root/'traces'; directory.mkdir(exist_ok=True)
        hashes={}
        for name in TRACES:
            source=args.traces/name
            if not source.is_file():
                parser.error(f'missing trace: {source}')
            destination=directory/name
            if source.resolve()!=destination.resolve():
                shutil.copyfile(source,destination)
            hashes[name]=digest(destination)
        (directory/'manifest.json').write_text(json.dumps({'version':1,'files':hashes},indent=2)+'\n')
    if args.images:
        build=os.environ.get('CB_BUILD_IMAGE','infracraftbench-build:dev')
        for stage,image in [('node',os.environ.get('CB_NODE_IMAGE','infracraftbench-node:dev')),
                            ('sdk',os.environ.get('CB_SDK_IMAGE','infracraftbench-sdk:local'))]:
            subprocess.run(['docker','build','--build-arg',f'BUILD_IMAGE={build}','--target',stage,
                            '-t',image,'-f',str(REPO/'images/toolchain/f2-runtime.Dockerfile'),str(REPO/'images/toolchain')],check=True)
        network=subprocess.run(['docker','network','inspect','idd-br'],capture_output=True)
        if network.returncode:
            subprocess.run(['docker','network','create','--internal','--subnet','10.77.0.0/24','--gateway','10.77.0.1','idd-br'],check=True)
    files=[*copies.keys(),*list((SIM/'daemon/bin').glob('*')),*list((SIM/'oracle/build').glob('*.so')),
           *list((REPO/'infrastructure/build/bin').glob('*'))]
    manifest={'version':1,'experiment_validated':False,'calibration_validated':False,
              'environment_frozen':False,'files':{str(p.relative_to(REPO)):digest(p) for p in files if p.is_file()},
              'assembled_files':{str(p.relative_to(root)):digest(p) for p in sorted((root/'shared').rglob('*')) if p.is_file()},
              'stub_languages':sorted(p.name for p in (root/'shared/stubs').iterdir() if p.is_dir())}
    (root/'manifest.json').write_text(json.dumps(manifest,indent=2)+'\n')
    print(f'Runtime assembled at {root}; no grading or calibration performed.')
    return 0
