"""Collect a traced, network-isolated X3 build. A working build leaves kind-dependent checks undecided."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import subprocess
import tempfile
import time


TRACE = re.compile(rb'\b(?:connect|sendmsg|sendmmsg|sendto)\(.*(?:sa_family=AF_INET6?|ss_family=AF_INET6?)\b')
PROTOCOL = 'x3-driver-v1'
BUILD_LIMIT_S = 3600  # task/interfaces/environment.md


def run(cmd, **kw):
    p = subprocess.run(cmd, check=True, stdout=subprocess.PIPE, text=True, **kw)
    return p.stdout.strip()


def twice(cmd):
    """Run an evaluator container again when it fails once."""
    try:
        return run(cmd)
    except subprocess.CalledProcessError:
        return run(cmd)


def json_file(p):
    return json.loads(p.read_bytes())


def sha(path):
    h = hashlib.sha256()
    with path.open('rb') as f:
        for part in iter(lambda: f.read(1024*1024), b''):
            h.update(part)
    return h.hexdigest()


def save(out, name, obj):
    # Replaced in one step: the grader reads these files after killing a driver that ran out of time.
    p=out/name; temporary=out/(name+'.tmp'); temporary.write_text(json.dumps(obj, indent=2)+'\n'); temporary.replace(p)
    return artifact(out,p)


def artifact(out,p):
    return {'path':p.relative_to(out).as_posix(),'bytes':p.stat().st_size,'sha256':sha(p)}


def inspect_environment(request, out):
    """Check the locked images, wheels and dataset. Every case checks its own cluster."""
    lock_path = Path(request['runtime_lock']); lock=json_file(lock_path)
    runt=lock['image_digest']; builder=lock['builder_image_digest']; node_ref=os.environ['CB_X3_KIND_IMAGE']
    if not node_ref.endswith('@'+lock['kind_node_image_digest']): raise RuntimeError('kind image differs from the lock')
    loaded_node = node_ref
    if local_export := os.environ.get('CB_X3_IMAGE_EVIDENCE'):
        from image_evidence import verify
        loaded_node = os.environ['CB_X3_KIND_NODE_TAG']
        images = verify(json_file(Path(local_export)))
        if images[loaded_node]['host_id'] != lock['kind_node_image_digest']:
            raise RuntimeError('exported kind node digest differs from the lock')
        save(out, 'image-verification.json', images)
    for img in (builder, runt, loaded_node): run(['docker','image','inspect',img,'--format','{{.Id}}'])
    runtime_tag = os.environ.get('CB_X3_RUNTIME_TAG')
    if runtime_tag and run(['docker', 'image', 'inspect', runtime_tag, '--format', '{{.Id}}']) != runt:
        raise RuntimeError('deployment runtime image tag differs from the lock')
    receipt=twice(['docker','run','--rm','--network=none',runt,'python3','-c',
        'import json,hashlib,pathlib; print(json.dumps({p.name.split("-")[0]:hashlib.file_digest(p.open("rb"),"sha256").hexdigest() for p in pathlib.Path("/opt/x3/wheels").glob("*.whl")}))'])
    wheel_hashes={k:json.loads(receipt)[k] for k in ('numpy','torch','safetensors')}
    if wheel_hashes!=lock['wheel_sha256']: raise RuntimeError('runtime wheels differ from lock')
    ds=Path(request['dataset'])/'manifest.json'
    if sha(ds)!=lock['dataset_manifest_sha256']: raise RuntimeError('dataset manifest mismatch')
    return {'runtime_lock_sha256':sha(lock_path),'dataset_manifest_sha256':sha(ds),'observed_wheel_sha256':wheel_hashes,
            'runtime_image_digest':runt,'kind_node_image_digest':lock['kind_node_image_digest'],'clock':'host CLOCK_MONOTONIC',
            'driver_version':'x3-dev-build-v1'}


def inventory(request, nodes):
    template=json_file(Path(__file__).with_name('inventory.template.json'))
    template['runtime_image']=os.environ.get('CB_X3_RUNTIME_TAG','x3-runtime:dev')
    for t in template['tenants']:
        t['api_tokens']=[secrets.token_urlsafe(32)]; t['ostore_credential']=secrets.token_urlsafe(32); t['reward_credential']=secrets.token_urlsafe(32)
    for k in ('admin_tokens','metrics_tokens'): template[k]=[secrets.token_urlsafe(32)]
    if {n['name'] for n in template['nodes']}!={n['name'] for n in nodes if n['role']!='control-plane'}:
        raise RuntimeError('inventory worker names differ from observed nodes')
    return template


def build(request, out, builder, app):
    out, app = out.resolve(), app.resolve()
    # The unprivileged build sees only its private source copy, output and tmpfs.
    # strace and its directory remain root-owned in the builder's PID namespace.
    base=['docker','run','--rm','--network=none','--pids-limit=1024','--cpus=4','--memory=4g','--security-opt=no-new-privileges']
    if os.environ.get('CB_X3_BUILD_CPUS'): base+=['--cpuset-cpus='+os.environ['CB_X3_BUILD_CPUS']]
    twice([*base,builder,'sh','-ec','test ! -s /proc/net/route || test "$(wc -l </proc/net/route)" -eq 1; go version; node --version; python3 -c "import torch,numpy,safetensors"; kubectl version --client; strace -f -qq -e connect -o /tmp/trace true'])
    for attempt in range(2):
        shutil.rmtree(app, ignore_errors=True)
        app.mkdir(); app.chmod(0o777)
        code, duration = run_build(base, builder, Path(request['submission']).resolve(), app, out)
        # 125 without a trace: Docker did not start the container, so build.sh never ran.
        if code != 125 or (out/'build-network.strace').stat().st_size:
            break
    else:
        raise RuntimeError('the builder container could not be started')
    attempts=sum(bool(TRACE.search(line)) for line in (out/'build-network.strace').read_bytes().splitlines())
    tree=[p.relative_to(app).as_posix() for p in sorted(app.rglob('*')) if p.is_file() and not p.is_symlink()]
    return {'exit_code': code, 'duration_s': duration, 'log': artifact(out, out/'build.log'),
            'tree': save(out, 'build-tree.json', tree), 'egress_attempts': attempts,
            'trace': artifact(out, out / 'build-network.strace')}


def run_build(base, builder, src, app, out):
    """Run build.sh once; 124 stands for an expired time limit."""
    with tempfile.TemporaryDirectory(prefix='build-',dir=out.parent) as tmp:
        trace=Path(tmp)/'trace'; trace.mkdir(mode=0o700)
        name='cbx3-build-'+secrets.token_hex(8)
        cmd=[*base,'--name',name,'--cap-add=SYS_PTRACE','--read-only','--tmpfs','/work:rw,exec,size=3g,mode=1777',
             '--mount',f'type=bind,src={src},dst=/source,readonly','--mount',f'type=bind,src={app},dst=/out',
             '--mount',f'type=bind,src={trace},dst=/trace',builder,'sh','-ec',
             'cp -R /source /work/source; chown -R x3build:x3build /work/source; mkdir /work/home; chown x3build:x3build /work/home; '
             'if ! runuser -u x3build -- test -x /usr/local/go/bin/go; then '
             'cp -R /usr/local/go /work/toolchain; chmod -R a+rX /work/toolchain; '
             'export GOROOT=/work/toolchain PATH=/work/toolchain/bin:$PATH; fi; '
             'runuser -u x3build -- go version >&2; cd /work/source; '
             'exec strace -qq -f -e trace=connect,sendmsg,sendmmsg,sendto,exit_group -s 256 -o /trace/net -u x3build env HOME=/work/home TMPDIR=/work/home GOCACHE=/work/home/go bash build.sh all --out /out']
        start=time.monotonic()
        with (out/'build.log').open('wb') as f:
            try:
                code=subprocess.run(cmd,stdout=f,stderr=subprocess.STDOUT,timeout=BUILD_LIMIT_S).returncode
            except subprocess.TimeoutExpired:
                subprocess.run(['docker','kill',name],stdout=f,stderr=subprocess.STDOUT)
                code=124
        duration=time.monotonic()-start
        (out/'build-network.strace').write_bytes((trace/'net').read_bytes() if (trace/'net').is_file() else b'')
    return code, duration
