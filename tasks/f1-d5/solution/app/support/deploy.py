# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Offline artifact packaging and node-agent lifecycle support; no database logic."""
from pathlib import Path
import argparse
import json
import os
import shutil
import subprocess
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[1]

def request(node, method, path, body=None, *, timeout=8):
    req = urllib.request.Request(node['agent_url'] + path, method=method,
        data=None if body is None else json.dumps(body).encode(),
        headers={'Authorization': 'Bearer ' + node['agent_token'], 'Content-Type': 'application/json'})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.load(r)

def launcher(path, text):
    path.write_text(text); path.chmod(0o755)

def build(build_server=None):
    out = ROOT / '.idd-build'
    out.mkdir(exist_ok=True)
    for name in ('bin','sdk/python','sdk/go','sdk/typescript','support','service','task/interfaces'):
        (out/name).mkdir(parents=True,exist_ok=True)
    for helper in ('kvp.py', 'service_clock.py', 'service_clock.cjs'):
        shutil.copy2(ROOT/'support'/helper, out/'support'/helper)
    shutil.copy2(ROOT/'sdk/python/testee.py',out/'sdk/python/testee.py')
    shutil.copy2(ROOT/'task/interfaces/kvp.json',out/'task/interfaces/kvp.json')
    if build_server is None:
        shutil.copy2(ROOT/'service/main.py',out/'service/main.py')
        launcher(out/'bin/server','#!/bin/sh\nexec python3 "$(dirname "$0")/../service/main.py" "$@"\n')
    else:
        build_server(out/'bin/server')
    launcher(out/'sdk/python/sdk-testee','#!/bin/sh\nexec python3 "$(dirname "$0")/testee.py" "$@"\n')
    env=dict(os.environ, GOPROXY='off', GOSUMDB='off', GOTOOLCHAIN='local')
    subprocess.run(['go','build','-trimpath','-o',str(out/'sdk/go/sdk-testee'),'./cmd/sdk-testee'],cwd=ROOT/'sdk/go',env=env,check=True)
    subprocess.run(['tsc','--project','sdk/typescript/tsconfig.json','--outDir',str(out/'sdk/typescript')],cwd=ROOT,check=True)
    launcher(out/'sdk/typescript/sdk-testee','#!/bin/sh\nexec node "$(dirname "$0")/testee.js" "$@"\n')
    (out/'sdk/manifest.json').write_text(json.dumps({'sdks':[{'language':x,'executable':f'sdk/{x}/sdk-testee'} for x in ('python','go','typescript')]}))
    if build_server is None:
        print(json.dumps({'built':True,'service_implemented':False,'note':'Replace starter service; build success is not runtime readiness.'}))
    else:
        print(json.dumps({'built':True,'server':'shardkv'}))

def starter_server_command(node, path, config):
    return ['.idd-build/bin/server','--role',node['role'],'--node',node['id'],'--inventory',str(path),
            '--admin-listen',node['address']+':8000','--listen',node['address']+(':7001' if node['role']=='data' else ':7002'),
            '--sync',config.get('sync','always'),'--capacity-bytes',str(config['capacity_bytes'])]

def main(*, build_server=None, server_command=starter_server_command,
         validate_inventory=None, observe_readiness=None):
    ap=argparse.ArgumentParser(); ap.add_argument('command',choices=['build','up','status','down']);ap.add_argument('--inventory');ap.add_argument('--out')
    a=ap.parse_args()
    if a.command=='build':build(build_server);return
    if not a.inventory:ap.error('--inventory required')
    path=Path(a.inventory).resolve(); inv=json.loads(path.read_text())
    if validate_inventory is not None:
        validate_inventory(inv)
    nodes=inv['nodes']
    if a.command=='up':
        if not a.out:ap.error('--out required')
        # The inventory must be accessible at the same read-only path on every node.
        for n in nodes:
            command=server_command(n,path,inv['config'])
            request(n,'POST','/v1/services',{'name':'storage','command':command,'env':{'PATH':'/usr/local/node/bin:/usr/local/bin:/usr/bin:/bin'},'restart':'never'})
        ds=[n for n in nodes if n['role']=='data']; cs=[n for n in nodes if n['role']=='control']
        eps={'services':{'kv':[n['address']+':7000' for n in ds[:2]],'data':[n['address']+':7001' for n in ds],'admin':[n['address']+':8000' for n in ds],'control':[n['address']+':8000' for n in cs],'metrics':[n['address']+':8000' for n in nodes]}}
        p=Path(a.out);p.parent.mkdir(parents=True,exist_ok=True);tmp=p.with_suffix('.tmp');tmp.write_text(json.dumps(eps));tmp.replace(p)
    elif a.command=='down':
        failures=[]
        for n in nodes:
            try:request(n,'DELETE','/v1/services/storage?grace_ms=5000')
            except urllib.error.HTTPError as e:
                if e.code!=404:failures.append(str(e))
            except OSError as e:failures.append(str(e))
        if failures:raise RuntimeError('; '.join(failures))
    else:
        if observe_readiness is not None:
            services=observe_readiness(nodes)
            ready=all(service['ready'] for service in services)
            print(json.dumps({'ready':ready,'services':services}))
            sys.exit(0 if ready else 1)
        services=[]
        for n in nodes:
            ready=False
            try:
                state=request(n,'GET','/v1/services/storage')
                with urllib.request.urlopen('http://'+n['address']+':8000/readyz',timeout=1) as r:ready=state['state']=='running' and r.status==200
            except (OSError,ValueError):pass
            services.append({'name':'storage','node':n['id'],'ready':ready})
        ready=all(s['ready'] for s in services);print(json.dumps({'ready':ready,'services':services}));sys.exit(0 if ready else 1)

if __name__=='__main__':main()
