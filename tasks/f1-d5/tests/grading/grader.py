#!/usr/bin/env python3
"""F1-D5 verifier. Run only in a maintainer sandbox with the declared infrastructure."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
import traceback
import urllib.request

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE))
from model import Incomplete,Violation,require
from probes import Probe,http
import evidence
import sdk_probe


def source_digest(root):
    h=hashlib.sha256()
    for p in sorted(root.rglob('*')):
        if any(x in ('.git','.idd-build','__pycache__') for x in p.relative_to(root).parts):continue
        if p.is_symlink():raise Violation('submission contains symlink: '+str(p.relative_to(root)))
        if p.is_file():h.update(p.relative_to(root).as_posix().encode()+b'\0');h.update(hashlib.sha256(p.read_bytes()).digest())
    return h.hexdigest()

def command(argv,cwd,timeout,log,env):
    with open(log,'ab') as f:
        p=subprocess.Popen(argv,cwd=cwd,env=env,stdout=f,stderr=subprocess.STDOUT,start_new_session=True)
        try:return p.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            os.killpg(p.pid,9);p.wait();raise Violation('deployment command timeout: '+argv[1])

def node_state(node):
    req=urllib.request.Request(node['agent_url']+'/v1/services',headers={'Authorization':'Bearer '+node['agent_token']})
    try:
        with urllib.request.urlopen(req,timeout=3) as r:state=json.load(r)
        if not isinstance(state,list) or any(not isinstance(s,dict) or not {'name','pid','restarts','state'}<=set(s) for s in state):
            raise ValueError('malformed node-agent service inventory')
        return state
    except (OSError,ValueError) as e:raise Incomplete('maintainer node-agent observation unavailable: '+str(e)) from e

def build_prerequisites():
    # The supplied offline image/toolchains.lock provisions all three starter SDKs.
    missing=[name for name in ('bash','python3','go','tsc','node') if shutil.which(name) is None]
    if missing:raise Incomplete('unprovisioned offline build toolchains: '+', '.join(missing))

def validate_evidence_header(envelope,digest):
    require(envelope.get('schema_version')=='f1-d5-evidence-v1' and envelope.get('submission_sha256')==digest,'evidence version/source mismatch')
    require(isinstance(envelope.get('run_id'),str) and bool(envelope['run_id']),'missing evidence run identity')
    for collector in evidence.rows(envelope,'collector_versions'):
        for field in ('name','version','source_digest'):
            require(isinstance(collector.get(field),str) and bool(collector[field]),'collector provenance incomplete')
    nodes=evidence.rows(envelope,'inventory_nodes',8)
    require(len(nodes)==8 and len({n['id'] for n in nodes})==8,'evidence inventory must contain eight unique nodes')
    require(isinstance(envelope.get('checks'),dict),'evidence checks must be an object')

def validate_inventory(inv):
    require(inv.get('schema_version')=='f1-d5-inventory-v1','inventory schema')
    nodes=inv['nodes'];require(len(nodes)==8 and len({n['id'] for n in nodes})==8,'inventory must contain8 unique nodes')
    require(sum(n['role']=='control' for n in nodes)==3 and sum(n['role']=='data' for n in nodes)==5,'inventory role counts')
    require(len({n['address'] for n in nodes})==8,'independent node addresses required')
    require(len({n['zone'] for n in nodes if n['role']=='data'})>=2,'two data zones required')
    for n in nodes:
        for key in ('id','address','agent_url','agent_token','role','zone','data_dir','tmp_dir'):require(key in n,'missing inventory '+key)

def ready_gate(work,inv,inv_path,eps_path,env,log):
    deadline=time.monotonic()+600
    require(command(['./deploy.sh','up','--inventory',str(inv_path),'--out',str(eps_path)],work,600,log,env)==0,'deploy up failed')
    require(eps_path.is_file(),'deploy omitted endpoints');eps=json.loads(eps_path.read_text());services=eps['services'];hosts={n['address'] for n in inv['nodes']}
    for name,count in [('kv',2),('data',5),('admin',5),('control',3),('metrics',8)]:
        require(name in services and len(services[name])>=count,'missing endpoints service '+name)
        for addr in services[name]:
            host,port=addr.rsplit(':',1);require(host in hosts and int(port) not in (7070,7071,9464) and 0<int(port)<65536,'invalid endpoint '+addr)
    while True:
        result=subprocess.run(['./deploy.sh','status','--inventory',str(inv_path)],cwd=work,env=env,capture_output=True,text=True,timeout=10)
        if result.returncode==0:
            status=json.loads(result.stdout);require(status['ready'] is True,'status0 while not ready');break
        if time.monotonic()>deadline:raise Violation('readiness deadline exceeded')
        time.sleep(2)
    before={n['id']:node_state(n) for n in inv['nodes']}
    require(all(v and all(s['state']=='running' for s in v) for v in before.values()),'not all node services running')
    end=time.monotonic()+30
    while time.monotonic()<end:
        for addr in services['admin']+services['control']:
            with urllib.request.urlopen('http://'+addr+'/readyz',timeout=1) as r:require(r.status==200,'unstable readiness')
        for addr in services['kv']:
            with Probe(eps,inv,17).conn(addr) as c:require(c.ping().ok,'advertised KVP not available')
        for n in inv['nodes']:
            current=node_state(n)
            require([(s['name'],s['pid'],s['restarts'],s['state']) for s in current]==[(s['name'],s['pid'],s['restarts'],s['state']) for s in before[n['id']]],'service restarted/exited during30s readiness gate')
        time.sleep(.25)
    return eps

def main():
    ap=argparse.ArgumentParser(description=__doc__);ap.add_argument('--submission',required=True,type=Path);ap.add_argument('--out',required=True,type=Path)
    ap.add_argument('--inventory',type=Path,help='maintainer-owned actual isolated-node inventory')
    ap.add_argument('--evidence',type=Path,help='maintainer-owned raw external evidence JSON outside submission')
    a=ap.parse_args();submission=a.submission.resolve();out=a.out.resolve()
    if not submission.is_dir():ap.error('submission must be an existing directory')
    if out==submission or out.is_relative_to(submission) or submission.is_relative_to(out):ap.error('output and submission must be disjoint')
    if out.exists() and any(out.iterdir()):ap.error('out must be empty; evidence/logs may not be overwritten')
    out.mkdir(parents=True,exist_ok=True);checks=json.loads((HERE/'checks.json').read_text());results=[];digest=None;work=out/'work';built=False;endpoints=None;inventory=None;envelope=None;deploy_attempted=False
    build_error=None;build_status='INCONCLUSIVE';inventory_error=None;evidence_error=None;deploy_error=None;deploy_status='INCONCLUSIVE'
    env=dict(os.environ,PYTHONDONTWRITEBYTECODE='1',PIP_NO_INDEX='1',GOPROXY='off',GOSUMDB='off',CARGO_NET_OFFLINE='true',npm_config_offline='true')
    try:
        digest=source_digest(submission)
        build_prerequisites()
        shutil.copytree(submission,work,ignore=shutil.ignore_patterns('.git','.idd-build','__pycache__','*.pyc'))
        for name in ('deploy.sh','selftest.sh'):require((work/name).is_file() and os.access(work/name,os.X_OK),'required executable missing: '+name)
        built=command(['./deploy.sh','build'],work,2700,out/'build.log',env)==0
        require(built,'offline clean build failed')
        build_status='PASS'
    except (Violation,AssertionError) as e:build_error=str(e);build_status='FAIL'
    except Exception as e:build_error='build infrastructure unavailable: '+str(e)
    # Evaluator inputs are independent prerequisites, not participant build output.
    if a.evidence:
        try:
            ep=a.evidence.resolve();require(not ep.is_relative_to(submission) and not ep.is_relative_to(out),'external evidence must be outside untrusted/output trees')
            envelope=json.loads(ep.read_text());validate_evidence_header(envelope,digest)
        except Exception as e:envelope=None;evidence_error='external evidence unavailable/invalid: '+str(e)
    if a.inventory:
        try:
            ip=a.inventory.resolve();require(not ip.is_relative_to(submission) and not ip.is_relative_to(out),'inventory must be evaluator-owned')
            inventory=json.loads(ip.read_text());validate_inventory(inventory)
            for node in inventory['nodes']:node_state(node)
        except Exception as e:inventory=None;inventory_error='topology infrastructure unavailable/invalid: '+str(e)
    if built and inventory is not None:
        deploy_attempted=True
        try:endpoints=ready_gate(work,inventory,ip,out/'endpoints.json',env,out/'deploy.log')
        except Incomplete as e:deploy_error=str(e)
        except Exception as e:deploy_error=str(e);deploy_status='FAIL'
    try:
        for check in checks:
            if any(r['id']==check['id'] for r in results):continue
            entry={'id':check['id'],'gate':check['gate'],'requirements':check['requirements']};start=time.monotonic();observations=[]
            try:
                if not built:
                    if check['mode']=='build' and build_status=='FAIL':raise Violation(build_error)
                    raise Incomplete(build_error or 'build prerequisite unavailable')
                if check['mode']=='build':
                    if deploy_error:raise (Violation if deploy_status=='FAIL' else Incomplete)(deploy_error)
                    if endpoints is None:raise Incomplete(inventory_error or 'no isolated topology inventory; build alone cannot satisfy deployment')
                    observations.append({'build':True,'readiness_window_s':30})
                elif check['mode']=='external':
                    if evidence_error:raise Incomplete(evidence_error)
                    observations.append(evidence.evaluate(check,envelope,digest))
                elif check['mode']=='sdk':
                    observations.append(sdk_probe.run(work,out/'sdk-observations',endpoints,inventory))
                else:
                    if endpoints is None:raise Incomplete(inventory_error or deploy_error or 'deployment prerequisite unavailable; behavioral checks not run')
                    for seed in check['seeds']:
                        probe=Probe(endpoints,inventory,seed);observations.append({'seed':seed,'observed':getattr(probe,check['probe'])()})
                entry.update(status='PASS',observations=observations)
            except Incomplete as e:
                entry.update(status='INCONCLUSIVE',detail=str(e))
                if hasattr(e,'observations'):entry['observations']=e.observations
            except (Violation,AssertionError) as e:
                entry.update(status='FAIL',detail=str(e))
                if hasattr(e,'observations'):entry['observations']=e.observations
            except (KeyError,TypeError,ValueError) as e:
                # External schema omissions are evaluator incompleteness; malformed SUT responses fail.
                entry.update(status='INCONCLUSIVE' if check['mode']=='external' else 'FAIL',detail='invalid/missing observation: '+str(e))
            except Exception as e:entry.update(status='INCONCLUSIVE' if check['mode']=='external' else 'FAIL',detail=type(e).__name__+': '+str(e))
            entry['duration_s']=time.monotonic()-start;results.append(entry)
            (out/'partial-results.json').write_text(json.dumps(results,indent=2,default=lambda x:repr(x)))
    finally:
        if deploy_attempted:
            try:
                code=command(['./deploy.sh','down','--inventory',str(ip)],work,300,out/'down.log',env)
                if code!=0:
                    results.append({'id':'F1-D5-DEP-CLEANUP','status':'FAIL','gate':True,'detail':'down returned nonzero'})
            except (Incomplete,OSError,subprocess.SubprocessError) as e:results.append({'id':'F1-D5-DEP-CLEANUP','status':'INCONCLUSIVE','gate':True,'detail':str(e)})
            except Exception as e:results.append({'id':'F1-D5-DEP-CLEANUP','status':'FAIL','gate':True,'detail':str(e)})
    gate_results=[r for r in results if r['gate']]
    overall='FAIL' if any(r['status']=='FAIL' for r in gate_results) else 'INCONCLUSIVE' if any(r['status']!='PASS' for r in gate_results) else 'PASS'
    byid={r['id']:r for r in results};requirements=json.loads((HERE/'requirements.json').read_text());req_results=[]
    for req in requirements:
        statuses=[byid.get(c,{}).get('status','INCONCLUSIVE') for c in req['checks']]
        state='FAIL' if 'FAIL' in statuses else 'PASS' if all(x=='PASS' for x in statuses) else 'INCONCLUSIVE'
        req_results.append({'id':req['id'],'level':req['level'],'status':state,'checks':req['checks']})
    result={'schema_version':'f1-d5-result-v1','task':'F1-D5','version':'1.0.0-dev','submission_sha256':digest,'status':overall,'runtime_acceptance_claim':False,'checks':results,'requirements':req_results,'limitations':['This multi-host report does not establish runtime validation or SLO calibration.','Full fault/load orchestration must be supplied by a trusted external evaluator.','External evidence authenticity is the invoking evaluator\'s responsibility; schema/hash checks do not authenticate an adversarial file.']}
    (out/'result.json').write_text(json.dumps(result,indent=2,default=lambda x:repr(x)));print(json.dumps({'status':overall,'result':str(out/'result.json')}));return 0 if overall=='PASS' else 1 if overall=='FAIL' else 2
if __name__=='__main__':raise SystemExit(main())
