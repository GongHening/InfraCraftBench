#!/usr/bin/env python3
"""Tenant HTTP API, worker RPC and metrics for the X3 control pod."""
from __future__ import annotations

import base64
import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import threading
import time
from urllib.parse import parse_qs, unquote, urlencode, urlsplit

from coordinator import ApiError, Coordinator, validate_idempotency_key
from rlrt.storage import ObjectStore, request


def unique(pairs):
    obj={}
    for key,value in pairs:
        if key in obj: raise ValueError('duplicate key')
        obj[key]=value
    return obj


def cursor(value, tenant, secret, decode=False):
    try:
        if decode:
            data=base64.b64decode(value,validate=True); mac,data=data[:32],data[32:]
            if not hmac.compare_digest(mac,hmac.digest(secret,data,'sha256')): raise ValueError()
            owner,index=json.loads(data)
            if owner!=tenant or type(index) is not int or index<0: raise ValueError()
            return index
        data=json.dumps([tenant,value],separators=(',',':')).encode(); return base64.b64encode(hmac.digest(secret,data,'sha256')+data).decode()
    except (ValueError,TypeError): raise ApiError('INVALID_ARGUMENT','cursor') from None


class Handler(BaseHTTPRequestHandler):
    protocol_version='HTTP/1.1'
    def log_message(self,*_): pass

    def reply(self,status,data,headers=None):
        if not isinstance(data,bytes): data=json.dumps(data,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()
        self.send_response(status); headers=dict(headers or {}); self.send_header('Content-Type',headers.pop('Content-Type','application/json'))
        self.send_header('Content-Length',str(len(data)))
        for k,v in headers.items(): self.send_header(k,str(v))
        self.end_headers(); self.wfile.write(data)

    def body(self):
        try:
            size=int(self.headers.get('Content-Length','0'))
            if not 0<size<=8*1024*1024: raise ValueError()
            return json.loads(self.rfile.read(size).decode('utf-8'),object_pairs_hook=unique,parse_constant=lambda _: (_ for _ in ()).throw(ValueError()))
        except (UnicodeError,ValueError): raise ApiError('INVALID_ARGUMENT','') from None

    def job(self,j):
        doc=self.server.model.public(j); doc['usage']=doc['usage'].copy(); tenant=self.server.model.tenants[j['tenant']]
        if j['epoch']:
            try:
                status,_,data=request(self.server.model.inv['reward_url']+'/v1/usage?'+urlencode({'job_id':j['job_id']}),headers={'Authorization':'Bearer '+tenant['reward_credential']},timeout=2)
                if status==200: doc['usage']['reward_evaluations']=json.loads(data)['billed']
            except OSError: raise ApiError('UNAVAILABLE') from None
        return doc

    def pages(self,kind,tenant,j,q):
        after={'jobs':'cursor','versions':'after','checkpoints':'after','events':'after_seq'}[kind]
        for k,v in q.items():
            if k not in (after,'limit') or len(v)!=1: raise ApiError('INVALID_ARGUMENT',k)
        def number(k,default,low,high):
            if k not in q: return default
            try:
                text=q[k][0]
                if not text.lstrip('-').isascii() or not text.lstrip('-').isdigit(): raise ValueError()
                n=int(text)
                if not low<=n<=high: raise ValueError()
                return n
            except ValueError: raise ApiError('INVALID_ARGUMENT',k) from None
        limit=number('limit',20,1,100); model=self.server.model
        if kind=='jobs':
            start=cursor(q[after][0],tenant,self.server.key,True) if after in q else 0
            jobs=model.call(model.jobs,tenant); items=[self.job(x) for x in jobs[start:start+limit]]
            return {'items':items,'next_cursor':cursor(start+len(items),tenant,self.server.key) if start+len(items)<len(jobs) else None}
        pos=number(after,-1 if kind!='events' else 0,-1,(1<<63)-1)
        if kind=='events':
            rows=model.call(model.items,'SELECT data FROM events WHERE job=? AND seq>? ORDER BY seq LIMIT ?',j['job_id'],pos,limit+1)
            pages=[json.loads(r['data']) for r in rows]; key='seq'
        else:
            rows=model.call(model.items,f'SELECT item FROM {kind} WHERE job=? AND ver>? ORDER BY ver LIMIT ?',j['job_id'],pos,limit+1)
            pages=[json.loads(r['item']) for r in rows]; key='version'
        return {'items':pages[:limit],'next_'+after:pages[limit-1][key] if len(pages)>limit else None}

    def dispatch(self):
        model=self.server.model; path=urlsplit(self.path); segments=[unquote(s) for s in path.path.strip('/').split('/')]; method=self.command
        if path.path in ('/healthz','/readyz') and method=='GET': return 200,{'ready':True},{}
        auth=self.headers.get('Authorization',''); token=auth[7:] if auth.startswith('Bearer ') else ''
        if path.path=='/internal' and method=='POST' and self.server.channel=='rpc':
            if not hmac.compare_digest(token.encode(),self.server.key): raise ApiError('UNAUTHENTICATED')
            return 200,model.call(model.rpc,self.body()),{}
        kind,tenant=self.server.tokens.get(token,(None,None))
        if kind is None: raise ApiError('UNAUTHENTICATED')
        if self.server.channel=='rpc': raise ApiError('PERMISSION_DENIED')
        if path.path=='/metrics':
            if kind!='metrics': raise ApiError('PERMISSION_DENIED')
            if self.server.channel!='metrics' or method!='GET': raise ApiError('NOT_FOUND')
            return 200,model.call(model.metrics),{'Content-Type':'text/plain; version=0.0.4'}
        if self.server.channel!='api': raise ApiError('PERMISSION_DENIED')
        if segments[:2]==['v1','admin']:
            if kind!='admin': raise ApiError('PERMISSION_DENIED')
            if len(segments)==5 and segments[2]=='tenants' and segments[4]=='quota':
                name=segments[3]
                if method=='GET': return 200,dict(model.call(model.quota,name),tenant=name),{}
                if method=='PUT': return 200,model.call(model.set_quota,name,self.body()),{}
            raise ApiError('NOT_FOUND')
        if kind!='tenant': raise ApiError('PERMISSION_DENIED')
        if path.path=='/v1/tenants/self/usage' and method=='GET':
            jobs=model.call(model.jobs,tenant); running=[j for j in jobs if j['state']=='RUNNING']
            return 200,{'tenant':tenant,'active_jobs':sum(j['state'] in ('PENDING','RUNNING') for j in jobs),'rollout_workers':sum(len(j['slots']) for j in running),
                        'buffered_samples_reserved':sum(j['spec']['buffer']['max_samples'] for j in running),'reward_evaluations':sum(self.job(j)['usage']['reward_evaluations'] for j in jobs)},{}
        if segments[:2]!=['v1','jobs']: raise ApiError('NOT_FOUND')
        q=parse_qs(path.query,keep_blank_values=True)
        if len(segments)==2:
            if method=='POST':
                status,body=model.call(model.submit,tenant,self.headers.get('Idempotency-Key'),self.body()); return status,body,{}
            if method=='GET': return 200,self.pages('jobs',tenant,None,q),{}
        if len(segments)<3 or len(segments)>4: raise ApiError('NOT_FOUND')
        job=segments[2]; j=model.call(model.get,job,tenant)
        if len(segments)==3 and method=='GET': return 200,self.job(j),{}
        if len(segments)!=4: raise ApiError('NOT_FOUND')
        op=segments[3]
        if op in ('events','versions','checkpoints') and method=='GET': return 200,self.pages(op,tenant,j,q),{}
        if op in ('cancel','resume') and method=='POST':
            if self.body()!={}: raise ApiError('INVALID_ARGUMENT','')
            return 200,model.call(model.operator,tenant,job,op),{}
        if op == 'staleness' and method == 'PUT':
            key = self.headers.get('Idempotency-Key')
            # Resolve ownership first, then check the key even if the JSON is malformed.
            validate_idempotency_key(key)
            decision = model.call(model.decide, tenant, job, key, self.body())
            return 200, decision, {}
        if op=='generate' and method=='POST':
            rid,ver=model.call(model.add_probe,tenant,job,self.body())
            try:
                deadline=time.monotonic()+120
                while time.monotonic()<deadline:
                    r=model.call(model.row,'SELECT response FROM probes WHERE id=?',rid)
                    if r and r['response'] is not None: return 200,base64.b64decode(r['response']),{'X-Policy-Version':ver}
                    if model.call(model.get,job)['state']!='RUNNING': raise ApiError('FAILED_PRECONDITION')
                    time.sleep(0.03)
                raise ApiError('UNAVAILABLE')
            finally: model.call(model.db.execute,'DELETE FROM probes WHERE id=?',(rid,))
        raise ApiError('NOT_FOUND')

    def serve(self):
        try:
            status,body,headers=self.dispatch()
        except ApiError as e:
            status,body,headers=e.status,e.body,{'Retry-After':'1'} if e.body['error']['code']=='RATE_LIMITED' else {}
            self.close_connection=True
        except (KeyError,ValueError,IndexError,TypeError,RuntimeError) as e:
            import traceback
            traceback.print_exc(); status,body,headers=500,ApiError('INTERNAL').body,{}; self.close_connection=True
        try: self.reply(status,body,headers)
        except (BrokenPipeError,ConnectionResetError): pass
    do_GET=do_POST=do_PUT=do_DELETE=serve


def garbage_collect(model):
    while True:
        task=model.call(model.row,'SELECT * FROM trash ORDER BY rowid LIMIT 1')
        if not task:
            time.sleep(0.25); continue
        j=model.call(model.get,task['job']); store=ObjectStore(model.inv['ostore_url'],model.tenants[j['tenant']])
        try: store.remove(json.loads(task['keys_']))
        except (OSError,ValueError): time.sleep(0.5); continue
        model.call(model.db.execute,'DELETE FROM trash WHERE job=? AND kind=? AND ver=?',(task['job'],task['kind'],task['ver']))


class Server(ThreadingHTTPServer):
    # Accept bursts of concurrent clients at once. With the default listen backlog of 5, an overflowing handshake
    # waits for the kernel's one-second retransmission, so a burst request could reach admission only after earlier
    # Generate requests had finished.
    daemon_threads=True
    request_queue_size=256


def main():
    inv=json.loads(Path(os.environ['RLPOST_INVENTORY']).read_text()); key=Path(os.environ['RLPOST_RPC_TOKEN_FILE']).read_bytes().strip()
    schema=json.loads((Path(__file__).parent/'job.schema.json').read_text()); count=json.loads((Path(inv['mounts']['dataset'])/'manifest.json').read_text())['prompt_count']
    model=Coordinator(inv,os.environ.get('RLPOST_DB','/state/jobs.sqlite3'),schema,count)
    tokens={t:('admin',None) for t in inv['admin_tokens']} | {t:('metrics',None) for t in inv['metrics_tokens']}
    for tenant in inv['tenants']: tokens.update({t:('tenant',tenant['name']) for t in tenant['api_tokens']})
    servers=[]
    for channel,port in [('api',8080),('metrics',9090),('rpc',8081)]:
        server=Server(('0.0.0.0',port),Handler); server.channel=channel
        server.tokens=tokens; server.model=model; server.key=key; servers.append(server)
        threading.Thread(target=server.serve_forever,daemon=True).start()
    threading.Thread(target=garbage_collect,args=(model,),daemon=True).start(); threading.Event().wait()


if __name__=='__main__': main()
