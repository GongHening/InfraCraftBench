# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Rollout controller and per-chunk source tracker. Control messages contain no weight bytes."""
from collections import Counter, defaultdict
import json
import random
import threading
import time
import uuid

from bramble_loader.manifest import CHUNK, MODEL, VERSION, valid, validate, canonical
from common import App, ApiError, Metrics, request, require

TERMINAL = {'completed','rolled_back','failed'}


class Controller(App):
    def __init__(self, inv):
        self.cfg = inv['controller']
        self.cluster = inv['cluster_id']
        self.nodes = [n['id'] for n in inv['nodes']]
        self.reports = {n:{'active':{},'states':{},'t':0,'releases':[]} for n in self.nodes}
        self.lock = threading.RLock()
        self.rollouts = {}
        self.sources = defaultdict(set)
        self.outstanding = defaultdict(dict)  # (root, receiver) -> digest -> (serving peer, assigned at)
        self.claims, self.assigned = {}, Counter()
        self.metrics = Metrics()
        for result in TERMINAL:
            self.metrics.add('bramble_rollouts_total',0,result=result)

    def event(self,r,kind,node=None,detail=None):
        hook = self.cfg.get('event_webhook')
        if not hook:
            return
        payload = canonical({'schema':'bramble-event-v1','event_id':uuid.uuid4().hex,'cluster_id':self.cluster,
                             'type':kind,'rollout':r['id'],'model':r['model'],'root':r['root'],'node':node,
                             'time_ms':time.time_ns()//1000000,'detail':detail or {}})
        def deliver():
            end = time.monotonic()+310
            while time.monotonic()<end:
                try:
                    status,_ = request('POST',hook,payload,timeout=5)
                    if 200<=status<300:
                        return
                except OSError:
                    pass
                time.sleep(0.5)
        threading.Thread(target=deliver,daemon=True).start()

    def state(self,r,state,event=None):
        if r['state']==state:
            return
        r['state']=state
        if state in TERMINAL:
            self.metrics.add('bramble_rollouts_total',result=state)
        if event:
            self.event(r,'rollout.'+event)

    def snapshot(self,r):
        return {k:v for k,v in r.items() if not k.startswith('_')}

    def tick(self,r):
        if r['state'] in TERMINAL:
            return
        rows = r['nodes']
        if r['state']=='aborting':
            if all(x['state']=='rolled_back' for x in rows):
                self.state(r,'rolled_back','rolled_back')
            return
        if r['state']=='canary' and all(x['state']=='active' for x in rows if x['id'] in r['canary']):
            self.state(r,'soaking')
        if r['state']=='soaking' and set(r['_healthy'])==set(r['canary']):
            if r['_soak_start'] is None:
                r['_soak_start']=time.monotonic()
            if time.monotonic()-r['_soak_start']>=r['soak_seconds']:
                self.state(r,'distributing','canary_passed')
        if r['state']=='distributing' and all(x['state']=='active' for x in rows):
            self.state(r,'completed','completed')

    def create(self,h):
        body=h.json_body()
        model,version=body.get('model'),body.get('version')
        require(valid(MODEL,model) and valid(VERSION,version))
        strategy=body.get('strategy','canary')
        canary=body.get('canary',self.nodes[:2]) if strategy=='canary' else []
        soak=body.get('soak_seconds',30)
        require(strategy in ('canary','all') and isinstance(canary,list) and all(n in self.nodes for n in canary)
                and (strategy=='all' or canary) and len(set(canary))==len(canary) and type(soak) is int and 0<=soak<=3600)
        try:
            status,raw=request('GET',f"{self.cfg['origin_url'].rstrip('/')}/v1/models/{model}/versions/{version}/manifest?format=v2")
        except OSError as exc:
            raise ApiError(502,'ORIGIN_UNAVAILABLE') from exc
        if status in (404,409):
            raise ApiError(status,'NOT_FOUND' if status==404 else 'NOT_SEALED')
        require(status==200,502,'ORIGIN_UNAVAILABLE')
        try:
            m=validate(raw)
        except ValueError as exc:
            raise ApiError(502,'ORIGIN_UNAVAILABLE') from exc
        with self.lock:
            require(not any(r['state'] not in TERMINAL and r['model']==model for r in self.rollouts.values()),409,'ROLLOUT_ACTIVE')
            ident='r-'+str(len(self.rollouts)+1)
            r={'id':ident,'root':m['merkle_root'],'model':model,'version':version,'strategy':strategy,'soak_seconds':soak,
               'canary':canary,'created_ms':time.time_ns()//1000000,'state':'canary' if strategy=='canary' else 'distributing',
               'previous_root':{n:self.reports[n]['active'].get(model) for n in self.nodes},
               'nodes':[{'id':n,'state':'pending','active':False,'bytes':0,'role':'canary' if n in canary else 'bulk'} for n in self.nodes],
               '_healthy':set(),'_soak_start':None}
            self.rollouts[ident]=r
            h.reply(201,self.snapshot(r))
            self.event(r,'rollout.started')

    @staticmethod
    def authorized(r,n):
        return r['state']=='distributing' or (r['state'] in ('canary','soaking') and n in r['canary'])

    def heartbeat(self,b):
        n=b['node']; require(n in self.reports)
        self.reports[n] = dict(b,t=time.monotonic())
        actions=[]
        for r in self.rollouts.values():
            if r['state'] in TERMINAL:
                continue
            root,model=r['root'],r['model']
            row=next(x for x in r['nodes'] if x['id']==n)
            st=b['states'].get(root,{}) if self.authorized(r,n) or r['state']=='aborting' else {}
            row['active']=(b['active_rollout'].get(model)==r['id'] and b['active'].get(model)==root
                           and st.get('state')=='published')
            if r['state']=='aborting':
                if r['id'] in b.get('cancelled',[]) and b['active'].get(model)==r['previous_root'][n]:
                    row['state']='rolled_back'
            elif row['active']:
                row['state']='active'
            elif st:
                row['state']=st['state']
            row['bytes']=st.get('bytes',0)
            self.tick(r)
            if r['state'] in TERMINAL:
                continue
            allowed = self.authorized(r,n)
            actions.append({'rollout':r['id'],'model':model,'version':r['version'],'root':root,'previous':r['previous_root'][n],
                            'action':'abort' if r['state']=='aborting' else ('fetch' if allowed else 'announce')})
        return {'actions':actions}

    def source(self,b,r):
        n,digest=b['node'],b['digest']
        key=(r['root'],digest)
        known=self.sources[key]
        known.discard(b.get('missing'))
        # A verification or a retry ends the last assignment for this chunk.
        # Source selection is serialized with the other worker's assignment.
        pending=self.outstanding[r['root'],n]
        pending.pop(digest,None)
        if b.get('verified'):
            known.add(n)
            self.claims.pop(key,None)
            return {}
        candidates=known-{n}-set(b.get('avoid',[]))
        if candidates:
            # Prefer a responsive peer and spread simultaneous reads. These
            # preferences never remove the last peer or trigger origin traffic.
            now=time.monotonic()
            deferred=b.get('defer',{})
            busy={p for p,_ in pending.values()}
            pool=candidates-set(deferred)-busy
            if not pool and candidates.intersection(deferred):
                # No idle preferred source. A pending assignment can deliver
                # at most one chunk in the time elapsed so far. Compare this
                # upper bound with verified rates from the same receiver.
                rates={p:deferred.get(p,float('inf')) for p in candidates}
                for p,started in pending.values():
                    if p in rates and now>started:
                        rates[p]=min(rates[p],CHUNK/(now-started))
                best=max(rates.values())
                pool={p for p,v in rates.items() if v==best}
            chosen=min(pool or candidates,key=lambda p:(self.assigned[r['id'],p],random.random()))
            pending[digest]=(chosen,now)
            self.assigned[r['id'],chosen]+=1
            return {'source':chosen}
        owner,expiry=self.claims.get(key,(None,0))
        if owner is not None and owner!=n and time.monotonic()<expiry:
            return {'source':None}
        self.claims[key]=(n,time.monotonic()+15)
        return {'source':'origin'}

    def handle(self,h,p,q):
        if p==['healthz']:
            return h.reply(200,{'ready':True})
        if p==['v1','rollouts'] and h.command=='POST':
            return self.create(h)
        with self.lock:
            if p==['v1','nodes']:
                return h.reply(200,{'nodes':[{'id':n,'active':b['active'],'releases':b['releases'],'state':'up' if b['t'] else 'down',
                              'last_report_ms':int((time.time()-time.monotonic()+b['t'])*1000) if b['t'] else 0} for n,b in self.reports.items()]})
            if p==['metrics']:
                for r in self.rollouts.values():
                    counts=Counter(x['state'] for x in r['nodes'])
                    for state in ('pending','downloading','blocked','published','active','rolled_back','failed'):
                        self.metrics.set('bramble_rollout_nodes','gauge',counts[state],rollout=r['id'],state=state)
                return h.reply(200,self.metrics.render(),'text/plain; version=0.0.4')
            if p[:1]==['internal'] and h.command=='POST':
                b=h.json_body()
                if p==['internal','heartbeat']:
                    return h.reply(200,self.heartbeat(b))
                if p in (['internal','source'],['internal','blacklist']):
                    # A shared transfer may outlive any one of its subscribers.
                    subscribers=(self.rollouts[rid] for rid in b['rollouts'])
                    r=next((r for r in subscribers if self.authorized(r,b['node'])),None)
                    require(r,409,'TERMINAL')
                    if p==['internal','source']:
                        return h.reply(200,self.source(b,r))
                    self.event(r,'node.peer_blacklisted',b['node'],{'peer':b['peer']})
                    return h.reply(200,{})
            if p==['v1','rollouts']:
                return h.reply(200,{'rollouts':[self.snapshot(r) for r in self.rollouts.values()]})
            require(len(p)>=3 and p[:2]==['v1','rollouts'] and p[2] in self.rollouts,404,'NOT_FOUND')
            r=self.rollouts[p[2]]
            if len(p)==3 and h.command=='GET':
                return h.reply(200,self.snapshot(r))
            if p[3:]==['abort'] and h.command=='POST':
                require(r['state'] not in ('completed','failed'),409,'TERMINAL')
                if r['state']!='rolled_back':
                    self.state(r,'aborting','aborted')
                return h.reply(202,self.snapshot(r))
            if p[3:]==['canary-report'] and h.command=='POST':
                b=h.json_body(); n=b.get('node')
                require(n in r['canary'] and type(b.get('healthy')) is bool)
                require(r['state'] not in TERMINAL,409,'TERMINAL')
                require(any(x['id']==n and x['state'] in ('published','active') for x in r['nodes']),409,'NOT_PUBLISHED')
                if b['healthy']:
                    r['_healthy'].add(n)
                    self.tick(r)
                else:
                    self.state(r,'aborting','aborted')
                return h.reply(200,{'accepted':True})
        raise ApiError(404,'NOT_FOUND')
