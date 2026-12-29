# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Durable node cache with staged publication and peer-assisted downloads."""
from collections import defaultdict, deque
from concurrent.futures import ThreadPoolExecutor
import hashlib
import http.client
import json
import os
from pathlib import Path
import random
import shutil
import statistics
import threading
import time
import urllib.error
import urllib.request
import uuid

from bramble_loader.manifest import CHUNK, DIGEST, MODEL, VERSION, canonical, chunks, valid, validate
from common import App, ApiError, Metrics, durable, fsync_dir, post, require


def size_under(directory):
    return sum(p.stat().st_size for p in directory.rglob('*') if p.is_file())


def read_part(path, offset, length):
    with path.open('rb') as f:
        f.seek(offset)
        return f.read(length)


class Transfer:
    """One staging tree per root. Only authorized rollouts subscribe to it."""
    def __init__(self, action):
        self.root = action['root']
        self.actions = {action['rollout']: action}
        self.last_rate = {}  # last verified delivery rate per peer for this transfer
        self.stop = threading.Event()


class Node(App):
    def __init__(self,cfg):
        self.cfg, self.id = cfg, cfg['id']
        self.dir = Path(cfg['cache_dir'])
        self.pub, self.staging, self.trash = (self.dir/n for n in ('releases','staging','trash'))
        for path in (self.pub,self.staging,self.trash):
            path.mkdir(parents=True,exist_ok=True)
        self.index = self.dir/'state.json'
        self.state = json.loads(self.index.read_bytes()) if self.index.exists() else {}
        for key in ('active','previous','activation','leases','version','lru'):
            self.state.setdefault(key,{})
        self.lock = threading.RLock()
        self.releases, self.locations, self.jobs, self.cancelled = {},defaultdict(dict),{},set()
        self.blacklist = {}
        self.rates = defaultdict(deque)
        self.metrics = Metrics()
        for source in ('origin','peer'):
            self.metrics.add('bramble_daemon_ingress_bytes_total',0,node=self.id,source=source)
            self.metrics.add('bramble_daemon_chunk_verify_failures_total',0,node=self.id,source=source)
            self.metrics.add('bramble_daemon_retries_total',0,node=self.id,target=source)
        self.metrics.add('bramble_daemon_peer_egress_bytes_total',0,node=self.id)
        self.metrics.set('bramble_daemon_cache_capacity_bytes','gauge',cfg['capacity_bytes'],node=self.id)
        self.recover()

    def save(self):
        durable(self.index,canonical(self.state))

    def recover(self):
        for p in self.trash.iterdir():
            shutil.rmtree(p) if p.is_dir() else p.unlink()
        for path in self.pub.iterdir():
            try:
                m=validate((path/'MANIFEST.json').read_bytes(),path.name)
                if {p.name for p in path.iterdir()}!={'MANIFEST.json',*(f['name'] for f in m['files'])}:
                    raise ValueError('extra or missing files')
                self.verify_files(path,m)
            except (OSError,ValueError):
                os.rename(path,self.trash/path.name); fsync_dir(self.pub)
                shutil.rmtree(self.trash/path.name)
                continue
            root=path.name
            self.releases[root]={'manifest':m,'state':'published','verified':{d for *_,d in chunks(m['files'])},'bytes':m['total_bytes']}
            self.index_locations(root,m,path)

    @staticmethod
    def verify_files(path,m):
        for f in m['files']:
            p=path/f['name']
            if p.is_symlink() or not p.is_file() or p.stat().st_size!=f['bytes']:
                raise ValueError('invalid published file '+str(p))
            whole=hashlib.sha256()
            with p.open('rb') as file:
                for expected in f['chunks']:
                    data=file.read(CHUNK)
                    if hashlib.sha256(data).hexdigest()!=expected:
                        raise ValueError('chunk digest mismatch')
                    whole.update(data)
            if whole.hexdigest()!=f['sha256']:
                raise ValueError('file digest mismatch')

    def index_locations(self,root,m,path):
        for name,offset,length,digest in chunks(m['files']):
            self.locations[digest][root]=(path/name,offset,length)

    def purge_expired(self):
        leases=self.state['leases']; now=time.time()
        for lid in [i for i,l in leases.items() if l['expires'] is not None and l['expires']<=now]:
            del leases[lid]

    def evict(self,needed):
        self.purge_expired()
        protected=set(self.state['active'].values())|set(self.state['previous'].values())|{l['root'] for l in self.state['leases'].values()}
        eligible=sorted((r for r,e in self.releases.items() if r not in protected and e['state']=='published'),
                        key=lambda r:self.state['lru'].get(r,0))
        used=size_under(self.dir)
        for root in eligible:
            if used+needed<=self.cfg['capacity_bytes']:
                break
            e=self.releases.pop(root)
            size=size_under(self.pub/root)
            os.rename(self.pub/root,self.trash/root); fsync_dir(self.pub)
            for digest in e['verified']:
                self.locations[digest].pop(root,None)
            shutil.rmtree(self.trash/root); used-=size
        return used+needed<=self.cfg['capacity_bytes']

    def release_info(self,root):
        e=self.releases.get(root)
        require(e,404,'NOT_FOUND')
        m=e['manifest']; state=e['state']
        return {'model':m['model'],'version':m['version'],'root':root,'state':state,'bytes_on_disk':e['bytes'],
                'total_chunks':sum(len(f['chunks']) for f in m['files']),'verified_chunks':sum(d in e['verified'] for *_,d in chunks(m['files'])),
                'path':str(self.pub/root) if state=='published' else None,'blocked_reason':'NO_SPACE' if state=='blocked' else None,
                'leases':sum(l['root']==root for l in self.state['leases'].values())}

    def report(self):
        while True:
            try:
                with self.lock:
                    b={'node':self.id,'active':dict(self.state['active']),
                       'active_rollout':{m:a.get('rollout') for m,a in self.state['activation'].items()},
                       'states':{r:{'state':e['state'],'bytes':e['bytes']} for r,e in self.releases.items()},
                       'releases':[r for r,e in self.releases.items() if e['state']=='published'],'cancelled':list(self.cancelled)}
                response=post(self.cfg['controller_url'].rstrip('/')+'/internal/heartbeat',b)
                for a in response['actions']:
                    self.action(a)
            except (OSError,ValueError,http.client.HTTPException):
                pass
            time.sleep(.25)

    def action(self,a):
        root,model,rid=a['root'],a['model'],a['rollout']
        with self.lock:
            job=self.jobs.get(root)
            if a['action']=='abort':
                if job:
                    job.actions.pop(rid,None)
                    if not job.actions:
                        job.stop.set()
                current=self.state['activation'].get(model,{})
                if current.get('rollout')==rid:
                    self.state['active'][model]=a['previous']
                    self.state['previous'][model]=root
                    self.state['activation'][model]={'version':current['previous_version']}
                    self.save()
                self.cancelled.add(rid)
                return
            if rid in self.cancelled:
                return
            name=model+'/'+a['version']
            if self.state['version'].get(name)!=root:
                self.state['version'][name]=root
                self.save()
            if a['action']!='fetch':
                return
            if self.releases.get(root,{}).get('state')=='published':
                self.activate(a)
            elif job:
                # Wait for a cancelled worker to leave the staging tree.
                if not job.stop.is_set():
                    job.actions[rid]=a
            else:
                self.jobs[root]=job=Transfer(a)
                threading.Thread(target=self.download,args=(job,),daemon=True).start()

    def control(self,operation,job,**fields):
        with self.lock:
            rollouts=list(job.actions)
        return post(self.cfg['controller_url'].rstrip('/')+'/internal/'+operation,
                    {'node':self.id,'rollouts':rollouts,**fields})

    def receive(self,base,path,source,root):
        req=urllib.request.Request(base.rstrip('/')+path,headers={'X-Bramble-Node':self.id,'X-Bramble-Root':root})
        data=bytearray()
        try:
            try:
                res=urllib.request.urlopen(req,timeout=27)
            except urllib.error.HTTPError as e:
                res=e
            with res:
                length=int(res.headers['Content-Length'])
                for block in iter(lambda:res.read(65536),b''):
                    data.extend(block)
                return (res.status if len(data)==length else 502),data
        except (OSError,ValueError,http.client.HTTPException):
            return 502,data
        finally:
            self.metrics.add('bramble_daemon_ingress_bytes_total',len(data),node=self.id,source=source)

    def download(self,job):
        root,stop=job.root,job.stop
        path=self.staging/root
        try:
            while not stop.is_set():
                status,raw=self.receive(self.cfg['origin_url'],'/v1/manifests/'+root,'origin',root)
                if status==200:
                    break
                if status==404:
                    raise ValueError('pinned manifest unavailable')
                stop.wait(random.uniform(.2,.6))
            if stop.is_set():
                return
            m=validate(raw,root)
            grouped=defaultdict(list)
            for name,offset,length,digest in chunks(m['files']):
                grouped[digest].append((name,offset,length))
            record={'manifest':m,'state':'downloading','verified':set(),'bytes':0}
            with self.lock:
                self.releases[root]=record
            while not stop.is_set():
                with self.lock:
                    needed=m['total_bytes']+len(raw)+4096
                    if path.exists():
                        needed=max(0,needed-size_under(path))
                    if self.evict(needed):
                        path.mkdir(exist_ok=True)
                        for f in m['files']:
                            with (path/f['name']).open('ab') as out:
                                out.truncate(f['bytes'])
                        durable(path/'MANIFEST.json',raw)
                        fsync_dir(self.staging)
                        record['state']='downloading'
                        break
                    record['state']='blocked'
                stop.wait(.25)
            if stop.is_set():
                return
            journal=self.dir/('progress-'+root)
            if journal.exists():
                for digest in set(journal.read_text().splitlines()) & grouped.keys():
                    parts=grouped[digest]
                    if all(hashlib.sha256(read_part(path/n,o,l)).hexdigest()==digest for n,o,l in parts):
                        name,offset,length=parts[0]
                        with self.lock:
                            record['verified'].add(digest); record['bytes']+=sum(l for _,_,l in parts)
                            self.locations[digest][root]=(path/name,offset,length)
            order=list(grouped)
            random.Random(self.id+root).shuffle(order)
            def fetch(digest):
                if digest in record['verified']:
                    self.control('source',job,digest=digest,verified=True)
                    return
                data=self.obtain(job,digest,grouped[digest][0][2])
                if data is None or stop.is_set():
                    return
                for name,offset,length in grouped[digest]:
                    with (path/name).open('r+b',buffering=0) as f:
                        f.seek(offset); f.write(data); os.fsync(f.fileno())
                with self.lock:
                    with journal.open('a') as f:
                        f.write(digest+'\n'); f.flush(); os.fsync(f.fileno())
                    record['verified'].add(digest); record['bytes']+=sum(l for _,_,l in grouped[digest])
                    name,offset,length=grouped[digest][0]
                    self.locations[digest][root]=(path/name,offset,length)
                self.control('source',job,digest=digest,verified=True)
            with ThreadPoolExecutor(max_workers=2) as pool:
                for _ in pool.map(fetch,order):
                    pass
            if stop.is_set():
                return
            self.verify_files(path,m)
            for p in path.iterdir():
                with p.open('rb') as f:
                    os.fsync(f.fileno())
            fsync_dir(path)
            with self.lock:
                if stop.is_set():
                    return
                os.rename(path,self.pub/root); fsync_dir(self.pub); fsync_dir(self.staging)
                self.index_locations(root,m,self.pub/root)
                record['state']='published'
                self.state['lru'][root]=time.time_ns()
                journal.unlink(missing_ok=True)
                for action in job.actions.values():
                    self.activate(action)
        except (OSError,ValueError,http.client.HTTPException) as exc:
            if not stop.is_set():
                print(f'download {root}: {exc}',flush=True)
        finally:
            with self.lock:
                self.jobs.pop(root,None)

    def activate(self,a):
        # A root's manifest records the first seal, not the current model alias.
        model=a['model']
        current=self.state['activation'].get(model,{})
        if current.get('rollout')==a['rollout']:
            return
        self.state['previous'][model]=self.state['active'].get(model)
        self.state['active'][model]=a['root']
        self.state['activation'][model]={'rollout':a['rollout'],'version':a['version'],
                                         'previous_version':current.get('version')}
        self.save()

    def source_preferences(self,job,now):
        # Blacklisted peers are unsafe. A low throughput measurement only
        # affects ranking, since even a slow peer can avoid a duplicate fetch
        # from the origin. Tiny chunks in particular can be latency dominated.
        avoid=[n for n,t in self.blacklist.items() if t>now]
        medians={n:statistics.median(v for t,v in values if t>=now-30) for n,values in self.rates.items()
                 if any(t>=now-30 for t,v in values)}
        # A slow response can outlive the fast samples in the rolling window.
        defer=set()
        for rates in (medians,job.last_rate):
            if len(rates)>1:
                threshold=statistics.median(rates.values())/4
                defer.update(n for n,rate in rates.items() if rate<threshold)
        return avoid,{n:medians[n] if n in medians else job.last_rate[n] for n in defer}

    def obtain(self,job,digest,length):
        root,stop=job.root,job.stop
        failures={}; again=False; missing=None
        with self.lock:
            for location in self.locations.get(digest,{}).values():
                try:
                    data=read_part(*location)
                    if hashlib.sha256(data).hexdigest()==digest:
                        return data
                except OSError:
                    continue
        while not stop.is_set():
            now=time.monotonic()
            with self.lock:
                avoid,defer=self.source_preferences(job,now)
            answer=self.control('source',job,digest=digest,avoid=avoid,defer=defer,missing=missing)
            missing=None; peer=answer.get('source')
            if peer is None:
                stop.wait(.12); continue
            is_origin=peer=='origin'; source='origin' if is_origin else 'peer'
            _,deadline=failures.get(peer,(0,0))
            if stop.wait(max(0,deadline-time.monotonic())):
                return None
            with self.lock:
                if self.blacklist.get(peer,0)>time.monotonic():
                    continue
            if again:
                self.metrics.add('bramble_daemon_retries_total',1,node=self.id,target=source)
            since=time.monotonic()
            status,data=self.receive(self.cfg['origin_url'] if is_origin else self.cfg['peers'][peer],'/v1/chunks/'+digest,source,root)
            # Time the transfer itself, excluding local hashing and lock waits.
            received=time.monotonic()
            if status==200 and len(data)==length and hashlib.sha256(data).hexdigest()==digest:
                if not is_origin:
                    rate=len(data)/max(.000001,received-since)
                    with self.lock:
                        series=self.rates[peer]; end=time.monotonic()
                        job.last_rate[peer]=rate
                        series.append((end,rate))
                        while series and series[0][0]<end-30:
                            series.popleft()
                return data
            if status==404 and not is_origin:
                missing=peer; again=False; continue
            again=True
            if status==200:
                self.metrics.add('bramble_daemon_chunk_verify_failures_total',1,node=self.id,source=source)
                if not is_origin:
                    with self.lock:
                        fresh=self.blacklist.get(peer,0)<=time.monotonic()
                        self.blacklist[peer]=time.monotonic()+301
                    if fresh:
                        self.control('blacklist',job,peer=peer)
            k=failures.get(peer,(0,0))[0]+1
            delay=min(8,.25*2**min(6,k-1))*random.uniform(.55,1.3)
            failures[peer]=(k,time.monotonic()+delay)
        return None

    def handle(self,h,p,q):
        verb=h.command
        if h.server.peer:
            require(len(p)==3 and p[:2]==['v1','chunks'] and verb=='GET',404,'NOT_FOUND')
            digest=p[2]; require(valid(DIGEST,digest))
            with self.lock:
                locations=list(self.locations.get(digest,{}).values())
                for location in locations:
                    try:
                        data=read_part(*location)
                    except OSError:
                        continue
                    if hashlib.sha256(data).hexdigest()==digest:
                        break
                else:
                    raise ApiError(404,'NOT_FOUND')
            h.reply(200,data,'application/octet-stream')
            self.metrics.add('bramble_daemon_peer_egress_bytes_total',len(data),node=self.id)
            return
        with self.lock:
            self.purge_expired()
            if p==['healthz']:
                return h.reply(200,{'node':self.id,'ready':True})
            if p==['metrics']:
                for kind,path in [('published',self.pub),('staging',self.staging)]:
                    self.metrics.set('bramble_daemon_cache_bytes','gauge',size_under(path),node=self.id,kind=kind)
                self.metrics.set('bramble_daemon_leases','gauge',len(self.state['leases']),node=self.id)
                for root in self.releases:
                    info=self.release_info(root)
                    for state in ('total','verified'):
                        self.metrics.set('bramble_daemon_release_chunks','gauge',info[state+'_chunks'],node=self.id,root=root,state=state)
                for peer,t in self.blacklist.items():
                    self.metrics.set('bramble_daemon_peer_blacklisted','gauge',int(t>time.monotonic()),node=self.id,peer=peer)
                return h.reply(200,self.metrics.render(),'text/plain; version=0.0.4')
            if p[:2]==['v1','releases'] and verb=='GET':
                if len(p)==2:
                    return h.reply(200,{'node':self.id,'releases':[self.release_info(r) for r in self.releases]})
                require(len(p)==3 and valid(DIGEST,p[2]))
                return h.reply(200,self.release_info(p[2]))
            if p[:2]==['v1','versions'] and len(p)==4:
                model,version=p[2:]; require(valid(MODEL,model) and valid(VERSION,version))
                root=self.state['version'].get(model+'/'+version); require(root,404,'NOT_FOUND')
                e=self.releases.get(root,{})
                ready=e.get('state')=='published'
                return h.reply(200,{'model':model,'version':version,'root':root,'state':'ready' if ready else 'downloading',
                                    'path':str(self.pub/root) if ready else None})
            if p[:2]==['v1','models'] and p[3:]==['active']:
                model=p[2]; root=self.state['active'].get(model); require(root in self.releases,404,'NOT_FOUND')
                version=self.state['activation'].get(model,{}).get('version') or self.releases[root]['manifest']['version']
                return h.reply(200,{'model':model,'version':version,'root':root,'path':str(self.pub/root),
                                    'previous_root':self.state['previous'].get(model)})
            if p[:2] in (['v1','leases'],['v1','pins']):
                return self.lease(h,p)
        raise ApiError(404,'NOT_FOUND')

    def lease(self,h,p):
        leases=self.state['leases']; pin=p[1]=='pins'
        if h.command=='GET' and len(p)==2 and not pin:
            return h.reply(200,{'leases':[{'lease_id':k,'root':l['root'],'holder':l['holder'],
                              'expires_in_ms':None if l['expires'] is None else max(1,int((l['expires']-time.time())*1000))}
                             for k,l in leases.items()]})
        if h.command=='POST' and len(p)==2:
            b=h.json_body(); holder=b.get('holder'); require(isinstance(holder,str) and holder)
            if pin:
                root=self.state['version'].get(b['model']+'/'+b['version']); lid='pin:'+holder+':'+str(root); ttl=None
            else:
                root=b.get('root'); ttl=b.get('ttl_ms'); require(type(ttl) is int and 5000<=ttl<=600000 and valid(DIGEST,root))
                lid=uuid.uuid4().hex
            require(self.releases.get(root,{}).get('state')=='published',404,'NOT_FOUND')
            leases[lid]={'root':root,'holder':holder,'ttl':ttl,'expires':None if pin else time.time()+ttl/1000}
            self.state['lru'][root]=time.time_ns(); self.save()
            return h.reply(201,{'model':b['model'],'version':b['version'],'holder':holder} if pin else {'root':root,'lease_id':lid,'expires_in_ms':ttl})
        if h.command=='PUT' and len(p)==3 and not pin:
            l=leases.get(p[2]); require(l and l['ttl'] is not None,404,'NOT_FOUND')
            l['expires']=time.time()+l['ttl']/1000; self.save()
            return h.reply(200,{'root':l['root'],'lease_id':p[2],'expires_in_ms':l['ttl']})
        if h.command=='DELETE' and len(p)==3:
            ids=[k for k,l in leases.items() if (pin and l['ttl'] is None and l['holder']==p[2]) or (not pin and k==p[2])]
            require(ids,404,'NOT_FOUND')
            for k in ids:
                del leases[k]
            self.save(); return h.reply(204)
        raise ApiError(404,'NOT_FOUND')
