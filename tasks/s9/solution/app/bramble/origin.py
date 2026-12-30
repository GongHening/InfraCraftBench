# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Content-addressed origin. A name changes only in the seal transaction."""
import hashlib
import hmac
import json
from pathlib import Path
import re
import sqlite3
import threading
import time

from bramble_loader.manifest import CHUNK, MODEL, VERSION, NAME, DIGEST, valid, canonical, manifest
from common import App, ApiError, Metrics, durable, require


class Origin(App):
    def __init__(self, inventory):
        cfg = inventory['origin']
        self.token = Path(inventory['admin_token_file']).read_text().rstrip('\r\n')
        self.dir = Path(cfg['data_dir'])
        self.blobs = self.dir/'chunks'
        self.blobs.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(self.dir/'index.sqlite', check_same_thread=False)
        self.db.executescript('''
            CREATE TABLE IF NOT EXISTS versions(model, version, root, drafting, PRIMARY KEY(model,version));
            CREATE TABLE IF NOT EXISTS files(model, version, name, entry, PRIMARY KEY(model,version,name));
            CREATE TABLE IF NOT EXISTS manifests(root PRIMARY KEY, body);
            CREATE TABLE IF NOT EXISTS sealed_chunks(digest PRIMARY KEY);
        ''')
        self.lock, self.rate_lock = threading.RLock(), threading.Lock()
        self.cap, self.next_output = cfg['egress_bytes_per_second'], 0
        self.metrics = Metrics()
        self.metrics.set('bramble_origin_egress_limit_bytes_per_second','gauge',self.cap)
        self.metrics.add('bramble_origin_egress_bytes_total',0,node='unknown')
        self.metrics.declare('bramble_origin_requests_total','counter')

    def write(self, h, data):
        for start in range(0,len(data),65536):
            block = data[start:start+65536]
            if self.cap:
                with self.rate_lock:
                    now = time.monotonic()
                    send = max(now, self.next_output)
                    self.next_output = send + len(block)/self.cap
                time.sleep(max(0,send-now))
            h.wfile.write(block)
            self.metrics.add('bramble_origin_egress_bytes_total',len(block),node=h.node)

    def observed(self,h):
        self.metrics.add('bramble_origin_requests_total',route=h.route,code=str(h.status))

    def admin(self,h):
        h.route = 'admin'
        require(hmac.compare_digest(self.token,h.headers.get('X-Bramble-Admin-Token','')),401,'UNAUTHENTICATED')

    def upload(self,h,model,version,name):
        self.admin(h)
        require(valid(NAME,name) and name != 'MANIFEST.json')
        length = int(h.headers.get('Content-Length','-1'))
        require(length >= 0)
        with self.lock:
            row = self.db.execute('SELECT drafting FROM versions WHERE model=? AND version=?',(model,version)).fetchone()
        if row and not row[0]:
            # A legacy client sends the full request before reading the 409.
            remaining = length
            while remaining:
                discarded = h.rfile.read(min(65536, remaining))
                if not discarded:
                    break
                remaining -= len(discarded)
            raise ApiError(409, 'SEALED')
        # The body arrives outside the lock, so that a slow upload does not hold up downloads.
        digests, whole, remaining = [], hashlib.sha256(), length
        while remaining:
            data = h.rfile.read(min(CHUNK,remaining))
            require(len(data) == min(CHUNK,remaining))
            remaining -= len(data)
            digest = hashlib.sha256(data).hexdigest()
            whole.update(data)
            digests.append(digest)
            dest = self.blobs/digest
            if not dest.exists():
                durable(dest,data)
        entry = {'name':name,'bytes':length,'sha256':whole.hexdigest(),'chunks':digests}
        with self.lock, self.db:
            self.db.execute('INSERT OR IGNORE INTO versions VALUES(?,?,NULL,1)',(model,version))
            drafting, = self.db.execute('SELECT drafting FROM versions WHERE model=? AND version=?',(model,version)).fetchone()
            require(drafting,409,'SEALED')  # it was sealed while the body arrived
            self.db.execute('INSERT OR REPLACE INTO files VALUES(?,?,?,?)',(model,version,name,canonical(entry)))
        return h.reply(201,{k:v for k,v in entry.items() if k != 'chunks'})

    def handle(self,h,p,q):
        verb = h.command
        if p == ['healthz']:
            return h.reply(200,{'ready':True})
        if p == ['metrics']:
            return h.reply(200,self.metrics.render(),'text/plain; version=0.0.4')
        if len(p)==3 and p[0]=='v1' and p[1] in ('chunks','manifests') and verb=='GET':
            token = p[2]
            require(valid(DIGEST,token))
            if p[1]=='chunks':
                h.route = 'chunk'
                path = self.blobs/token
                with self.lock:
                    sealed=self.db.execute('SELECT 1 FROM sealed_chunks WHERE digest=?',(token,)).fetchone()
                require(sealed and path.is_file(),404,'NOT_FOUND')
                return h.reply(200,path.read_bytes(),'application/octet-stream')
            h.route = 'manifest'
            with self.lock:
                row = self.db.execute('SELECT body FROM manifests WHERE root=?',(token,)).fetchone()
            require(row,404,'NOT_FOUND')
            return h.reply(200,row[0])
        require(len(p)>=4 and p[:2]==['v1','models'] and p[3]=='versions',404,'NOT_FOUND')
        model = p[2]
        require(valid(MODEL,model))
        if len(p)==4 and verb=='GET':
            with self.lock:
                rows = list(self.db.execute('SELECT v.version,v.root,m.body FROM versions v LEFT JOIN manifests m ON v.root=m.root WHERE model=? ORDER BY version',(model,)))
            require(rows,404,'NOT_FOUND')
            return h.reply(200,{'model':model,'versions':[{'version':v,'root':r,'sealed':r is not None,
                           'total_bytes':json.loads(b)['total_bytes'] if b else 0} for v,r,b in rows]})
        require(len(p)>=6 and valid(VERSION,p[4]))
        v, action = p[4:6]
        pair = (model,v)
        if verb=='PUT' and action=='files' and len(p)==7:
            return self.upload(h,model,v,p[6])
        if verb=='POST':
            self.admin(h)
        with self.lock:
            row = self.db.execute('SELECT root,drafting FROM versions WHERE model=? AND version=?',pair).fetchone()
            if row is None and verb=='POST' and action=='seal':
                raise ApiError(409,'EMPTY')
            require(row,404,'NOT_FOUND')
            root,drafting = row
            if verb=='POST' and action=='reopen':
                require(root and not drafting,409,'NOT_SEALED')
                with self.db:
                    self.db.execute('UPDATE versions SET drafting=1 WHERE model=? AND version=?',pair)
                return h.reply(200,{'model':model,'version':v,'draft_of':root})
            if verb=='POST' and action=='seal' and drafting:
                files = [json.loads(e) for e, in self.db.execute('SELECT entry FROM files WHERE model=? AND version=? ORDER BY name',pair)]
                require(any(e['chunks'] for e in files),409,'EMPTY')
                m = manifest(model,v,files)
                root = m['merkle_root']
                with self.db:
                    self.db.executemany('INSERT OR IGNORE INTO sealed_chunks VALUES(?)', ((d,) for f in files for d in f['chunks']))
                    self.db.execute('INSERT OR IGNORE INTO manifests VALUES(?,?)',(root,canonical(m)))
                    self.db.execute('UPDATE versions SET drafting=0,root=? WHERE model=? AND version=?',(root,*pair))
            require(root,409,'NOT_SEALED')
            raw, = self.db.execute('SELECT body FROM manifests WHERE root=?',(root,)).fetchone()
        m = json.loads(raw)
        if action=='seal' and verb=='POST':
            return h.reply(200,{'model':model,'version':v,'files':len(m['files']),'root':root,'total_bytes':m['total_bytes']})
        if action=='manifest' and verb=='GET':
            h.route = 'manifest'
            if q.get('format')==['v2']:
                return h.reply(200,raw)
            return h.reply(200,{'files':[{k:v for k,v in e.items() if k!='chunks'} for e in m['files']],
                                'total_bytes':m['total_bytes'],'model':model,'version':v})
        if action=='files' and len(p)==7 and verb=='GET':
            h.route = 'file'
            require(valid(NAME,p[6]) and p[6]!='MANIFEST.json')
            entry = next((e for e in m['files'] if e['name']==p[6]),None)
            require(entry,404,'NOT_FOUND')
            length = entry['bytes']
            start,end,status,headers = 0,length,200,{}
            if 'Range' in h.headers:
                match = re.fullmatch(r'bytes=(\d+)-(\d*)',h.headers['Range'])
                require(match,416,'RANGE_NOT_SATISFIABLE')
                start = int(match[1]); end = min(length,int(match[2])+1) if match[2] else length
                require(start < end,416,'RANGE_NOT_SATISFIABLE')
                status,headers = 206,{'Content-Range':f'bytes {start}-{end-1}/{length}'}
            h.start(status,end-start,'application/octet-stream',headers)
            for i in range(start//CHUNK, (end+CHUNK-1)//CHUNK):
                data = (self.blobs/entry['chunks'][i]).read_bytes()
                h.write_body(data[max(0,start-i*CHUNK):end-i*CHUNK])
            return
        raise ApiError(404,'NOT_FOUND')
