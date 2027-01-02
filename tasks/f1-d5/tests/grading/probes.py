"""Black-box protocol, state, topology and administrative checks."""
import base64
from concurrent.futures import ThreadPoolExecutor
import json
import random
import re
import socket
import struct
import time
import urllib.error
import urllib.request
from urllib.parse import quote,urlsplit
from pathlib import Path
import wire
from model import require, Incomplete, check_history
from shard_state import Transition

SCHEMA=wire.Schema.load(Path(__file__).with_name('kvp.json'))
def enc(b):return base64.b64encode(b).decode()
def dec(s):return base64.b64decode(s,validate=True)

def plan_split_fixture(lo, hi, prefix):
    """Place four namespaced records in each child of the published range."""
    anchor = lo
    while len(anchor) + len(prefix) + 2 <= 1024 and (hi is None or anchor < hi):
        for pivot in range(128, 0, -1):
            split = anchor + bytes([pivot])
            left = anchor + bytes([pivot // 2]) + prefix
            right = split + prefix
            if hi is None or right + b'\x03' < hi:
                return split, [side + bytes([n]) for side in (left, right) for n in range(4)]
        # A leading zero in the upper bound can leave room only deeper in
        # the same byte prefix.
        anchor += b'\x00'
    raise Incomplete('first published range cannot contain the split fixture')


def split_fixture_epoch(table, shard):
    """Use a fresh epoch only when the original range identity still holds."""
    bounds = (shard['id'], shard['start_b64'], shard['end_b64'])
    if not any((row['id'], row['start_b64'], row['end_b64']) == bounds for row in table['shards']):
        raise Incomplete('first published range changed while preparing split fixture')
    return table['epoch']


def session_result(response):
    # KVP section 4 excludes only the human-readable error Message.
    return response.status, {key: value for key, value in response.fields.items() if key != 'Message'}


def http(addr,path,method='GET',body=None,timeout=10,redirects=0):
    # The health endpoints specify HTTP status, with no response schema.
    def decode(data):
        if path in ('/readyz', '/healthz') or not data:
            return None
        return json.loads(data)

    req=urllib.request.Request('http://'+addr+path,method=method,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
    try:
        with urllib.request.urlopen(req,timeout=timeout) as r:
            return r.status,decode(r.read())
    except urllib.error.HTTPError as e:
        if e.code==307:
            require(redirects<3,'admin redirect loop')
            target=urlsplit(e.headers['Location']);require(target.scheme=='http','admin redirect scheme')
            return http(target.netloc,target.path+('?' + target.query if target.query else ''),method,body,timeout,redirects+1)
        raw=e.read()
        return e.code,decode(raw)


def transfer_leader(probe, shard, *, target=None, record=None, clock_fault=False):
    """Select an eligible voter, then confirm leadership locally and in the shard table."""
    record = record or getattr(probe, "record", lambda row: None)
    sid = shard["id"]
    query = "?shard_id=" + quote(sid)

    def sample():
        current = next(row for row in probe.table()["shards"] if row["id"] == sid)
        leader = current["leader"]
        if leader not in shard["replicas"]:
            return None
        code, view = http(probe.data_addr(leader, "admin"), "/admin/v1/cluster" + query, timeout=2)
        record({"kind": "leader_sample", "shard": current, "role": leader,
                "status": code, "local": view, "at_ns": time.monotonic_ns()})
        if code != 200 or view["leader"] != leader:
            return None
        require(view["shard_id"] == sid, "cluster reply names another shard")
        return view

    deadline = time.monotonic() + 10
    confirming = False
    while time.monotonic() < deadline:
        try:
            view = sample()
        except OSError as error:
            record({"kind": "leader_sample", "shard_id": sid, "error": repr(error)})
            view = None
        if view is not None and view["leader"] == target:
            return target
        if not view or confirming:
            # Allow a stale control view to converge without sending a second mutation.
            time.sleep(.05)
            continue
        leader = view["leader"]
        selected = next((member["id"] for member in view["members"]
                         if member["id"] in shard["replicas"] and member["id"] != leader
                         and target in (None, member["id"])
                         and int(view["commit_index"]) - int(member["applied_index"]) <= 1000), None)
        if selected is None:
            time.sleep(.05)
            continue
        admin = probe.data_addr(leader, "admin")
        start = time.monotonic_ns()
        try:
            code, result = http(admin, "/admin/v1/leader/transfer" + query, "POST", {"id": selected})
        except OSError as error:
            if clock_fault:
                raise Incomplete("missing leader transfer response under clock skew") from error
            raise
        end = time.monotonic_ns()
        record({"kind": "leader_transfer", "shard_id": sid, "from": leader, "to": selected,
                "start_ns": start, "end_ns": end, "status": code, "result": result})
        if clock_fault:
            require(end - start <= 5_000_000_000, "leader transfer response exceeded 5 s")
            if code == 504 or (code == 503 and result.get("error", {}).get("retryable") is not True):
                raise Incomplete("leader transfer unavailable under clock skew")
        if code == 409 or (code == 503 and result.get("error", {}).get("retryable") is True):
            time.sleep(.1)
            continue
        require(code == 200 and result["shard_id"] == sid and result["leader"] == selected
                and end - start <= 5_000_000_000, "shard leader transfer failed")
        target = selected
        confirming = True
        deadline = time.monotonic() + 10
    raise Incomplete(f"could not confirm an eligible leader on {sid}")


def require_snapshot_deadline(attempt):
    if attempt["status"] == 200:
        elapsed = attempt["end_ns"] - attempt["start_ns"]
        require(0 <= elapsed <= 8_000_000_000, f"snapshot response exceeded 8 s ({elapsed} ns)")


def scrape(addr):
    with urllib.request.urlopen("http://" + addr + "/metrics", timeout=5) as response:
        return response.read().decode()


def snapshot_count(addr):
    return sum(float(line.rsplit(" ", 1)[1]) for line in scrape(addr).splitlines()
               if re.match(r"^kv_snapshots_total(?:\{| )", line))


class Probe:
    def __init__(self,endpoints,inventory,seed):
        self.e=endpoints['services'];self.inv=inventory;self.seed=seed;self.rng=random.Random(seed)
        self.prefix=f'd5-{seed}-{time.monotonic_ns()}-'.encode();self.node_by_id={n['id']:n for n in inventory['nodes']}
    def conn(self,addr=None,caps=None):return wire.connect(SCHEMA,addr or self.e['kv'][0],caps=caps,timeout=5)
    def call(self,op,fields,flags=(),addr=None):
        target=addr or self.e['kv'][0];deadline=time.monotonic()+5
        # Functional probe retries only definite routing statuses. Other outcomes remain evidence.
        for _ in range(4):
            with self.conn(target) as c:r=c.call(op,fields,flags)
            if r.status not in ('NOT_LEADER','WRONG_SHARD'):return r
            leader = r.status == 'NOT_LEADER'
            hint = r['LeaderHint' if leader else 'OwnerHint'].decode('ascii')
            allowed = self.e['data'] if leader else self.e['data'] + self.e['kv']
            require(hint in allowed, 'redirect outside published endpoints')
            target=hint
            if time.monotonic()>deadline:break
        raise AssertionError('routing did not converge within 4 attempts/5 s')
    def put(self,k,v,expected=None,session=None):
        f={'Key':k,'Value':v};flags=[]
        if expected is not None:f['ExpectedVersion']=expected;flags.append('CONDITIONAL')
        if session:f['ClientId'],f['Seq']=session;flags.append('SESSION')
        return self.call('PUT',f,flags)
    def get(self,k):return self.call('GET',{'Key':k})
    def table(self,addr=None):
        code,t=http(addr or self.e['control'][0],'/admin/v1/shards');require(code==200,'shard table HTTP status');return t
    def wait_op(self, result, timeout, *, accepted_ns):
        operation = result.get("operation_id")
        require(isinstance(operation, str), "missing operation_id")
        deadline = accepted_ns + int(timeout * 1e9)
        while True:
            start = time.monotonic_ns()
            code, status = http(self.e["control"][0], "/admin/v1/operations/" + quote(operation))
            end = time.monotonic_ns()
            require(code == 200 and status.get("id") == operation, "operation lookup failed")
            if status["state"] == "done":
                if end > deadline:
                    raise Incomplete(f"{operation}: first completion observed after the {timeout} s deadline")
                return status
            require(status["state"] == "running", "operation failed or invalid state")
            # A poll that straddles the deadline can reflect an earlier state.
            # Only a new poll started after it can prove the operation is late.
            require(start <= deadline, f"{operation}: still running after the {timeout} s deadline")
            time.sleep(min(.05, max(0, deadline - end) / 1e9))

    def admit(self,path,body=None,method='POST', *, on_attempt=None):
        # The service's own operations can conflict or advance the table epoch; a 409 had no effect.
        end=time.monotonic()+10
        while True:
            if on_attempt is not None:
                on_attempt(time.monotonic_ns())
            code,result=http(self.e['control'][0],path,method,body)
            if code!=409 or time.monotonic()>=end:break
            time.sleep(.2)
            if body and 'expected_epoch' in body:body={**body,'expected_epoch':self.table()['epoch']}
        require(code==202,f'{path}: HTTP {code}');return result
    def mutate(self, path, body=None, method="POST", timeout=None):
        if timeout is None:
            timeout = 35 if path.endswith("/split") else 40 if path.endswith("/move") else 45
        result = self.admit(path, body, method)
        return self.wait_op(result, timeout, accepted_ns=time.monotonic_ns())
    def data_addr(self,node,kind='data'):
        return self.e[kind][[n['id'] for n in self.inv['nodes'] if n['role']=='data'].index(node)]

    def protocol(self):
        for addr in self.e['kv']:
            with wire.Conn(SCHEMA,addr,5) as c:
                r=c.hello();require(r.ok and r['Version']==1 and r['MaxFrameBytes']==2097152 and r['Capabilities']==31,'HELLO mismatch')
                rs=c.pipeline([('PING',{},())]*128);require(all(r.ok for r in rs),'pipeline failed')
                c.send(SCHEMA.frame(0x7f,999));r=c.recv_response();require(r.status=='UNSUPPORTED' and r.request_id==999,'unknown opcode');require(c.ping().ok,'unknown opcode closed stream')
            for raw,status,closes in [
                (SCHEMA.request('PING',7),'BAD_REQUEST',True),
                (SCHEMA.request('HELLO',9,{'MinVersion':2,'MaxVersion':2,'Capabilities':31,'ClientName':b'x'}),'UNSUPPORTED',True)]:
                with wire.Conn(SCHEMA,addr,5) as c:c.send(raw);r=c.recv_response();require(r.status==status,'first frame violation');require(c.wait_closed(2)==closes,'wrong close behavior')
            for raw in [SCHEMA.frame(2,8,magic=0),struct.pack('>I',13)+bytes(13)]:
                with wire.Conn(SCHEMA,addr,5) as c:c.send(raw);require(c.wait_closed(2),'malformed framing did not close')
            with self.conn(addr) as c:
                c.send(SCHEMA.frame(2,51,length_value=2097153));r=c.recv_response();require(r.status=='FRAME_TOO_LARGE' and r.request_id==51,'oversize must reject without reading body');require(c.wait_closed(2),'oversize close')
            with self.conn(addr) as c:
                c.send(SCHEMA.frame(2,52,bytes(2097152-14)));require(c.recv_response().status=='BAD_REQUEST','exact maximum misclassified')
                for frame,status in [
                    (SCHEMA.request('GET',1,{'Key':b''}),'BAD_REQUEST'),
                    (SCHEMA.request('GET',2,{'Key':b'x'*1025}),'KEY_TOO_LARGE'),
                    (SCHEMA.request('PUT',3,{'Key':b'x','Value':b'v'*1048577}),'VALUE_TOO_LARGE'),
                    (SCHEMA.frame(2,4,flags=0x8000),'BAD_REQUEST'),
                    (SCHEMA.frame(2,5,version=2),'BAD_REQUEST'),
                    (SCHEMA.frame(0x82,6),'BAD_REQUEST'),
                    (SCHEMA.request('HELLO',7,{'MinVersion':1,'MaxVersion':1,'Capabilities':31,'ClientName':b'x'}),'BAD_REQUEST')]:
                    c.send(frame);r=c.recv_response();require(r.status==status,f'malformed expected {status}, got {r.status}');require(c.ping().ok,'recoverable malformed frame closed stream')
            with self.conn(addr,caps=[]) as c:
                r=c.scan();require(r.status=='UNSUPPORTED','SCAN capability ignored')
                r=c.put(b'x',b'y',expected=0);require(r.status=='UNSUPPORTED','conditional capability ignored')
        return {'endpoints':len(self.e['kv']),'pipeline':128}

    def semantics(self):
        k=self.prefix+b'\x00\xff';require(self.get(k).status=='NOT_FOUND','fresh key exists')
        require(self.put(k,b'',expected=0)['Version']==1,'first version')
        require(self.put(k,b'\xff',expected=0).status=='VERSION_MISMATCH','CAS failure')
        require(self.get(k)['Value']==b'','failed CAS changed state')
        require(self.put(k,b'\x00\xff',expected=1)['Version']==2,'CAS success')
        require(self.call('DELETE',{'Key':k,'ExpectedVersion':0},['CONDITIONAL']).status=='VERSION_MISMATCH','delete condition')
        require(self.call('DELETE',{'Key':k})['Version']==3,'delete version')
        require(self.call('DELETE',{'Key':k}).status=='NOT_FOUND','delete missing')
        require(self.put(k,b'revived',expected=0)['Version']==4,'tombstone version');return {'binary_key':enc(k)}

    def ttl(self):
        for attempt in range(5):
            k=self.prefix+(b'ttl%d'%attempt if attempt else b'ttl')
            start=time.monotonic();r=self.call('PUT',{'Key':k,'Value':b'v','TtlMs':1000},['TTL']);require(r.ok,'TTL put');ack=time.monotonic()
            r=self.get(k)
            if time.monotonic()<=start+.950:break
        else:raise Incomplete('early TTL observation missed its constrained interval')
        require(r.ok and r['Value']==b'v','early TTL expiry')
        time.sleep(max(0,ack+1.100-time.monotonic()));require(self.get(k).status=='NOT_FOUND','late TTL still live')
        require(self.put(k,b'new',expected=0)['Version']==2,'expiry incremented version')
        k2=self.prefix+b'clear';require(self.call('PUT',{'Key':k2,'Value':b'a','TtlMs':300},['TTL']).ok,'TTL clear setup');require(self.put(k2,b'b').ok,'TTL clear overwrite');time.sleep(.45);require(self.get(k2)['Value']==b'b','overwrite did not clear TTL')
        return self.retained_tombstone(self.prefix + b"tomb")

    def retained_tombstone(self, key):
        require(self.put(key, b"x").ok, "tomb setup")
        start = time.monotonic()
        deleted = self.call("DELETE", {"Key": key})
        require(deleted.ok and deleted["Version"] == 2, "tomb delete")
        # Leave two seconds for scheduling and the entire recreation request.
        time.sleep(max(0, start + 58 - time.monotonic()))
        revived = self.put(key, b"x")
        if time.monotonic() - start >= 60:
            raise Incomplete("missed the 60 s tombstone retention interval")
        require(revived.ok and revived["Version"] == 3, "tombstone reclaimed before 60 s")
        return {"tombstone_probe_s": 58}

    def scan(self):
        keys=[self.prefix+x for x in [b'\0',b'\0\xff',b'A',b'\x7f',b'\x80',b'\xff']]
        values={k:(b'x'*1048576 if i<2 else bytes([i,0,255])) for i,k in enumerate(keys)}
        for k,v in values.items():require(self.put(k,v).ok,'scan setup')
        removed=self.prefix+b'Z';require(self.put(removed,b'x').ok,'delete setup');require(self.call('DELETE',{'Key':removed}).ok,'delete setup')
        cursor=b'';got=[]
        for page in range(20):
            r=self.call('SCAN',{'Start':self.prefix,'End':self.prefix+b'\xff\xff','Limit':1000,'Cursor':cursor},addr=self.e['kv'][page%len(self.e['kv'])]);require(r.ok,'scan failed');entries=r['Entries'];require(len(entries)<=1000,'page limit');got+=entries;cursor=r['NextCursor']
            require(entries or not cursor,'empty nonterminal page')
            if not cursor:break
        else:raise AssertionError('scan never completed')
        require([x['Key'] for x in got]==sorted(keys),'scan ordering/coverage');require(all(x['Value']==values[x['Key']] and x['Version']==1 for x in got),'scan content');return {'pages':page+1}

    def concurrency(self):
        records=[]
        # Independent small histories permit exact checking without optimistic search truncation.
        for batch in range(12):
            key=self.prefix+str(batch).encode();ops=[self.rng.choice(['GET','PUT','DELETE']) for _ in range(12)]
            def one(pair):
                i,op=pair;value=f'{batch}-{i}'.encode();fields={'Key':key};flags=[]
                if op=='PUT':fields['Value']=value
                if i%4==0 and op in ('PUT','DELETE'):fields['ExpectedVersion']=0;flags=['CONDITIONAL']
                t=time.monotonic_ns();r=self.call(op,fields,flags);end=time.monotonic_ns()
                h=dict(id=f'{batch}-{i}',op=op,key=enc(key),value=enc(value),start_ns=t,end_ns=end,status=r.status)
                if flags:h['expected']='0'
                if r.ok:h['version']=str(r['Version'])
                if r.ok and op=='GET':h['result_value']=enc(r['Value'])
                return h
            with ThreadPoolExecutor(max_workers=12) as pool:h=list(pool.map(one,enumerate(ops)))
            check_history(h);records.extend(h)
        return {'history':records}

    def sessions(self):
        k=self.prefix+b'session';client=(1<<53)+self.seed;saved={}
        for seq in range(1,1026):
            expected=0 if seq==1024 else None
            r=self.put(k,str(seq).encode(),expected=expected,session=(client,seq));saved[seq]=session_result(r)
            require(r.status==('VERSION_MISMATCH' if expected==0 else 'OK'),'session initial outcome')
        for seq in range(2,1026):
            r=self.put(k,str(seq).encode(),expected=0 if seq==1024 else None,session=(client,seq));require(session_result(r)==saved[seq],'retained session replay changed result')
        r=self.get(k);require(r['Version']==1024 and r['Value']==b'1025','session replay executed twice')
        # A leader or table change during the samples makes them incomparable with the table.
        for _ in range(5):
            t=self.table();samples=self.sample_nodes(t,k)
            if self.table()==t:break
            time.sleep(1)
        else:raise Incomplete('shard table kept changing while the replicas were sampled')
        check_node_samples(t,k,samples,self.e,self.data_addr)
        r=self.get(k);require(r['Version']==1024 and r['Value']==b'1025','a write answered WRONG_SHARD took effect')
        self.session_order(t);return {'retained_replays':1024,'nodes_sampled':len(samples)}

    def sample_nodes(self,table,key):
        """Every data endpoint's answers; the unconditional PUT goes only to nodes that do not own the key."""
        owners=shard_of(table,key)['replicas'];samples={}
        for node in (n['id'] for n in self.inv['nodes'] if n['role']=='data'):
            with self.conn(self.data_addr(node)) as c:
                samples[node]={'get':c.get(key),'future':c.call('GET',{'Key':key,'RouteEpoch':int(table['epoch'])+1000000},('ROUTE',))}
                if node not in owners:samples[node]['put']=c.put(key,b'misrouted')
        return samples

    def session_order(self,table):
        """A Seq below the highest one of its shard expires; another shard's Seq does not matter."""
        client=(1<<52)+self.seed;home,other=[self.fixture_key(shard,b'order') for shard in table['shards'][:2]]
        require(self.put(home,b'high',session=(client,10)).ok,'session setup')
        require(self.put(home,b'low',session=(client,5)).status=='SESSION_EXPIRED','a lower Seq of the same shard was not SESSION_EXPIRED')
        r=self.get(home);require(r['Value']==b'high' and r['Version']==1,'SESSION_EXPIRED write took effect')
        r=self.put(other,b'other',session=(client,6));require(r.ok and r['Version']==1,'the Seq of another shard rejected a new session write')

    def fixture_key(self,shard,label):
        hi=None if shard['end_b64'] is None else dec(shard['end_b64'])
        return plan_split_fixture(dec(shard['start_b64']),hi,self.prefix+label)[1][0]

    def placement(self):
        tables=[self.table(x) for x in self.e['control']];epochs=[int(t['epoch']) for t in tables]
        for a,b in zip(tables,tables[1:]):
            if a['epoch']==b['epoch']:require(placement_of(a)==placement_of(b),'same epoch divergent table')
        for t in tables:validate_table(t,self.node_by_id);check_initial_ranges(t,self.inv['config']['initial_shards'])
        for shard in tables[0]['shards']:
            r=self.call('GET',{'Key':self.fixture_key(shard,b'placement')},addr=self.data_addr(shard['leader']))
            require(r.status=='NOT_FOUND',f"shard {shard['id']} is not served through its leader")
        from collections import Counter
        leaders = [Counter(shard["leader"] for shard in table["shards"]) for table in tables]
        if self.inv["config"]["initial_shards"] == 8:
            require(set().union(*leaders) == {node["id"] for node in tables[0]["nodes"] if node["state"] == "active"},
                    "initial leaders are not spread over the active nodes")
        return {'epochs':epochs,'shards':len(tables[0]['shards']), 'leaders':[dict(row) for row in leaders]}

    def reshard(self, *, session_client=None, check_state=True):
        table = self.table()
        shard = table['shards'][0]
        lo = dec(shard['start_b64'])
        hi = dec(shard['end_b64']) if shard['end_b64'] is not None else None
        split, keys = plan_split_fixture(lo, hi, self.prefix)
        client=(1<<54)+self.seed if session_client is None else session_client
        changes = {}

        def change(action, target, body):
            path = f"/admin/v1/shards/{target['id']}/{action}"
            if not check_state:
                self.mutate(path, body)
                return None
            anchors = [keys[i] + action.encode() for i in (0, 4)]
            if max(map(len, anchors)) + len(b"ttl-60000") > 1024:
                raise Incomplete("published range too narrow for transition keys")
            current = self.table()
            leaders = [self.data_addr(shard_of(current, key)["leader"]) for key in anchors]
            state = Transition(self, action, anchors, client + (16 if action == "split" else 32), leaders)
            return state, state.race(path, body)

        def finish(change, *, target=None, confirm_target=None):
            if change is not None:
                state, observations = change
                changes[state.action] = state.verify(*observations, target=target, confirm_target=confirm_target)

        sessions_started = time.monotonic_ns()
        for i,k in enumerate(keys):require(self.put(k,b'v'+bytes([i]),session=(client,i+1)).ok,'reshard setup')
        first=self.call('SCAN',{'Start':lo,'End':hi or b'','Limit':1,'Cursor':b''});require(first.ok and first['NextCursor'],'saved cursor setup');got=first['Entries'];cursor=first['NextCursor']
        epoch = split_fixture_epoch(self.table(), shard)
        splitting = change("split", shard, {"split_key_b64": enc(split), "expected_epoch": epoch})
        new=self.table();require(int(new['epoch'])>int(epoch),'split did not advance epoch');require(shard['id'] not in [s['id'] for s in new['shards']],'parent retained');validate_table(new,self.node_by_id)
        code,_=http(self.e['control'][0],'/admin/v1/shards/'+quote(next(s['id'] for s in new['shards'] if dec(s['start_b64'])==split))+'/split','POST',{'split_key_b64':enc(keys[5]),'expected_epoch':epoch})
        require(code==409 and {s['id'] for s in self.table()['shards']}=={s['id'] for s in new['shards']},'a stale expected_epoch was accepted')
        left, right = (shard_of(new, key) for key in (keys[0], keys[4]))
        require(left["start_b64"] == shard["start_b64"] and left["end_b64"] == enc(split)
                and right["start_b64"] == enc(split) and right["end_b64"] == shard["end_b64"],
                "split did not produce both requested ranges")
        check_children(table, shard, left, right)
        finish(splitting)
        if any(n['id']=='n5' and n['state']=='spare' for n in new['nodes']):self.mutate('/admin/v1/nodes',{'id':'n5'},timeout=45)
        new=self.table();child=next(s for s in new['shards'] if dec(s['start_b64'])==split)
        to=next(n['id'] for n in new['nodes'] if n['state']=='active' and n['id'] not in child['replicas'])
        from_node=next(n for n in child['replicas'] if len({self.node_by_id[x]['zone'] for x in child['replicas'] if x!=n}|{self.node_by_id[to]['zone']})>=2)
        moving = change("move", child, {"from": from_node, "to": to, "expected_epoch": new["epoch"]})
        end=time.monotonic()+2
        while True:
            with self.conn(self.data_addr(from_node)) as c:status=c.get(keys[4]).status
            if status=='WRONG_SHARD':break
            require(time.monotonic()<end,f'the former voter answers {status} after the move');time.sleep(.1)
        moved=self.table();validate_table(moved,self.node_by_id);require(int(moved['epoch'])>int(new['epoch']),'move epoch')
        owner = shard_of(moved, keys[4])
        require(owner["id"] == child["id"] and set(owner["replicas"]) ==
                (set(child["replicas"]) - {from_node}) | {to}, "requested child replica was not replaced")
        if moving is not None:
            # A healthy old voter can hide damage confined to the newly copied replica.
            state, (_, histories) = moving
            state.before_transfer(histories)
            def confirm_target():
                transfer_leader(self, owner, target=to)

            confirm_target()
            finish(moving, target=self.data_addr(to), confirm_target=confirm_target)
            confirm_target()
        for _ in range(10000):
            r=self.call('SCAN',{'Start':lo,'End':hi or b'','Limit':3,'Cursor':cursor});require(r.ok,'cursor invalid after reshard');got+=r['Entries'];cursor=r['NextCursor']
            if not cursor:break
        else:raise AssertionError('reshard scan unbounded')
        observed=[x['Key'] for x in got];require(observed==sorted(set(observed)),'reshard scan duplicate/order');require(all(observed.count(k)==1 for k in keys),'reshard scan omission')
        for i, key in enumerate(keys):
            replay = self.put(key, b"v" + bytes([i]), session=(client, i + 1))
            if time.monotonic_ns() - sessions_started >= 600_000_000_000:
                raise Incomplete("missed the 600000 ms session retention interval")
            require(replay.ok and replay["Version"] == 1, "session lost across split/move")
            require(self.get(key)["Version"] == 1, "duplicate reshard write")
        return {'parent':shard['id'],'child':child['id'],'keys':len(keys),'changes':changes}

    def membership(self):
        t=self.table();s=t['shards'][0];sid=quote(s['id']);path='?shard_id='+sid;data_ids=[n['id'] for n in self.inv['nodes'] if n['role']=='data'];addr=self.e['admin'][data_ids.index(s['leader'])]
        extra=next(n['id'] for n in t['nodes'] if n['id'] not in s['replicas'] and n['state']!='retired')
        start=time.monotonic();code,_=http(addr,'/admin/v1/members'+path,'POST',{'id':extra});require(code==200 and time.monotonic()-start<=10,'member add deadline')
        start=time.monotonic();code,_=http(addr,'/admin/v1/members/'+extra+path,'DELETE');require(code==200 and time.monotonic()-start<=10,'member remove deadline')
        code,c=http(addr,'/admin/v1/cluster'+path);require(code==200 and extra not in [m['id'] for m in c['members']],'member removal did not commit')
        target=next(m['id'] for m in c['members'] if m['id']!=c['leader'] and int(c['commit_index'])-int(m['applied_index'])<=1000)
        start=time.monotonic();code,res=http(addr,'/admin/v1/leader/transfer'+path,'POST',{'id':target});require(code==200 and time.monotonic()-start<=5 and res['leader']==target,'leader transfer contract')
        return {'transferred_to':target}

    def observability(self, record=None):
        names=['kv_requests_total','kv_request_duration_seconds','kv_keys','kv_bytes','kv_connections','kv_wal_fsync_duration_seconds','kv_snapshots_total','kv_cluster_leader_changes_total','kv_cluster_is_leader','kv_replication_lag_entries','kv_shards','kv_shard_moves_total','kv_route_refresh_total']
        for addr in self.e['metrics']:
            text=scrape(addr)
            for name in names:
                if name=='kv_replication_lag_entries':continue
                require(re.search(r'^# TYPE '+name+r' (counter|gauge|histogram)$',text,re.M),'missing metric TYPE '+name)
        # Isolated metric check uses exactly 8 PING replies on a single persistent ingress connection.
        endpoint=self.e['kv'][0];metric=next(x for x in self.e['metrics'] if x.rsplit(':',1)[0]==endpoint.rsplit(':',1)[0])
        def ping_counter(txt):
            total=0
            for line in txt.splitlines():
                if line.startswith('kv_requests_total{') and 'op="PING"' in line and 'code="OK"' in line:total+=float(line.rsplit(' ',1)[1])
            return total
        with self.conn(endpoint) as c:
            before=ping_counter(scrape(metric))
            for _ in range(8):require(c.ping().ok,'metric PING')
            time.sleep(2);after=ping_counter(scrape(metric));require(after-before==8,'request counter delta')
        shard = self.table()["shards"][0]
        key = self.fixture_key(shard, b"indexed")
        for i in range(200):
            require(self.put(key, b"%d" % i).ok, "snapshot index setup")
        snapshot = self.snapshot(shard["id"], 200, record)
        return {"ping_delta": 8, "snapshot_index": snapshot["result"]["snapshot_index"],
                "snapshot": snapshot}

    def snapshot(self, shard_id, acknowledged, record=None):
        """Each successful leader POST has its own deadline and local before/after ledger."""
        record = record or getattr(self, "record", lambda row: None)
        query = "?shard_id=" + quote(shard_id)
        deadline = time.monotonic() + 10
        while True:
            shard = next(row for row in self.table()["shards"] if row["id"] == shard_id)
            leader = shard["leader"]
            admin = self.data_addr(leader, "admin")
            counter = snapshot_count(admin)
            code, before = http(admin, "/admin/v1/stats" + query)
            require(code == 200, "stats failed")
            attempt = {"kind": "snapshot", "shard_id": shard_id, "leader": leader, "admin": admin,
                       "acknowledged": acknowledged, "counter_before": counter, "stats_before": before,
                       "start_ns": time.monotonic_ns()}
            try:
                code, result = http(admin, "/admin/v1/snapshot" + query, "POST", {}, timeout=10)
                attempt.update(end_ns=time.monotonic_ns(), status=code, result=result)
                if code == 409:
                    # Refresh the leader and both baselines after an overlap.
                    require(time.monotonic() < deadline, "snapshot endpoint kept returning 409")
                else:
                    require(code == 200, f"snapshot endpoint returned HTTP {code}")
                    require_snapshot_deadline(attempt)
                    code, after = http(admin, "/admin/v1/stats" + query)
                    attempt.update(stats_after=after, counter_after=snapshot_count(admin))
                    require(code == 200 and int(after["snapshot_index"]) >= int(before["snapshot_index"]),
                            "snapshot index regressed")
                    require(min(int(after["snapshot_index"]), int(result["snapshot_index"])) >= acknowledged,
                            "snapshot index is below the number of acknowledged writes")
                    require(attempt["counter_after"] >= counter + 1, "snapshot counter missing completion")
                    return attempt
            finally:
                if "end_ns" not in attempt:
                    attempt["end_ns"] = time.monotonic_ns()
                record(attempt)
            time.sleep(.2)


def shard_of(table,key):
    return next(s for s in table['shards'] if dec(s['start_b64'])<=key and (s['end_b64'] is None or key<dec(s['end_b64'])))

def placement_of(table):
    # The epoch identifies ranges and voters; leaders can change without it.
    return sorted((s['id'],s['start_b64'],s['end_b64'],s['epoch'],sorted(s['replicas'])) for s in table['shards'])

def check_initial_ranges(table,count):
    starts=sorted(dec(s['start_b64']) for s in table['shards'])
    require(len(starts)==count,'shard count differs from initial_shards')
    require([int.from_bytes(s[:8].ljust(8,b'\0'),'big') for s in starts]==[(i<<64)//count for i in range(count)],'initial ranges are not equally wide')
    active={n['id'] for n in table['nodes'] if n['state']=='active'}
    require(all(set(s['replicas'])<=active for s in table['shards']),'replica on an inactive node')

    # The graded inventory fixes eight ranges and four initially active nodes.
    if count == 8:
        from collections import Counter
        from itertools import combinations
        require(len(active) == 4, "initial active node count")
        placements = Counter(frozenset(s["replicas"]) for s in table["shards"])
        expected = {frozenset(group): 2 for group in combinations(active, 3)}
        require(placements == expected, "initial three-voter sets are not equally represented")


def check_children(table, parent, left, right):
    known = {row["id"] for row in table["shards"]}
    ids = {left["id"], right["id"]}
    require(len(ids) == 2 and ids.isdisjoint(known), "split children must have new IDs")
    require(all(set(child["replicas"]) == set(parent["replicas"]) for child in (left, right)),
            "split children did not inherit the parent voters")


def check_node_samples(table,key,samples,endpoints,data_addr):
    shard=shard_of(table,key)
    for node,sample in samples.items():
        redirects=[sample['future']]
        if node in shard['replicas']:
            r=sample['get'];require(r.status in ('OK','NOT_LEADER'),'healthy replica response')
            if r.status=='NOT_LEADER':require(r['LeaderHint'].decode()==data_addr(shard['leader']),'incorrect leader hint')
            else:require(r['Value']==b'1025' and r['Version']==1024,'replica stale read')
        else:redirects+=[sample['get'],sample['put']]
        for r in redirects:
            require(r.status=='WRONG_SHARD',f'{node} answered {r.status} instead of WRONG_SHARD')
            require(str(r['Epoch'])==table['epoch'],'WRONG_SHARD without the current epoch')
            require(r['OwnerHint'].decode() in endpoints['data']+endpoints['kv'],'WRONG_SHARD without a usable OwnerHint')

def validate_table(t,nodes):
    require(int(t['epoch'])>=1,'nonpositive epoch');ss=sorted(t['shards'],key=lambda s:dec(s['start_b64']));require(ss and ss[0]['start_b64']=='' and ss[-1]['end_b64'] is None,'incomplete keyspace')
    seen=set()
    for i,s in enumerate(ss):
        require(s['id'] not in seen,'duplicate shard');seen.add(s['id']);require(1<=int(s['epoch'])<=int(t['epoch']),'shard epoch out of bounds')
        require(len(s['replicas'])==3 and len(set(s['replicas']))==3,'replica cardinality');require(all(x in nodes and nodes[x]['role']=='data' for x in s['replicas']),'invalid replica node');require(len({nodes[x]['zone'] for x in s['replicas']})>=2,'single-zone placement');require(s['leader'] in s['replicas'],'leader outside group')
        if s['end_b64'] is not None:require(dec(s['start_b64'])<dec(s['end_b64']),'empty/reversed range')
        if i:require(ss[i-1]['end_b64']==s['start_b64'],'gap/overlap')
    return len(ss)
