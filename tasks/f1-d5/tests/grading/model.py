"""Independent exact per-key kv-session history checker; never consumes a claimed verdict."""
import base64
import functools

class Incomplete(Exception):
    """The available observation or search budget cannot establish a verdict."""

class Violation(AssertionError):
    pass

def require(condition, message):
    if not condition:raise Violation(message)

def b64(value):
    require(isinstance(value,str),'byte field must be base64 string')
    result=base64.b64decode(value,validate=True)
    require(base64.b64encode(result).decode()==value,'noncanonical base64')
    return result

INDEFINITE = {"UNAVAILABLE", "TIMEOUT", "INTERNAL"}


def check_history(history, initial=None, budget=2_000_000):
    if not history:raise Incomplete('empty operation history')
    initial=initial or {}; by_key={}; ids=set(); tokens={}
    allowed={'OK','NOT_FOUND','VERSION_MISMATCH','OVERLOADED','NO_SPACE','UNAVAILABLE','TIMEOUT','NOT_LEADER','WRONG_SHARD','SESSION_EXPIRED','INTERNAL'}
    for o in history:
        require(o['id'] not in ids,'duplicate history id');ids.add(o['id'])
        require(o['op'] in ('GET','PUT','DELETE'),'unsupported history operation')
        require(o['status'] in allowed,'unknown history status')
        require(type(o['start_ns']) is int and type(o['end_ns']) is int and 0<=o['start_ns']<o['end_ns'],'invalid monotonic interval')
        b64(o['key'])
        if o.get('client_id') is not None:
            token=(str(o['client_id']),str(o['seq']))
            signature=tuple((k,o.get(k)) for k in ('op','key','value','expected','ttl_ms'))
            if token in tokens and tokens[token]!=signature:raise Incomplete('invalid client fixture: token reused with different logical arguments')
            tokens[token]=signature
        if o['op']=='PUT':b64(o['value'])
        if o.get('ttl_ms'):raise Incomplete('TTL histories require the explicit expiry reducer, not a no-expiry model')
        by_key.setdefault(o['key'],[]).append(o)
    ends={o['end_ns'] for o in history}
    if any(o['start_ns'] in ends for o in history):raise Incomplete('equal event timestamps need a strictly ordered recording')
    for key,ops in by_key.items():
        if len(ops)>100:raise Incomplete('exact checker needs <=100 operations per key/block; use more independent keys')
        base=initial.get(key,{'version':'0','value':None})
        version=int(base['version']);value=base['value'];b64(value) if value is not None else None
        predecessors=[]
        for op in ops:
            mask=0
            for j,other in enumerate(ops):
                # An indefinite write may commit after the reply or disconnect.
                # Keep the invocation bound. A later definite session retry
                # still fixes the result and forbids a second application.
                if other['op'] != 'GET' and other['status'] in INDEFINITE:
                    continue
                if other['end_ns'] < op['start_ns']:
                    mask |= 1 << j
            predecessors.append(mask)
        visits=0;all_done=(1<<len(ops))-1
        def result_for(o,v,val):
            if o['op']=='GET':return ('NOT_FOUND',None,None,v,val) if val is None else ('OK',str(v),val,v,val)
            if 'expected' in o and int(o['expected'])!=(v if val is not None else 0):return ('VERSION_MISMATCH',None,None,v,val)
            if o['op']=='DELETE':return ('NOT_FOUND',None,None,v,val) if val is None else ('OK',str(v+1),None,v+1,None)
            return ('OK',str(v+1),None,v+1,o['value'])
        @functools.lru_cache(maxsize=250000)
        def visit(done,v,val,stored):
            nonlocal visits
            visits+=1
            if visits>budget:raise Incomplete('linearization search budget exhausted')
            if done==all_done:return True
            cache=dict(stored)
            for i,o in enumerate(ops):
                bit=1<<i
                if done&bit or predecessors[i]&~done:continue
                observed=o['status']; token=None
                if o.get('client_id') is not None:token=(str(o['client_id']),str(o['seq']))
                saved=cache.get(token) if token else None
                ideal=saved if saved is not None else result_for(o,v,val)[:3]
                nextv,nextval=(v,val) if saved is not None else result_for(o,v,val)[3:]
                if observed in INDEFINITE:
                    if visit(done|bit,v,val,stored):return True
                    if o['op']=='GET':continue
                    new=dict(cache)
                    if token:new[token]=ideal
                    if visit(done|bit,nextv,nextval,tuple(sorted(new.items()))):return True
                    continue
                if observed in ('OVERLOADED','NO_SPACE','NOT_LEADER','WRONG_SHARD'):
                    if visit(done|bit,v,val,stored):return True
                    continue
                if observed=='SESSION_EXPIRED':
                    # Large retention-window checks use a separate ledger. Do not assume an expiry.
                    raise Incomplete('SESSION_EXPIRED requires retention-window evidence')
                if observed!=ideal[0]:continue
                if observed=='OK':
                    if str(o.get('version'))!=ideal[1]:continue
                    if o['op']=='GET' and o.get('result_value')!=ideal[2]:continue
                new=dict(cache)
                if token and o['op']!='GET':new[token]=ideal
                if visit(done|bit,nextv,nextval,tuple(sorted(new.items()))):return True
            return False
        require(visit(0,version,value,()),f'nonlinearizable history for key {key}')
    return {'keys':len(by_key),'operations':len(history)}
