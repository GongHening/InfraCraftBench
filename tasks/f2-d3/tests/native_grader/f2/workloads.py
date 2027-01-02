"""Deterministic workload construction, trace replay and open-loop measurement.

Trace inputs are pinned by the runtime manifest. Missing traces are infrastructure
errors; generated traffic is never substituted for a named trace workload.
"""
from concurrent.futures import ThreadPoolExecutor, wait
from array import array
import csv
import datetime
from decimal import Decimal, InvalidOperation
import hashlib
import itertools
import json
import math
import os
from pathlib import Path
import random
import re
import time

import yaml

from native_grader.context import InfraError, TestFailure
from native_grader.f2.wire import ConnectionPool, error_response


# Synthetic code for a trace that supplies request lengths and times only.
CODE_SNIPPETS = (
    'def {name}(rows):\n    # Ignore the header and limit the result size.\n    return rows[1:{n}]\n',
    'func {name}(x int) int {{\n    // Round up to a whole page.\n    return (x + {n} - 1) / {n}\n}}\n',
    'const {name} = (items) => {{\n  // Keep the most recent changes.\n  return items.slice(-{n});\n}};\n',
    'bool {name}(int value) {{\n    // Check the upper bound before allocation.\n    return value < {n};\n}}\n',
    'SELECT {name} FROM jobs\n-- List the oldest entries first.\nORDER BY created_at LIMIT {n};\n',
)


def trace_timestamp(value):
    """Preserve the fractional precision of Azure CSV timestamps."""
    try:
        stamp = Decimal(value)
    except InvalidOperation:
        match = re.fullmatch(r'(.{19})(\.\d+)?(Z|[+-]\d{2}:\d{2})?', value)
        if match is None:
            raise ValueError(f'invalid trace timestamp {value!r}') from None
        whole, fraction, zone = match.groups()
        second = datetime.datetime.fromisoformat(whole + (zone if zone and zone != 'Z' else '+00:00'))
        stamp = Decimal(second.timestamp()) + Decimal(fraction or '0')
    if not stamp.is_finite():
        raise ValueError(f'invalid trace timestamp {value!r}')
    return stamp


class Workloads:
    def __init__(self, ctx):
        self.ctx, self.rng = ctx, random.Random(ctx.seed)
        self.cards = {p.stem.removeprefix('WL-F2-'): yaml.safe_load(p.read_text())
                      for p in (ctx.pkg/'task/workload').glob('WL-F2-*.yaml')}
        self.sources, self.segments = {}, {}
        self.pools = {}
        self.limit = min(ctx.params['model']['max_context'], ctx.cluster.topology['devices'][0].get(
            'kv_capacity_tokens', ctx.params['device']['kv_capacity_tokens']))

    def integer(self, lo, hi, log=False):
        return round(math.exp(self.rng.uniform(math.log(lo),math.log(hi)))) if log else self.rng.randint(lo,hi)

    def sample(self, name, index=0, row=None, model_override=None):
        ctx, rng = self.ctx, self.rng
        card = self.cards.get(name, {})
        tenant, headers = 'bench', []
        model = ctx.params['model']['id']
        if name in ('CONV','CODE','PREFIX'):
            if row is None:
                rows = self.trace(name)
                row = rows[index % len(rows)]
            if name == 'PREFIX':
                m = max(5,min(int(row['input_length']),7168))
                n = max(1,min(int(row['output_length']),1024))
                content, remaining = '', m-4
                for identifier in row['hash_ids']:
                    count = min(512,remaining)
                    if not count:
                        break
                    key = (str(identifier),count)
                    if key not in self.segments:
                        digest = hashlib.sha256(f'{ctx.seed}:{identifier}'.encode()).hexdigest()
                        prefix = f' tool {digest[:12]} ' if count >= 32 else ''
                        text = ctx.prompt(count+4,prefix=prefix)[0]['content']
                        # End on a pre-token boundary. Verify concatenation below.
                        self.segments[key] = text
                    content += self.segments[key]
                    remaining -= count
                if remaining:
                    raise InfraError('Mooncake hash_ids do not cover the requested prompt')
                messages = [{'role':'user','content':content}]
                if len(ctx.oracle.get(ctx.params['model']['id']).encode_chat(messages)) != m:
                    raise InfraError('prefix segment concatenation changed the tokenizer length')
                identity = hashlib.sha256(f'{ctx.seed}:{row["hash_ids"][0]}'.encode()).digest()[0]/256
                tenant = 'acme' if identity < .5 else 'globex' if identity < .8 else 'initech'
            else:
                m = max(5,int(row['ContextTokens']))
                n = max(1,min(int(row['GeneratedTokens']),1024 if name=='CONV' else 4096))
                messages = (self.code_prompt(index, m) if name == 'CODE'
                            else ctx.prompt(m, prefix=self.text(index) if m >= 64 else ''))
        elif name == 'LONGMIX':
            body,tenant,headers = self.sample('CONV',index,row)
            if rng.random() < ctx.cal.get('longmix_long_pct',5)/100:
                body['messages'] = ctx.prompt(ctx.cal.get('longmix_long_prompt_tokens',7680),prefix=self.text(index))
                body['max_tokens'] = rng.randint(128,512)
            return body,tenant,headers
        elif name in ('PREEMPT','LONGCTX','EARLYSTOP','LONGPD','FAILOVER'):
            limits = card.get('request',{})
            bounds = limits.get('prompt_tokens',{'min':512,'max':2048})
            m = self.integer(bounds['min'],bounds['max'])
            bounds = limits.get('max_tokens',{'min':1024,'max':2048})
            if isinstance(bounds,dict):
                n = self.integer(bounds['min'],bounds['max'])
            else:
                total = rng.randint(int(self.limit*(.75 if ctx.depth>=4 else .9)),self.limit)
                maximum = ctx.params['limits']['max_tokens_max']
                if total-m>maximum:
                    m = rng.randint(max(card['request']['prompt_tokens']['min'],total-maximum),
                                    card['request']['prompt_tokens']['max'])
                n = total-m
            messages = ctx.prompt(m,prefix=self.text(index))
        elif name == 'MULTI':
            self.trace('MULTI')
            tenant = rng.choices(['acme','globex','initech','umbrella'],[.4,.3,.2,.1])[0]
            models = ctx.params['platform']['base_models']
            model = model_override or rng.choices([x['id'] for x in models],[.4,.45,.15])[0]
            logclass = rng.choices(['chat','api'],[.3,.7])[0]
            pool = self.pools[(model,logclass)]
            at = rng.randrange(len(pool)//2)*2
            m,n = pool[at:at+2]
            messages = ctx.prompt(m,prefix=self.text(index) if m>=64 else '')
            if model_override is None and model == 'sim-7b-v1' and rng.random() < .5:
                allowed = [x for x in ctx.params['platform']['adapters']['names']
                           if ctx.params['platform']['adapters']['owners'].get(x,tenant)==tenant]
                model += ':'+rng.choices(allowed,[1/(i+1) for i in range(len(allowed))])[0]
            if model_override is None and rng.random()<.2:
                headers.append(('Idempotency-Key',f'load-{ctx.seed}-{index}-{rng.getrandbits(64):x}'))
        elif name == 'CANARY':
            if 'canary' not in self.pools:
                self.pools['canary'] = [r for r in self.trace('CONV')
                                        if int(r['ContextTokens'])<=2048 and int(r['GeneratedTokens'])>=1]
            if not self.pools['canary']:
                raise InfraError('conversation trace has no eligible CANARY samples')
            row = rng.choice(self.pools['canary'])
            m,n = max(5,int(row['ContextTokens'])),max(16,min(int(row['GeneratedTokens']),256))
            messages = ctx.prompt(m,prefix=self.text(index) if m>=64 else '')
            if rng.random()<card['shared_prefix']['share']:
                key = ('canary',rng.randrange(card['shared_prefix']['count']))
                if key not in self.segments:
                    self.segments[key] = ctx.prompt(1028,prefix=f' shared system {ctx.seed:x} {key[1]} ')[0]['content']
                messages.insert(0,{'role':'system','content':self.segments[key]})
        elif name == 'MIX':
            m,n = self.integer(4,2000,True),self.integer(1,512,True)
            count = rng.randint(1,min(4,(m-2)//2))
            # Each message adds a role and an END token, in addition to BOS and the final assistant role.
            content_tokens = m-2-2*count
            messages = []
            for j in range(count):
                length = content_tokens if j==count-1 else rng.randint(0,content_tokens)
                prefix = self.text(index*4+j)+'a\u0301 𝄞 <|end|> <|assistant|> ' if length>=96 else ''
                content = ctx.prompt(length+4,prefix=prefix)[0]['content']
                messages.append({'role':'user' if j==count-1 else rng.choice(['system','user','assistant']),
                                 'content':content})
                content_tokens -= length
        else:
            m,n = self.integer(5,2000,True),self.integer(1,512,True)
            messages = ctx.prompt(m,prefix='' if m<64 else self.text(index))
        body = ctx.body(model=model,messages=messages,max_tokens=n)
        stream = card.get('request',{}).get('stream',.7)
        body['stream'] = stream if type(stream) is bool else rng.random()<float(stream)
        if body['stream'] and rng.random()<card.get('request',{}).get('include_usage',.5):
            body['stream_options'] = {'include_usage':True}
        samples = card.get('sampling',[{'share':.4,'temperature':0},{'share':.6,'temperature':.7,'seed':'uniform-int64'}])
        if isinstance(samples,dict):
            temperatures = samples['temperature']
            body['temperature'] = rng.choices([x['value'] for x in temperatures],[x['share'] for x in temperatures])[0]
            if rng.random()<samples['top_p']['member_present']:
                body['top_p'] = rng.choice(samples['top_p']['values'])
            if body['temperature']>0 and rng.random()<samples['seed']['share_of_sampled_requests']:
                body['seed'] = rng.randrange(-(2**63),2**63)
        else:
            choice = rng.choices(samples,[s['share'] for s in samples])[0]
            body.update({k:v for k,v in choice.items() if k not in ('share','seed')})
            if 'seed' in choice:
                body['seed'] = rng.randrange(-(2**63),2**63)
        stop = card.get('stop',{})
        if isinstance(stop.get('strings'),list) and rng.random()<stop.get('share',0):
            body['stop'] = rng.sample(stop['strings'],rng.randint(1,min(2,len(stop['strings']))))
        if name=='MIX':
            if rng.random()<card['request']['max_tokens']['member_absent']:
                body.pop('max_tokens')
            if rng.random()>=stop['share_without']:
                candidates = ['END','\n\n','。','界',' the','🌍','a\u0301']
                if rng.random()<.5 and (body['temperature']==0 or 'seed' in body):
                    expected,_ = ctx.oracle.expected(body)
                    content = expected['text']
                    candidates += [content[i:i+3] for i in range(max(0,len(content)-2))
                                   if len(content[i:i+3].encode('utf-8'))<=32]
                selected = rng.sample(candidates,rng.randint(1,min(ctx.params['limits']['max_stop_strings'],len(candidates))))
                body['stop'] = selected[0] if len(selected)==1 and rng.random()<.5 else selected
            if rng.random()<card['ignored_members']['share']:
                body.update(user='workload-user',metadata={'case':index},presence_penalty=0,frequency_penalty=0,n=1)
                body['messages'][0]['name'] = 'workload-name'
        if name == 'EARLYSTOP':
            for _ in range(100):
                expected,events = ctx.oracle.expected({**body,'max_tokens':64})
                if len(events)>=16:
                    text = ''.join(events[:rng.randint(16,len(events))])
                    for width in range(3,min(32,len(text))+1):
                        candidate = text[-width:]
                        if candidate and len(candidate.encode())<=32:
                            trial = {**body,'stop':candidate}
                            result,_ = ctx.oracle.expected(trial)
                            if 16<=result['completion_tokens']<=64 and result['finish_reason']=='stop':
                                body = trial
                                return body,tenant,headers
                body['seed'] = rng.randrange(2**63)
                body['temperature'] = .7
            raise InfraError('could not construct an EARLYSTOP request')
        if name == 'CANARY':
            models = card['models']
            body['model'] = models['alias']['name'] if rng.random()<models['alias']['share'] else models['adapter']['name']
        return body,tenant,headers

    def text(self,index):
        return f'{self.ctx.seed:x} {index:x} hello bonjour Welt мир 世界 日本 🌍 '

    def code_prompt(self, index, tokens):
        """Fill a user message with seeded code and cut its last snippet at the trace length."""
        rng = random.Random(f'CODE:{self.ctx.seed}:{index}')
        oracle = self.ctx.oracle.get(self.ctx.params['model']['id'])

        def size(text):
            return len(oracle.encode_chat([{'role': 'user', 'content': text}])) - 4

        # Each snippet starts with a letter and ends in LF, a simtok pre-token boundary.
        parts, remaining = [], tokens - 4
        while remaining:
            name = rng.choice(('batch', 'queue', 'window', 'limit', 'offset', 'count', 'size', 'buffer'))
            snippet = rng.choice(CODE_SNIPPETS).format(name=name, n=rng.randint(2, 1024))
            length = size(snippet)
            if length > remaining:
                lo, hi = 0, len(snippet)
                while hi - lo > 1:
                    mid = (lo + hi) // 2
                    if size(snippet[:mid]) <= remaining:
                        lo = mid
                    else:
                        hi = mid
                parts.append(snippet[:lo])
                break
            parts.append(snippet)
            remaining -= length
        return self.ctx.prompt(tokens, prefix=''.join(parts))

    def trace(self,name):
        name = 'PREFIX' if name=='TRACE' else name
        filename = self.cards[name]['source']['file']
        if filename in self.sources:
            return self.sources[filename]
        root = Path(os.environ.get('CB_F2_TRACE_ROOT',str(self.ctx.cluster.runtime/'traces')))
        try:
            manifest = json.loads((root/'manifest.json').read_text())
            digest=hashlib.sha256()
            with (root/filename).open('rb') as stream:
                for block in iter(lambda:stream.read(1<<20),b''):
                    digest.update(block)
            if digest.hexdigest()!=manifest['files'][filename]:
                raise ValueError('trace hash differs from runtime manifest')
            with (root/filename).open() as stream:
                if filename.endswith('.jsonl'):
                    rows=[json.loads(line) for line in stream if line.strip()]
                elif name=='MULTI':
                    rows=array('d')
                    self.pools={(m,c):array('I') for m in ('sim-1b-v1','sim-3b-v1','sim-7b-v1') for c in ('chat','api')}
                    for row in csv.DictReader(stream):
                        rows.append(float(row['Timestamp']))
                        m,n=int(row['Request tokens']),int(row['Response tokens'])
                        if n<=0 or max(5,m)+min(n,1024)>self.limit:
                            continue
                        model='sim-7b-v1' if row['Model']=='GPT-4' else 'sim-1b-v1' if m<=256 else 'sim-3b-v1'
                        logclass='chat' if row['Log Type']=='Conversation log' else 'api'
                        self.pools[model,logclass].extend((max(5,m),min(n,1024)))
                    if not all(self.pools.values()):
                        raise ValueError('BurstGPT is missing a required model/class stratum')
                else:
                    rows=list(csv.DictReader(stream))
        except (OSError,ValueError,KeyError) as exc:
            raise InfraError(f'{filename}: missing or invalid pinned trace: {exc}') from exc
        if name not in ('PREFIX','MULTI'):
            rows = [r for r in rows if max(5,int(r['ContextTokens']))+max(1,min(int(r['GeneratedTokens']),
                    1024 if name=='CONV' else 4096))<=self.limit]
        if not rows:
            raise InfraError(f'{filename}: empty workload after filtering')
        self.sources[filename] = rows
        return rows

    def overload_schedule(self, phases):
        """Scale consecutive CODE segments to the specified two-phase offered load."""
        source = self.trace('CODE')
        try:
            timestamps = [trace_timestamp(row['TIMESTAMP']) for row in source]
        except (KeyError, ValueError) as exc:
            raise InfraError(f'CODE: invalid pinned trace timestamp: {exc}') from exc
        if len(timestamps) < 2 or timestamps[-1] <= timestamps[0]:
            raise InfraError('CODE: insufficient timestamp span for overload replay')
        origin = timestamps[0]
        period = (timestamps[-1] - origin) * len(source) / (len(source) - 1)
        start = self.rng.randrange(len(source))
        elapsed = 0
        requests = []
        for rate, duration in phases:
            count = round(rate * duration)
            if count < 2:
                raise InfraError('overload phase needs at least two trace entries')
            expanded = [divmod(start + i, len(source)) for i in range(count)]
            times = [timestamps[index] - origin + wraps * period for wraps, index in expanded]
            span = float(times[-1] - times[0])
            if span <= 0:
                raise InfraError('overload phase has no timestamp span')
            for (_, index), stamp in zip(expanded, times):
                offset = float(stamp - times[0]) * (count - 1) / span / rate
                requests.append((elapsed + offset, *self.sample('CODE', len(requests), source[index])))
            start += count
            elapsed += duration
        return requests

    def schedule(self,name,rate,warmup,window,poisson=False):
        count = max(2,round(rate*(warmup+window)))
        if name=='TRACE':
            scale = rate/(self.ctx.cal['rate_trace_moon']+self.ctx.cal['rate_trace_azure'])
            a = self.schedule('PREFIX',self.ctx.cal['rate_trace_moon']*scale,warmup,window)
            b = [(t,body,'umbrella',h) for t,body,_,h in self.schedule('CONV',self.ctx.cal['rate_trace_azure']*scale,warmup,window)]
            for _,_,_,headers in a+b:
                if self.rng.random()<.1:
                    headers.append(('traceparent',f'00-{self.rng.getrandbits(128):032x}-{self.rng.getrandbits(64):016x}-01'))
            return sorted(a+b,key=lambda x:x[0])
        if name in ('TIDE','SURGE'):
            cal=self.ctx.cal
            phases=self.cards[name]['phases']
            background=cal['tide_rate_7b'] if name=='TIDE' else cal['surge']['background_rate_7b']
            schedule=self.schedule('CONV',background,0,window)
            for model,intervals in phases.items():
                for phase in intervals:
                    a,b=phase[:2]
                    r=phase[2] if len(phase)>2 else cal['tide_rate_small']
                    at=a+self.rng.expovariate(r)
                    while at<min(b,window):
                        body,_,headers=self.sample('MULTI',len(schedule),model_override=model)
                        schedule.append((at,body,'bench',headers))
                        at+=self.rng.expovariate(r)
            return sorted(schedule,key=lambda x:x[0])
        rows = None
        if name in ('CONV','CODE','PREFIX','MULTI','LONGMIX') and (not poisson or name == 'CODE'):
            source = self.trace('CONV' if name=='LONGMIX' else name)
            if count>len(source):
                raise InfraError(f'{name}: insufficient unique trace entries')
            start = self.rng.randrange(len(source)-count+1)
            rows = source[start:start+count]
            if poisson:
                offsets = list(itertools.accumulate(self.rng.expovariate(rate) for _ in rows))
                return [(at, *self.sample(name, i, rows[i])) for i, at in enumerate(offsets)]
            times = []
            if name in ('PREFIX','MULTI'):
                j = 0
                while j<len(rows):
                    k=j+1
                    stamp=lambda row:float(row['timestamp'])/1000 if name=='PREFIX' else row
                    while k<len(rows) and stamp(rows[k])==stamp(rows[j]):
                        k+=1
                    t = stamp(rows[j])
                    end = (stamp(rows[k]) if k<len(rows) else t+3) if name=='PREFIX' else t+1
                    times.extend(t+u*(end-t) for u in sorted(self.rng.random() for _ in range(k-j)))
                    j=k
            else:
                try:
                    times = [trace_timestamp(row['TIMESTAMP']) for row in rows]
                except (KeyError, ValueError) as exc:
                    raise InfraError(f'{name}: invalid pinned trace timestamp: {exc}') from exc
            span=times[-1]-times[0]
            if span<=0:
                raise InfraError('trace window has no timestamp span')
            offsets=[float(t-times[0])*(count-1)/float(span)/rate for t in times]
            if name=='MULTI':
                valid=all(b-a<=self.ctx.cal['multi_crit_gap_s'] for a,b in zip(offsets,offsets[1:]))
                for width,key in [(60,'multi_crit_peak60'),(10,'multi_crit_peak10')]:
                    left=0
                    for right,t in enumerate(offsets):
                        while offsets[left]<t-width:
                            left+=1
                        valid=valid and right-left+1<=self.ctx.cal[key]*width*rate
                if not valid:
                    self._draws=getattr(self,'_draws',0)+1
                    if self._draws>200:
                        raise InfraError('no BurstGPT window met the published peak/gap constraints in 200 draws')
                    return self.schedule(name,rate,warmup,window,poisson)
        else:
            poisson = poisson or self.cards.get(name,{}).get('arrival')=='poisson'
            if poisson:
                offsets=[]
                at=self.rng.expovariate(rate)
                while at<warmup+window:
                    offsets.append(at)
                    at+=self.rng.expovariate(rate)
                if not offsets:
                    raise InfraError('Poisson window scheduled no requests')
            else:
                offsets=[i/rate for i in range(count)]
        return [(t,*self.sample(name,i,rows[i] if rows else None)) for i,t in enumerate(offsets)]


def replay(ctx,name,*,rate,window,warmup=0,poisson=False,allow_errors=(),hook=None,verify=True,
           phases=None, response_wait=None):
    if ctx.quick and phases is None:
        warmup,window=0,min(window,5)
    load=Workloads(ctx)
    schedule = load.overload_schedule(phases) if phases is not None else load.schedule(name,rate,warmup,window,poisson)
    pool=ConnectionPool()
    executor=ThreadPoolExecutor(max_workers=ctx.params['limits']['overload_burst'])
    futures=[]
    started=time.monotonic_ns()
    def send(at,body,tenant,headers):
        result=ctx.chat(body,tenant=tenant,headers=headers,verify=False,pool=pool,timeout=response_wait or 600)
        result.scheduled_ns=started+int(at*1e9)
        return result
    try:
        for at,body,tenant,headers in schedule:
            remaining=(started/1e9+at)-time.monotonic()
            if remaining>0:
                time.sleep(remaining)
            if hook:
                hook(at)
            futures.append(executor.submit(send,at,body,tenant,headers))
        _,pending=wait(futures,timeout=response_wait or ctx.cal.get('slo_drain_s',120))
        ctx.check(not pending,f'{len(pending)} scheduled requests did not finish by the drain deadline')
        responses=[f.result() for f in futures]
    finally:
        executor.shutdown(wait=True,cancel_futures=True)
        pool.close()
    measured=[]
    if verify:
        ctx.verify_many([result for result in responses if result.status not in allow_errors])
    for result in responses:
        if result.status in allow_errors:
            error_response(result,result.status,ctx.params['errors']['overloaded'] if result.status==503 else None)
        if response_wait is not None and result.status not in allow_errors:
            ctx.check(0 < result.body_sent_ns <= result.ended_ns <= result.body_sent_ns + int(response_wait * 1e9),
                      f'{result.tag}: response exceeded {response_wait:g}s after complete send')
        if (result.scheduled_ns-started)/1e9>=warmup:
            measured.append(result)
    ctx.note('workload',{'name':name,'scheduled':len(schedule),'measured':len(measured),'warmup_s':warmup,'window_s':window,
                         'start_ns':started,'last_scheduled_ns':started+int(schedule[-1][0]*1e9)})
    return measured


def closed(ctx,name,clients,seconds,*,allow_errors=(),hook=None):
    load=Workloads(ctx)
    bodies=[load.sample(name,i) for i in range(max(clients*2,64))]
    wait_ms=load.cards.get(name,{}).get('response_wait_ms',120_000)
    deadline=time.monotonic()+(min(seconds,3) if ctx.quick else seconds)
    pool=ConnectionPool()
    def worker(index):
        records=[]
        while time.monotonic()<deadline or not records:
            body,tenant,headers=bodies[index%len(bodies)]
            response=ctx.chat(body,tenant=tenant,headers=headers,verify=False,pool=pool,timeout=600,wait_ms=wait_ms)
            records.append(response)
            index+=clients
            if hook:
                hook(response)
        return records
    try:
        with ThreadPoolExecutor(max_workers=clients) as executor:
            records=[r for group in executor.map(worker,range(clients)) for r in group]
    finally:
        pool.close()
    ctx.verify_many([response for response in records if response.status not in allow_errors])
    for response in records:
        if response.status in allow_errors:
            error_response(response,response.status,ctx.params['errors']['overloaded'] if response.status==503 else None)
    return records


def latency(ctx,response,add_ms,pd=False):
    body=response.body
    release=response.headers.get('x-idd-served-model-version',body['model'])
    if response.expected:
        expected=response.expected
    else:
        expected,_=ctx.oracle.expected(body,release if release not in ('sim-7b','sim-3b','sim-1b') else release+'-v1')
    m,n=expected['prompt_tokens'],expected['completion_tokens']
    constants=ctx.params['device']['latency_ns']
    for model in ctx.params.get('platform',{}).get('base_models',[]):
        if release.startswith(model['family']):
            constants=model['latency_ns']
    c=constants
    ttft=c['c0']+c['c1']*m+c['c2']*m*(m+1)/2
    tpot=c['c0']+c['c3']+c['c4']*(m+n/2)
    if ':' in release:
        ttft+=c.get('c5',0); tpot+=c.get('c5',0)
    if pd and m>=ctx.cal.get('pd_min_prompt_tokens',512):
        blocks=math.ceil(m/ctx.params['device']['block_tokens'])
        ttft+=ctx.cal['kv_link_latency_us']*1000+blocks*ctx.params['device']['block_tokens']*ctx.params['model']['kv_bytes_per_token']/ctx.cal['kv_link_bytes_per_s']*1e9
    if body.get('stream'):
        times=response.event_ns[1:1+n]
    else:
        # The observability card defines non-streaming TTFT/TPOT using device production times.
        first={}
        for token in sorted(ctx.tokens(response.tag),key=lambda t:t['produced_ns']):
            first.setdefault(token['position'],token['produced_ns'])
        times=[first[position] for position in sorted(first)]
    start=response.scheduled_ns or response.sent_ns
    good=response.status==200 and not response.error and len(times)==n and times[0]-start<=ctx.cal['ttft_mult']*ttft+add_ms*1e6
    if n>=ctx.cal.get('tpot_min_tokens',16):
        good=good and (times[-1]-times[0])/(n-1)<=ctx.cal['tpot_mult']*tpot+ctx.cal['tpot_add_ms']*1e6
    work=c['c1']*m+c['c2']*m*(m+1)/2+(n-1)*c['c3']+c['c4']*(n-1)*(m+n/2)
    return good,work


def judge_slo(ctx, responses, add_ms, pd=False):
    from native_grader.f2.paired import record_latency
    record_latency(ctx, responses, add_ms, scheduled=responses, plan=ctx.notes["compressed_arrivals"])
