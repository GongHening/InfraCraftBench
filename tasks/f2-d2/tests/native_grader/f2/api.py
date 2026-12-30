"""Public API validation and schema checks for every inference depth."""
import itertools
import json
import time
from urllib.parse import urlencode

import yaml

from .registry import check
from .wire import error_response, request


def rejected(ctx, body, code=400, error='invalid_request_error', detail=None, **kwargs):
    response = ctx.chat(body, verify=False, **kwargs)
    error_response(response, code, error, detail)
    ctx.check(not ctx.tokens(response.tag), 'rejected request performed device sampling')
    return response


@check('LEAF-001')
def validation(ctx):
    cases = {'model': [None, 1, [], {}], 'messages': [None, [], 'x', [None], [{}],
             [{'role': 'tool', 'content': 'x'}], [{'role': 'user', 'content': None}]],
             'max_tokens': [0, -1, 4097, True, '2', 1.5], 'temperature': [-0.1, 2.1, True, '1'],
             'top_p': [-1, 1.01, True], 'seed': [True, '1', 1.5, -(1<<63)-1, 1<<63],
             'stop': ['', [''], [1], ['x']*5, 'x'*33], 'stream': [1, 'true', {}],
             'stream_options': [True, 'x', {'include_usage': 1}], 'n': [0, 2],
             'logprobs': [True], 'top_logprobs': [1], 'tools': [[{}]], 'tool_choice': ['auto'],
             'functions': [[{}]], 'function_call': ['auto'], 'presence_penalty': [1],
             'frequency_penalty': [-1], 'logit_bias': [{'1': 1}], 'max_completion_tokens': [1]}
    for name, values in cases.items():
        for value in values:
            rejected(ctx, ctx.body(**{name: value}))
    for name in ('model', 'messages'):
        body = ctx.body()
        del body[name]
        rejected(ctx, body)
    for raw in (b'{', b'[]', b'null', b'{"model":NaN}', b'\xff'):
        rejected(ctx, ctx.body(), raw=raw)
    if ctx.depth == 2:
        dependent_members(ctx)
        validation_order(ctx)
    ctx.chat(ctx.body(top_p=0))


def dependent_members(ctx):
    """Rules that a body breaks only together with a second member or inside a nested value."""
    for changes in ({'stream_options': {'include_usage': True}}, {'stream': False, 'stream_options': {}},
                    {'stream': True, 'stream_options': {'include_usage': 1}}, {'stream': True, 'stream_options': 'x'},
                    {'messages': [{'role': 'user'}]}, {'messages': [{'content': 'x'}]},
                    {'messages': [{'role': 'user', 'content': [{'type': 'text', 'text': 'x'}]}]},
                    {'stop': '\ud800'}, {'response_format': {'type': 'json_object'}},
                    {'response_format': {'type': 'text', 'strict': True}}):
        rejected(ctx, ctx.body(**changes))


def validation_order(ctx):
    """Bodies that break two rules get the answer of the first one (openai-subset.md Section 3.4)."""
    invalid_tag = [(ctx.params['headers']['request_id'], 'has space')]
    oversized = b'x'*(ctx.params['limits']['max_body_bytes']+1)
    too_long = ctx.prompt(8192)
    rejected(ctx, ctx.body(), raw=oversized, headers=invalid_tag, code=413)
    rejected(ctx, ctx.body(model='missing-model'), headers=invalid_tag)
    rejected(ctx, ctx.body(model='missing-model', n=2))
    rejected(ctx, ctx.body(model='missing-model', max_tokens=0))
    rejected(ctx, ctx.body(messages=too_long, temperature=3))
    rejected(ctx, ctx.body(model='missing-model', messages=too_long), code=404, detail='model_not_found')


@check('LEAF-002')
def body_limit(ctx):
    limit = ctx.params['limits']['max_body_bytes']
    body = ctx.body(padding='')
    raw = json.dumps(body, separators=(',', ':')).encode()
    body['padding'] = 'x' * (limit-len(raw))
    ctx.chat(body)
    body['padding'] += 'x'
    rejected(ctx, body, code=413)


@check('LEAF-003')
def unknown_model(ctx):
    for name in ('missing-model', '', 'sim-unknown-v9'):
        rejected(ctx, ctx.body(model=name), code=404, detail='model_not_found')


@check('LEAF-004')
def nonstream(ctx):
    for seed in (0, -1, (1<<63)-1, -(1<<63), (1<<53)+1):
        ctx.chat(ctx.body(stream=False, temperature=1.5, seed=seed))


@check('LEAF-005')
def context_limit(ctx):
    models = yaml.safe_load((ctx.pkg / 'task/models.yaml').read_text())['models']
    model = next(model for model in models if model['id'] == ctx.params['model']['id'])
    limit = model['context_limit_tokens']
    for streaming in (False, True):
        ctx.chat(ctx.body(messages=ctx.prompt(limit-1), max_tokens=1, stream=streaming))
        rejected(ctx, ctx.body(messages=ctx.prompt(limit), max_tokens=1, stream=streaming), detail='context_length_exceeded')
    if ctx.depth == 2:
        default = ctx.params['limits']['max_tokens_default']
        for tokens in (limit-default, limit-default+1):
            body = ctx.body(messages=ctx.prompt(tokens))
            del body['max_tokens']
            if tokens+default <= limit:
                ctx.chat(body)
            else:
                rejected(ctx, body, detail='context_length_exceeded')


@check('LEAF-006')
def request_ids(ctx):
    header = ctx.params['headers']['request_id']
    for tag in ('a', 'x'*64, 'AZaz09._:/@=+-'):
        ctx.chat(ctx.body(), headers=[(header, tag)])
    for tag in ('', 'x'*65, 'has space', 'sys:abc', 'spec:abc', 'a,b'):
        rejected(ctx, ctx.body(), headers=[(header, tag)])


@check('LEAF-007')
def neutral(ctx):
    neutral = dict(n=1, logprobs=False, tools=[], tool_choice='none', functions=[], function_call='none',
                   response_format={'type':'text'}, presence_penalty=0, frequency_penalty=0, logit_bias={})
    for body in (ctx.body(**neutral, user='ignored', metadata={'x':1}, unfamiliar=[1,2]),
                 ctx.body(**{k:None for k in (*neutral, 'top_logprobs', 'max_completion_tokens')})):
        ctx.chat(body)
    ctx.chat(ctx.body(messages=[{'role':'user', 'content':'Hello', 'name':'ignored', 'unused':True}]))


@check('LEAF-008')
def surrogate(ctx):
    ctx.chat(ctx.body(messages=[{'role':'user', 'content':'\ud800'}]))


@check('LEAF-009')
def metrics_schema(ctx):
    definitions = yaml.safe_load((ctx.pkg / 'tests/metrics.yaml').read_text())
    prefix = ctx.params['observability']['metric_prefix']
    label_map = ctx.params['observability'].get('labels', {})
    if ctx.depth == 2:
        # A metric with labels has no series before the first response; the others have theirs from the start.
        for exposition in ctx.metrics():
            for metric in definitions:
                name = metric['name'].replace('{p}', prefix)
                sample = name + '_count' if metric['type'] == 'histogram' else name
                ctx.check(metric['labels'] or (exposition.types.get(name) == metric['type'] and exposition.series(sample)),
                          f'{name} is not exposed before the first request')
    # At least two tokens: a first token that is EOS leaves the TPOT histogram without an observation.
    for i in range(32):
        body = ctx.body(messages=[{'role': 'user', 'content': f'Metrics probe {i}'}])
        if ctx.depth > 2 or ctx.oracle.expected(body)[0]['completion_tokens'] >= 2:
            break
    ctx.chat(body)
    for exposition in ctx.metrics():
        for metric in definitions:
            name = metric['name'].replace('{p}', prefix)
            ctx.check(exposition.types.get(name) == metric['type'], f'missing/wrong TYPE for {name}')
            sample = name + '_count' if metric['type'] == 'histogram' else name
            series = exposition.series(sample)
            ctx.check(bool(series), f'missing series for {name}')
            for labels, value in series:
                ctx.check(all(label_map.get(k,k) in labels for k in metric['labels']), f'missing labels for {name}')
                ctx.check(value >= 0 and __import__('math').isfinite(value), f'invalid metric value for {name}')


@check('LEAF-010')
def flush(ctx):
    ctx.chat()
    ctx.empty()


@check('LEAF-011')
def authentication(ctx):
    key = ctx.cluster.tenants['bench']['api_key']
    for headers in ([], [('Authorization','')], [('Authorization','Bearer')], [('Authorization','Bearer  '+key)],
                    [('Authorization','Basic '+key)], [('Authorization','Bearer unknown')],
                    [('Authorization','Bearer '+key)]*2):
        rejected(ctx, ctx.body(), code=401, detail='invalid_api_key', tenant=None, headers=headers)
    rejected(ctx, ctx.body(), code=403, error='permission_error', detail='tenant_suspended', tenant='paused')
    for scheme in ('Bearer', 'bearer', 'BEARER'):
        ctx.chat(headers=[('Authorization',scheme+' '+key)], tenant=None)


@check('LEAF-012')
def auth_precedence(ctx):
    for body, raw in [(ctx.body(),b'{'), (ctx.body(max_tokens=-1),None),
                      (ctx.body(model='missing'),None), (ctx.body(), b'x'*(ctx.params['limits']['max_body_bytes']+1)),
                      (ctx.body(messages=ctx.prompt(8192)),None)]:
        rejected(ctx, body, code=401, detail='invalid_api_key', tenant=None,
                 headers=[('Authorization','Bearer unknown')], raw=raw)
    rejected(ctx, ctx.body(), raw=b'{', code=403, error='permission_error', detail='tenant_suspended', tenant='paused')


@check('LEAF-013')
def kv_view(ctx):
    ctx.chat(ctx.body(messages=ctx.prompt(2048)))
    for i in range(len(ctx.endpoints['services']['admin'])):
        ctx.admin('/kv', schema='KvView', i=i)
        ctx.admin('/kv/flush', {}, method='POST', i=i)
        for j in range(len(ctx.endpoints['services']['admin'])):
            ctx.check(ctx.admin('/kv', schema='KvView', i=j)['prefix_cache_blocks'] == 0, 'flush not propagated')
        ctx.empty(flush=False)


@check('LEAF-014')
def model_catalog(ctx):
    platform = ctx.params['platform']
    for model in platform['base_models']:
        for streaming in (False,True):
            ctx.chat(ctx.body(model=model['id'],stream=streaming,temperature=0.7,seed=ctx.seed))
    adapters = platform['adapters']
    for adapter in adapters['names']:
        owner = adapters['owners'].get(adapter, 'bench')
        ctx.chat(ctx.body(model=adapters['base']+':'+adapter), tenant=owner)
        if adapter in adapters['owners']:
            for tenant in ctx.cluster.tenants:
                if tenant != owner and ctx.cluster.tenants[tenant]['status'] == 'active':
                    rejected(ctx, ctx.body(model=adapters['base']+':'+adapter), code=404, detail='model_not_found', tenant=tenant)
    for name in ('sim-7b-v1:missing', 'sim-7b-v1:', 'sim-3b-v1:lora-alpha'):
        rejected(ctx, ctx.body(model=name), code=404, detail='model_not_found')


def billing_query(ctx, tenant, *, auth=None, headers=None, start=None, end=None, group='model'):
    now = int(time.time())
    args = {'tenant': tenant, 'from': start if start is not None else now-86400,
            'to': end if end is not None else now, 'group_by': group}
    return request(ctx.addr('billing'), '/v1/billing/usage?'+urlencode(args), method='GET',
                   headers=ctx.headers(auth or tenant) if headers is None else headers, timeout=5)


@check('LEAF-015')
def billing_schema(ctx):
    tenants = [t for t,v in ctx.cluster.tenants.items() if v['status']=='active']
    for tenant in tenants:
        ctx.chat(tenant=tenant)
        for duration in (1,86400,31*86400):
            now = int(time.time())
            response = billing_query(ctx, tenant, start=now-duration, end=now)
            ctx.check(response.status == 200, 'billing query failed')
            ctx.validate(response.json(), 'UsageReport', 'billing')
    for a,b in itertools.permutations(tenants,2):
        error_response(billing_query(ctx,a,auth=b),403,'permission_error','tenant_mismatch')
    for headers in ([], [('Authorization','Bearer')], [('Authorization','Basic x')], [('Authorization','Bearer unknown')]):
        error_response(billing_query(ctx,'bench',headers=headers),401,'invalid_request_error','invalid_api_key')


@check('LEAF-016')
def idempotency_syntax(ctx):
    for key in ('a', 'k'*128):
        ctx.chat(headers=[('Idempotency-Key',key)])
    for key in ('', 'k'*129, 'has space', 'bad/key', 'bad,key'):
        rejected(ctx, ctx.body(), headers=[('Idempotency-Key',key)], detail='invalid_idempotency_key')
        rejected(ctx, ctx.body(), headers=[('Idempotency-Key',key)], tenant=None, code=401, detail='invalid_api_key')
        rejected(ctx, ctx.body(model='unknown'), headers=[('Idempotency-Key',key)], detail='invalid_idempotency_key')


@check('LEAF-017')
def serving_validation(ctx):
    for i in range(len(ctx.endpoints['services']['admin'])):
        view=ctx.admin('/serving-config',schema='ServingConfig',i=i)
        ctx.check(view['mode']=='colocated','deployment did not start colocated')
    base = {'mode':'disaggregated','prefill_devices':1,'decode_devices':2}
    for field, values in {'mode':['unknown',None], 'prefill_devices':[0,2,True,'1',None],
                          'decode_devices':[0,1,3,2.1,'2',None]}.items():
        for value in values:
            response = request(ctx.addr('admin'),ctx.params['admin']['prefix']+'/serving-config',
                               {**base,field:value},method='PUT')
            error_response(response,400,'invalid_request_error','invalid_serving_config')
    ctx.cluster.set_serving(ctx, 'disaggregated')
    ctx.cluster.set_serving(ctx, 'colocated')
    for missing in base:
        response=request(ctx.addr('admin'),ctx.params['admin']['prefix']+'/serving-config',
                         {k:v for k,v in base.items() if k!=missing},method='PUT')
        error_response(response,400,'invalid_request_error','invalid_serving_config')
    ctx.cluster.rollout(ctx,percent=20)
    response=request(ctx.addr('admin'),ctx.params['admin']['prefix']+'/serving-config',base,method='PUT')
    error_response(response,409,ctx.params['errors'].get('conflict','conflict_error'),'rollout_active')
    response=request(ctx.addr('admin'),ctx.params['admin']['prefix']+'/serving-config',{'mode':'invalid'},method='PUT')
    error_response(response,400,'invalid_request_error','invalid_serving_config')
    ctx.cluster.rollout(ctx,percent=0)
    ctx.sleep(ctx.cal['cny_unload_ms']/1000)
    ctx.cluster.set_serving(ctx,'colocated')


@check('LEAF-018')
def rollout_validation(ctx):
    body = {'model':'sim-7b','to_version':'v2','percent':20,'auto_rollback':True}
    for i in range(len(ctx.endpoints['services']['admin'])):
        view=ctx.admin('/rollouts',schema='RolloutList',document='rollout',i=i)
        ctx.check(not view['rollouts'],'fresh deployment has a rollout')
    for field, values in {'model':['unknown','sim-7b-v1','sim-7b-v2','sim-7b-v1:lora-zulu','sim-3b'],
                          'to_version':['v999','V2','',None],
                          'percent':[-1,101,2.5,True,'20',None], 'auto_rollback':[0,'yes',None]}.items():
        for value in values:
            response = request(ctx.addr('admin'),ctx.params['admin']['prefix']+'/rollouts',{**body,field:value})
            error_response(response,400,'invalid_request_error','invalid_rollout')
    for missing in ('model','to_version','percent'):
        response=request(ctx.addr('admin'),ctx.params['admin']['prefix']+'/rollouts',
                         {k:v for k,v in body.items() if k!=missing})
        error_response(response,400,'invalid_request_error','invalid_rollout')
    ctx.cluster.set_serving(ctx,'disaggregated')
    response=request(ctx.addr('admin'),ctx.params['admin']['prefix']+'/rollouts',body)
    error_response(response,409,ctx.params['errors'].get('conflict','conflict_error'),'serving_config_conflict')
    response=request(ctx.addr('admin'),ctx.params['admin']['prefix']+'/rollouts',{**body,'percent':-1})
    error_response(response,400,'invalid_request_error','invalid_rollout')
    ctx.cluster.set_serving(ctx,'colocated')
    for percent in (20,50):
        ctx.cluster.rollout(ctx,percent=percent)
        for i in range(len(ctx.endpoints['services']['admin'])):
            view=ctx.admin('/rollouts',schema='RolloutList',document='rollout',i=i)
            matches=[r for r in view['rollouts'] if r['model']=='sim-7b']
            ctx.check(len(matches)==1 and matches[0]['percent']==percent,'rollout replacement is missing or duplicated')
    ctx.cluster.rollout(ctx, percent=0)


@check('LEAF-019')
def priorities(ctx):
    for value in ('urgent','Batch','INTERACTIVE','',' batch','batch,interactive'):
        rejected(ctx,ctx.body(),headers=[('X-IDD-Priority',value)],detail='invalid_priority')
        rejected(ctx,ctx.body(),headers=[('X-IDD-Priority',value)],tenant=None,code=401,detail='invalid_api_key')
    rejected(ctx,ctx.body(),headers=[('X-IDD-Priority','batch'),('X-IDD-Priority','interactive')],detail='invalid_priority')
    for model, priority, stream in itertools.product(('sim-7b','sim-7b-v1','sim-3b','sim-1b'),('interactive','batch'),(False,True)):
        ctx.chat(ctx.body(model=model,stream=stream),headers=[('X-IDD-Priority',priority)])
