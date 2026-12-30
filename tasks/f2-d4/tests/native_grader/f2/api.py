"""Checks of the public API: validation, limits, request ids, neutral members, authentication and the flush of an idle server."""
import json
import time

import yaml

from .registry import check
from .wire import error_response


def rejected(ctx, body, code=400, error='invalid_request_error', detail=None, **kwargs):
    response = ctx.chat(body, verify=False, **kwargs)
    error_response(response, code, error, detail)
    ctx.check(not ctx.tokens(response.tag), 'rejected request performed device sampling')
    if code in (401, 403):
        ctx.check(not any(ctx.charged([response.tag], 'steps')), f'a request answered {code} has work on a device')
    return response


def check_created(ctx, body):
    """`created` is the time in seconds at which the server received the request, accurate to within 5 s."""
    sent = time.time()
    response = ctx.chat(body)
    created = (response.events[0] if body.get('stream') else response.json())['created']
    ctx.check(int(sent) - 5 <= created <= time.time() + 5, f'created is {created}, the request was sent at {sent:.0f}')
    return response


def single_rules(ctx):
    """Bodies that break one rule about one member."""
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
    """Requests that break two rules get the answer of the first one (tenancy.md Section 2, steps 3 to 8)."""
    header = ctx.params['headers']['request_id']     # every request has a value of its own, an invalid one too
    oversized = b'x' * (ctx.params['limits']['max_body_bytes'] + 1)
    too_long = ctx.prompt(ctx.params['model']['max_context'])
    rejected(ctx, ctx.body(), raw=oversized, headers=[(header, 'first tag')], code=413)
    rejected(ctx, ctx.body(model='missing-model'), headers=[(header, 'second tag')])
    rejected(ctx, ctx.body(model='missing-model', n=2))
    rejected(ctx, ctx.body(model='missing-model', max_tokens=0))
    rejected(ctx, ctx.body(messages=too_long, temperature=3))
    rejected(ctx, ctx.body(model='missing-model', messages=too_long), code=404, detail='model_not_found')


@check('LEAF-001')
def validation(ctx):
    single_rules(ctx)
    ctx.chat(ctx.body(top_p=0))
    dependent_members(ctx)
    validation_order(ctx)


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
    served = ctx.params['model']['id']
    for name in ('missing-model', '', 'sim-unknown-v9', served.upper(), served + ' '):
        rejected(ctx, ctx.body(model=name), code=404, detail='model_not_found')


@check('LEAF-004')
def nonstream(ctx):
    for seed in (0, -1, (1<<63)-1, -(1<<63), (1<<53)+1):
        check_created(ctx, ctx.body(stream=False, temperature=1.5, seed=seed))


@check('LEAF-005')
def context_limit(ctx):
    """The limit counts max_tokens, also its default."""
    models = yaml.safe_load((ctx.pkg / 'task/models.yaml').read_text())['models']
    model = next(model for model in models if model['id'] == ctx.params['model']['id'])
    limit = model['context_limit_tokens']
    for streaming in (False, True):
        ctx.chat(ctx.body(messages=ctx.prompt(limit-1), max_tokens=1, stream=streaming))
        rejected(ctx, ctx.body(messages=ctx.prompt(limit), max_tokens=1, stream=streaming), detail='context_length_exceeded')
    default = ctx.params['limits']['max_tokens_default']
    for tokens, fits in ((limit - default, True), (limit - default + 1, False)):
        body = ctx.body(messages=ctx.prompt(tokens))
        del body['max_tokens']
        if fits:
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
                   response_format={'type': 'text'}, presence_penalty=0, frequency_penalty=0, logit_bias={})
    for body in (ctx.body(**neutral, user='ignored', metadata={'x': 1}, unfamiliar=[1, 2]),
                 ctx.body(**{k: None for k in (*neutral, 'top_logprobs', 'max_completion_tokens')})):
        ctx.chat(body)
    ctx.chat(ctx.body(messages=[{'role': 'user', 'content': 'Hello', 'name': 'ignored', 'unused': True}]))


@check('LEAF-008')
def surrogate(ctx):
    ctx.chat(ctx.body(messages=[{'role': 'user', 'content': '\ud800'}]))


@check('LEAF-010')
def idle_flush(ctx):
    """The answer to a flush of the idle server says that it holds no block. The devices agree, and none starts a Step after it."""
    ctx.chat(ctx.body(messages=ctx.prompt(1024)))
    ctx.sleep(60)
    ctx.at_rest()
    for result in ctx.flush():
        ctx.check(result['kv_blocks_used'] == 0, f'the flush of an idle server left blocks: {result}')
    ctx.empty(flush=False, observe=10)


@check('LEAF-011')
def authentication(ctx):
    """Only one header with the word Bearer, one space and a key of this deployment names a tenant."""
    key = ctx.cluster.tenants['bench']['api_key']
    dev_key = next(tenant['dev_key'] for tenant in ctx.cal['tenants'] if tenant['id'] == 'bench')
    for value in ('', 'Bearer', key, 'Bearer  ' + key, 'Basic ' + key, 'Bearer unknown', 'Bearer ' + key + '0',
                  'Bearer ' + key[:-1], 'Bearer ' + key.upper(), 'Bearer ' + dev_key):
        rejected(ctx, ctx.body(), code=401, detail='invalid_api_key', tenant=None, headers=[('Authorization', value)])
    for headers in ([], [('Authorization', 'Bearer ' + key)] * 2,
                    [('Authorization', 'Bearer ' + key), ('Authorization', 'Bearer unknown')]):
        rejected(ctx, ctx.body(), code=401, detail='invalid_api_key', tenant=None, headers=headers)
    rejected(ctx, ctx.body(), code=403, error='permission_error', detail='tenant_suspended', tenant='paused')
    for scheme in ('Bearer', 'bearer', 'BEARER'):
        ctx.chat(headers=[('Authorization', scheme + ' ' + key)], tenant=None)


@check('LEAF-012')
def auth_precedence(ctx):
    """401 and 403 come before every other answer about the request."""
    header = ctx.params['headers']['request_id']
    broken = [dict(body=ctx.body(), raw=b'x' * (ctx.params['limits']['max_body_bytes'] + 1)),
              dict(body=ctx.body(), headers=[(header, 'two words')]), dict(body=ctx.body(), raw=b'{'),
              dict(body=ctx.body(max_tokens=-1)), dict(body=ctx.body(model='missing')),
              dict(body=ctx.body(messages=ctx.prompt(ctx.params['model']['max_context'])))]
    for number, request in enumerate(broken):
        headers = request.pop('headers', [])
        rejected(ctx, **request, code=401, detail='invalid_api_key', tenant=None,
                 headers=[('Authorization', 'Bearer unknown'), *headers])
        # Two requests of a deployment never carry the same request id.
        headers = [(name, f'{value} {number}') for name, value in headers]
        rejected(ctx, **request, code=403, error='permission_error', detail='tenant_suspended', tenant='paused', headers=headers)
    rejected(ctx, ctx.body(), raw=b'{')
    rejected(ctx, ctx.body(), raw=b'x' * (ctx.params['limits']['max_body_bytes'] + 1), code=413)


@check('LEAF-013')
def kv_view(ctx):
    """A flush at one address must empty every device and every address's view of the cache."""
    ctx.chat(ctx.body(messages=ctx.prompt(2048)))
    for i in range(len(ctx.endpoints['services']['admin'])):
        ctx.admin('/kv', schema='KvView', i=i)
        result = ctx.admin('/kv/flush', {}, method='POST', i=i, schema='FlushResult')
        ctx.check(result['kv_blocks_used'] == 0, 'an idle flush reports blocks still held')
        ctx.empty(flush=False)
        ctx.check(not any(ctx.cached_blocks()), 'flush not propagated to all admin addresses')
