"""Public API validation and schema checks."""
import json

import yaml

from .registry import check
from .wire import error_response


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
    ctx.chat(ctx.body(top_p=0))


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
