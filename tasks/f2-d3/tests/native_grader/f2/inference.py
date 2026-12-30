"""Sampling semantics, token delivery and model readiness."""
import math
import struct

from native_grader.f2.registry import check
from native_grader.f2 import wire


def suffix(ctx):
    return ctx.test['id'].split('-',2)[2]


@check('COMP-001','COMP-002','COMP-003','COMP-004','COMP-005','COMP-006','COMP-007','COMP-008','COMP-009','COMP-010')
def semantics(ctx):
    kind=suffix(ctx)
    prompts=['Hi','你好，世界。🙂','Привет мир','日本語と emoji 🧬','a\u0301\n```json\n{}\n```',' END the\n\n']
    for i in range(24):
        body=ctx.body(messages=[{'role':'system','content':'Answer briefly.'},
                                {'role':'user','content':prompts[i%len(prompts)]}],
                      stream=True,max_tokens=ctx.rng.choice([1,2,16,64,128]),
                      stream_options={'include_usage':i%2==0})
        if kind in ('COMP-006','COMP-007','COMP-009'):
            body.update(temperature=ctx.rng.choice([.1,.50000003,1.,1.7,2.]),top_p=ctx.rng.choice([1.,.95000003,.5,.01]))
            if kind!='COMP-007':
                body['seed']=ctx.rng.choice([-(2**63),2**63-1,9007199254740993,ctx.seed+i])
        if kind=='COMP-008':
            body['messages']=[{'role':r,'content':prompts[(i+j)%len(prompts)]}
                              for j,r in enumerate(['assistant','system','user','assistant','user'][:1+i%5])]
        if kind in ('COMP-002','COMP-003','COMP-004'):
            baseline,events=ctx.oracle.expected({**body,'max_tokens':128})
            text=baseline['text']
            candidates=[x for x in (text[1:5],text[-5:], '\n\n','END','。','```') if x and len(x.encode())<=32]
            body['stop']=ctx.rng.sample(candidates,min(4,len(candidates))) if i%2 else candidates[0]
        response=ctx.chat(body)
        if kind=='COMP-009':
            for device in ctx.devices:
                for seq in device.seqs(response.tag):
                    ctx.check(seq['seed']==body.get('seed',0)%(2**64),'seed changed before reaching device')
                    for key,bits in [('temperature','temp_bits'),('top_p','top_p_bits')]:
                        value=body.get(key,0 if key=='temperature' else 1)
                        want=struct.unpack('<I',struct.pack('<f',value))[0]
                        ctx.check(seq[bits]==want,f'{key} not rounded correctly to binary32')
        if kind=='COMP-010':
            produced=ctx.tokens(response.tag)
            lag=[t-e['produced_ns'] for t,e in zip(response.event_ns[1:],sorted(produced,key=lambda x:x['position']))]
            ctx.check(sum(x<=ctx.cal['event_lag_ms']*1e6 for x in lag)>=math.ceil(.99*len(lag)),
                      'token events were buffered beyond the allowed device-to-client lag')
    if kind=='COMP-007':
        outputs={tuple(e['token'] for e in ctx.tokens(r.tag)) for r in ctx.records}
        ctx.check(len(outputs)>1,'unseeded sampling never changes')


@check('COMP-011')
def readiness(ctx):
    for address in ctx.endpoints['services']['admin']:
        ctx.check(wire.request(address,'/readyz',method='GET').status==200,'readyz unavailable after deployment')
    replicas=sum(any(x['release']==ctx.params['model']['id'] and x['state']=='LOADED_LOADED'
                     for x in d.rpc('ListLoaded')['item']) for d in ctx.devices)
    ctx.check(replicas>=min(3,len(ctx.devices)),'readiness preceded required model loads')
    ctx.parallel([ctx.body(stream=True,max_tokens=64) for _ in range(8)])
