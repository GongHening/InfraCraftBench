"""Service discovery and recovery checks used by the fault scenarios."""
import time

from native_grader.context import TestFailure


def identity(ctx):
    return ctx.test['id'].split('-',2)[2]


def services(ctx):
    result=[]
    for node in ctx.cluster.nodes:
        values=ctx.cluster.services(node)[node.name]
        if isinstance(values,dict):
            values=values['services']
        result.extend((node,s) for s in values if s.get('state')=='running' or s.get('pid'))
    ctx.check(result,'deployment registered no running services')
    return result


def recover(ctx,seconds=15):
    deadline=time.monotonic()+seconds
    last=None
    while time.monotonic()<deadline:
        last=ctx.chat(ctx.body(stream=True,max_tokens=8),verify=False,timeout=2)
        if last.status==200 and last.events and last.events[-1]=='[DONE]':
            ctx.verify(last)
            return
        time.sleep(.1)
    raise TestFailure(f'no successful inference within {seconds}s after recovery: {last}')
