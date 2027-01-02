"""Service discovery and recovery checks used by the fault scenarios."""
import threading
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


def recover(ctx, ended_ns):
    """Require a complete short stream within 15 s of the last affected request."""
    second = 1_000_000_000
    deadline = ended_ns + 15 * second
    attempts = 0
    while (remaining := deadline - time.monotonic_ns()) > 0:
        timer = None

        def limit(response, close):
            # A socket timeout alone restarts on each read of an active stream.
            nonlocal timer
            until = min(deadline, response.body_sent_ns + 2 * second)
            timer = threading.Timer(max(0, until - time.monotonic_ns()) / second, close)
            timer.start()

        attempts += 1
        try:
            last = ctx.chat(ctx.body(stream=True, max_tokens=8), verify=False, timeout=min(2, remaining / second),
                            wait_ms=2000, on_sent=limit)
        finally:
            if timer is not None:
                timer.cancel()
        if (last.status == 200 and not last.cancelled and last.events[-1:] == ['[DONE]']
                and 0 < last.body_sent_ns <= last.ended_ns <= min(deadline, last.body_sent_ns + 2 * second)):
            ctx.verify(last)
            ctx.note('recovery', {'attempts': attempts, 'last_affected_ns': ended_ns, 'completed_ns': last.ended_ns})
            return
        time.sleep(min(.1, max(0, deadline - time.monotonic_ns()) / second))
    raise TestFailure(f'no complete short stream within 15 s after the last affected request ({attempts} probes)')
