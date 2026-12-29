"""D4 checks for the explicit convergence and membership obligations.

Copied into each applicable verifier package as cb_f1_additions.py. The private
suite's helpers provide wire handling; deadlines are measured by this verifier.
"""
import time

from cbtools.grader.context import Inconclusive


def initial_convergence(ctx):
    from _d4_helpers import availability, views
    import yaml
    members = yaml.safe_load((ctx.pkg / 'task/topology.yaml').read_text())['initial_members']
    start = getattr(ctx.cluster, 'ready_at', time.monotonic())
    deadline = start + float(ctx.cal.get('t_recover_ms', 10000)) / 1000
    while True:
        observed = views(ctx, members)
        leaders = {v.get('leader') for v in observed.values() if v}
        if len(observed) == len(members) and all(observed.values()) and len(leaders) == 1:
            leader = next(iter(leaders))
            if leader in members and observed[leader].get('role') == 'leader':
                break
        ctx.check(time.monotonic() < deadline,
                  'every running member must agree on the initial leader within the deadline')
        time.sleep(0.05)
    ctx.note('convergence', {'elapsed_s': time.monotonic() - start, 'views': observed})
    availability(ctx, members, 'initial-readiness', deadline)


def membership_deadlines(ctx):
    from _d4_helpers import initial, admin_change, views
    leader, members = initial(ctx)
    spare = next(n for n in ctx.node_names() if n not in members)
    for method, path, body, expected in [
        ('POST', '/members', {'node': spare}, set(members) | {spare}),
        ('DELETE', '/members/' + spare, None, set(members)),
    ]:
        start = time.monotonic()
        code, response, done = admin_change(ctx, method, path, body, node=leader, timeout=10)
        ctx.check(done - start <= 10, 'membership response exceeded 10000 ms')
        ctx.check(code == 200 and set(response.get('members', [])) == expected,
                  'healthy membership change did not commit the requested membership')
        ctx.note(method, {'elapsed_s': done - start, 'response': response})
        # Wait for all remaining members before issuing the next, non-overlapping change.
        deadline = time.monotonic() + 10
        while True:
            observed = views(ctx, sorted(expected))
            if all(v and set(v.get('members', [])) == expected for v in observed.values()):
                break
            ctx.check(time.monotonic() < deadline, 'committed membership did not converge')
            time.sleep(0.05)
        leader = ctx.leader(timeout=10, among=sorted(expected))
        ctx.check(leader is not None, 'healthy cluster lost its leader after membership change')


def eligible_transfer(ctx):
    from _d4_helpers import initial, admin_change, views, metrics_d4
    leader, members = initial(ctx)
    target = next(n for n in members if n != leader)
    deadline = time.monotonic() + 10
    while True:
        observed = views(ctx, members)
        current, candidate = observed.get(leader), observed.get(target)
        if (current and candidate and all(v and v.get('leader') == leader for v in observed.values())
                and 0 <= int(current['applied_index']) - int(candidate['applied_index']) <= 1000):
            break
        if time.monotonic() >= deadline:
            raise Inconclusive('could not establish the healthy, caught-up target precondition')
        time.sleep(0.05)
    before = metrics_d4(ctx, leader, members)
    start = time.monotonic()
    code, response, done = admin_change(ctx, 'POST', '/leader/transfer', {'node': target},
                                      node=leader, timeout=5)
    ctx.check(done - start <= 5 and code == 200, 'eligible transfer must return 200 within 5000 ms')
    ctx.check(response.get('leader') == target, 'transfer response names a different leader')
    # The contract does not specify a minimum leader tenure after the reply.
    time.sleep(2.05)
    current = ctx.leader(timeout=10, among=members)
    ctx.check(current is not None, 'healthy cluster lost its leader after transfer')
    after = metrics_d4(ctx, current, members)
    ctx.check(after[target] >= before[target] + (1 if current == target else 2),
              'successful transfer has no evidence that the target became leader')
    ctx.note('transfer', {'precondition': observed, 'elapsed_s': done - start, 'response': response})
