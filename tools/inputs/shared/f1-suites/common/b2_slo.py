# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Named workloads: exact rates, workload keys, scheduled-send thresholds."""
import json
import random

from _b2_load import judge_load, run_args, tool_result
from _b2_fault_helpers import IdleSlowloris
from _b2_wire import Wire


# Merge edit 2026-11-03 (ladder inheritance): rates and p99 bounds are the task book's, ctx.cal
# (rate_A, p99_A_ms, rate_E, p99_E_ms, p99_rob_ms), recalibrated at each deeper step; on F1-D2 they
# are the values these tests had as literals (24000, 4.7, 500, 4.7, 9.4).
def baseline(ctx):
    _run(ctx, 'baseline', 'WL-F1-A', ctx.cal['rate_A'], {'GET': ctx.cal['p99_A_ms'], 'PUT': ctx.cal['p99_A_ms']})


def scans(ctx):
    _run(ctx, 'scan-slo', 'WL-F1-E', ctx.cal['rate_E'], {'SCAN': ctx.cal['p99_E_ms']})


def idle_slowloris(ctx):
    # 1000 idle + 10 trickling + workload's 64 = 1074 (< 1200).
    with IdleSlowloris(ctx, idle=1000, slow=10) as fault:
        _run(ctx, 'idle-slowloris', 'WL-F1-A', ctx.cal['rate_A'],
             {'GET': ctx.cal['p99_rob_ms'], 'PUT': ctx.cal['p99_rob_ms']})
        fault.check()


def _run(ctx, name, workload, rate, thresholds):
    window = 150 if ctx.quick else 600
    args = run_args(ctx, name, workload, rate, window, 60, thresholds)
    tool_result(ctx, args, name, 1500)
    summary = json.loads((ctx.out / (name + '.json')).read_text())
    ctx.check(summary['window_s'] == window and summary['warmup_s'] == 60 and summary['rate'] == rate,
              'load did not use the required window/warmup/rate')
    judge_load(ctx, summary, thresholds)
    # SCAN's load-tool validator accepts an empty page. Independently establish
    # non-vacuity and exact stable range contents after the writer load finishes.
    with Wire(ctx) as c:
        for index in random.Random(ctx.seed).sample(range(1000000), 3):
            key = ('k%015d' % index).encode()
            value = c.get(key)
            ctx.check(len(value['Value']) == 1024 and value['Version'] >= 1, 'loaded key missing/corrupt')
            r = c.scan(start=key, end=key + b'\x00', limit=1)
            ctx.check(r['Entries'] == [{'Key': key, 'Version': value['Version'], 'Value': value['Value']}],
                      'SCAN workload did not preserve its loaded keys')
