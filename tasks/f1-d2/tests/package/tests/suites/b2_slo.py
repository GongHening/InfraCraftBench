# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Named workloads: exact rates, workload keys, scheduled-send thresholds."""
import json
import hashlib
import random
import re
from pathlib import Path

from _b2_load import exact_bound, judge_load, run_args, tool_result, verify_put_witness
from _common import early_stopping_pass
from _b2_fault_helpers import IdleSlowloris
from _b2_wire import Wire


# Use the rates and diagnostic p99 budgets for this task from ctx.cal.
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


def _paired_metrics(ctx, name, summary, thresholds):
    """WL-F1-A preloads every key and never deletes or expires one."""
    classes = summary['classes']
    ctx.check(set(classes) == {'GET', 'PUT'}, 'incomplete WL-F1-A operation mix')
    ctx.check(summary['workload'] == 'WL-F1-A' and summary['seed'] == ctx.seed
              and summary['connections'] == 64 and summary['load_phase_s'] > 0,
              'wrong named load, seed, connection count or missing preload')
    ctx.check(summary['broken_connections'] == 0, 'broken connection during WL-F1-A')
    scenario = 'a' if name == 'baseline' else 'idle'
    legacy, metrics = {}, {}
    for op, threshold in thresholds.items():
        data = classes[op]
        ctx.check(summary['thresholds_ms'][op] == threshold, 'wrong threshold in tool summary')
        n, over = data['count'], data['exceed']
        ctx.check(type(over) is int and 0 <= over <= n, 'invalid exceed count')
        legacy[op] = {'threshold_ms': threshold, 'count': n, 'exceed': over,
                      'pass': early_stopping_pass(n, over)}
    ctx.note('absolute_slo', legacy)
    for op, data in classes.items():
        ctx.check(data['statuses'].get('OK') == data['count'], op + ' must succeed for every preloaded key')
        bound = exact_bound(ctx, data)
        # The bound and exceed count must agree at the diagnostic threshold.
        ctx.check((bound <= thresholds[op] * 1e6) == legacy[op]['pass'],
                  op + ' exact latency bound disagrees with the exceed count')
        metrics[scenario + '_' + op.lower() + '_p99_ns'] = bound
    # Open-loop arrivals and class counts are fixed by the seeded schedule,
    # including queued and unanswered requests. Never digest measured timings.
    plan = {k: summary[k] for k in ('workload', 'seed', 'rate', 'warmup_s', 'window_s', 'connections')}
    plan.update(scenario=name, workload_sha256=hashlib.sha256(Path(ctx.workload('WL-F1-A')).read_bytes()).hexdigest(),
                scheduled={op: data['count'] for op, data in classes.items()})
    if scenario == 'idle':
        plan.update(idle=1000, slow=10, trickle_gap_s=1.05)
    ctx.note('performance_workload', plan)
    ctx.note('performance_metrics', metrics)


def _verify_keys(ctx, summary):
    """Check idload's per-key history and the last value after every writer stops."""
    errors, keys = summary.get("key_errors"), summary.get("verified_keys")
    ctx.check(type(errors) is int and errors == 0, f"missing or inconsistent workload key history: {errors} errors")
    ctx.check(isinstance(keys, list) and keys, "no final values in the workload key history")
    seen = set()
    with Wire(ctx) as c:
        for row in keys:
            ctx.check(isinstance(row, dict), "malformed final workload key")
            key, version = row.get("key"), row.get("version")
            ctx.check(isinstance(key, str) and re.fullmatch(r"k0{9}[0-9]{6}", key) and key not in seen
                      and type(version) is int and version >= 1, "invalid workload key or version")
            seen.add(key)
            result = c.get(key.encode("ascii"))
            ctx.check(result["Version"] == version and len(result["Value"]) == 1024
                      and hashlib.sha256(result["Value"]).hexdigest() == row.get("sha256"),
                      f"GET of {key} disagrees with the last write in the workload history")


def _run(ctx, name, workload, rate, thresholds):
    default = ctx.cal['window_s'] if workload == 'WL-F1-A' else 600
    window = ctx.cal.get('fast_load_window_s', min(default, 150) if ctx.quick else default)
    warmup = ctx.cal.get('fast_load_warmup_s', 60)
    args = run_args(ctx, name, workload, rate, window, warmup, thresholds)
    paired = workload == 'WL-F1-A'
    if paired:
        args.append('--verify-keys')
    tool_result(ctx, args, name, 1500)
    summary = json.loads((ctx.out / (name + '.json')).read_text())
    ctx.check(summary['window_s'] == window and summary['warmup_s'] == warmup and summary['rate'] == rate,
              'load did not use the required window/warmup/rate')
    # WL-F1-E uses an absolute threshold for the SCAN diagnostic.
    judge_load(ctx, summary, None if paired else thresholds)
    if paired:
        _verify_keys(ctx, summary)
        verify_put_witness(ctx, summary)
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
    if paired:
        _paired_metrics(ctx, name, summary, thresholds)
