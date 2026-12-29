# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Public load/checker integration; artifacts are retained in ctx.out."""
import json
import subprocess
import time

from cbtools.grader.context import Inconclusive
# Merge edit 2026-11-03: early_stopping_pass is the grader's p99 rule (cbtools.grader.stats), reached
# through the suite module _common as A's suite and the D4 copy do (TESTING.md section 2 imports).
from _common import early_stopping_pass


def tool_result(ctx, args, name, timeout):
    proc = ctx.tool(args, timeout=timeout)
    (ctx.out / (name + '.stdout')).write_text(proc.stdout)
    (ctx.out / (name + '.stderr')).write_text(proc.stderr)
    if proc.returncode != 0 and 'load phase:' in proc.stderr and any(
            'PUT answered ' + status in proc.stderr for status in ('OVERLOADED', 'INTERNAL')):
        raise Inconclusive('public loader cannot finish a load phase with permitted transient write outcomes')
    ctx.check(proc.returncode == 0, '%s failed (exit %s): %s' % (args[0], proc.returncode, proc.stderr[-1000:]))
    return proc


def run_args(ctx, name, workload='WL-F1-A', rate=None, window=600, warmup=60,
             thresholds=None, no_load=False):
    # Merge edit 2026-11-03 (ladder inheritance): the task book's WL-F1-A rate is ctx.cal['rate_A']
    # (24000 ops/s on F1-D2, recalibrated at each deeper step), not a literal.
    rate = ctx.cal['rate_A'] if rate is None else rate
    args = ['idload', 'run', '--kvp', ctx.kvp_json(), '--endpoints', ctx.endpoints_file(),
            '--workload', ctx.workload(workload), '--rate', str(rate),
            '--window', str(window), '--warmup', str(warmup), '--seed', str(ctx.seed),
            '--out', str(ctx.out / (name + '.json'))]
    if thresholds:
        args += ['--slo', ','.join('%s=%s' % item for item in thresholds.items())]
    if no_load:
        args.append('--no-load-phase')
    # No key-prefix: it would change the specified 16-byte keys and capacity.
    return args


def judge_load(ctx, summary, thresholds=None, require_no_errors=True):
    classes = summary['classes']
    ctx.note('load_summary', summary)
    # A generator self-check failure invalidates the experiment. In particular,
    # do not attribute a client scheduling/queueing failure to the server.
    if not summary['loader_ok']:
        raise Inconclusive('idload scheduling self-check: ' + repr(summary['loader_problems']))
    ctx.check(summary['measured'] > 1000, 'load did no meaningful work')
    ctx.check(sum(c['count'] for c in classes.values()) == summary['measured'], 'load summary count mismatch')
    for operation, data in classes.items():
        ctx.check(data['count'] > 100, 'too few measured ' + operation + ' requests')
        if require_no_errors:
            ctx.check(data['timeouts'] == 0, operation + ' load timeouts')
            ctx.check(data['wrong'] == 0, operation + ' wrong responses')
            bad = {status: n for status, n in data['statuses'].items()
                   if n and status not in ('OK', 'NOT_FOUND')}
            ctx.check(not bad, operation + ' disallowed load statuses: ' + repr(bad))
            ctx.check(sum(data['statuses'].values()) == data['count'], 'unaccounted load outcomes')
        else:
            normal = sum(n for status, n in data['statuses'].items() if status in ('OK', 'NOT_FOUND'))
            ctx.check(normal >= data['count'] * 0.8, operation + ' made insufficient progress during faults')
            ctx.check(data['statuses'].get('WRONG_RESPONSE', 0) == 0, operation + ' returned a value not written by the load')
        # A server returning NOT_FOUND for every GET must not pass this test.
        if operation in ('GET', 'PUT', 'SCAN'):
            ctx.check(data['statuses'].get('OK', 0) > 100, 'no successful ' + operation + ' work')
    if thresholds:
        for operation, threshold in thresholds.items():
            data = classes[operation]
            ctx.check(summary['thresholds_ms'][operation] == threshold, 'wrong threshold in tool summary')
            # Exceed uses exact scheduled-send nanoseconds. HdrHistogram p99 is
            # quantized, and may round just above an otherwise satisfied boundary.
            # Merge edit 2026-11-03 (spec Section 3, ruling D3-16): the p99 bound is judged per class by
            # binomial early stopping at confidence 0.99, not by the point estimate exceed <= 1%.
            ctx.check(early_stopping_pass(data['count'], data['exceed']),
                      '%s p99 not shown within %s ms (binomial early stopping, confidence 0.99: %d/%d over the '
                      'threshold; histogram p99 %s us)' %
                      (operation, threshold, data['exceed'], data['count'], data['corrected_us']['p99']))


class LoadJob:
    """Background public tool, using the same CPU placement as ctx.tool."""
    def __init__(self, ctx, args, name):
        self.ctx, self.name = ctx, name
        self.baseline_gets = self._get_responses()
        self.stdout = open(ctx.out / (name + '.stdout'), 'w')
        self.stderr = open(ctx.out / (name + '.stderr'), 'w')
        spawned = False
        try:
            self.proc = subprocess.Popen(['taskset', '-c', ctx.grader_cpus,
                str(ctx.tools_bin / args[0]), *args[1:]], stdout=self.stdout, stderr=self.stderr)
            spawned = True
        finally:
            if not spawned:
                self.stdout.close()
                self.stderr.close()
        self.started = time.monotonic()

    def _get_responses(self):
        obs = self.ctx.params['observability']
        return sum(value for labels, value in self.ctx.metrics().series(obs['metric_prefix'] + 'requests_total')
                   if labels.get(obs['label_op']) == 'GET')

    def wait_active(self):
        # Do not inject all faults during the load tool's process startup.
        deadline = time.monotonic() + 15
        while self.proc.poll() is None and time.monotonic() < deadline:
            if self._get_responses() >= self.baseline_gets + 1000:
                return
            time.sleep(0.05)
        raise Inconclusive('could not establish overlap with active WL-F1-A traffic')

    def finish(self, timeout=300):
        try:
            rc = self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.stop()
            self.ctx.fail('idload did not finish within operational timeout')
        self.stdout.close()
        self.stderr.close()
        self.ctx.check(rc == 0, 'idload failed: ' + (self.ctx.out / (self.name + '.stderr')).read_text()[-1000:])
        return json.loads((self.ctx.out / (self.name + '.json')).read_text())

    def stop(self):
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)
        self.stdout.close()
        self.stderr.close()


def fill(ctx):
    name = 'fill'
    args = ['idload', 'fill', '--kvp', ctx.kvp_json(), '--endpoints', ctx.endpoints_file(),
            '--workload', ctx.workload('WL-F1-A'), '--seed', str(ctx.seed),
            '--out', str(ctx.out / (name + '.json'))]
    tool_result(ctx, args, name, 900)
    summary = json.loads((ctx.out / (name + '.json')).read_text())
    ctx.check(summary['filled_keys'] == 1000000, 'WL-F1-A load phase incomplete')
    ctx.note('fill', summary)


def check_history(ctx, path, name):
    output = ctx.out / (name + '.check.json')
    args = ['idcheck', 'linearizability', '--model', 'kv-versioned', '--history', str(path),
            '--timeout', '120s', '--out', str(output), '--viz', str(ctx.out / (name + '.html'))]
    tool_result(ctx, args, name + '-checker', 150)
    result = json.loads(output.read_text())
    ctx.note(name + '_check', result)
    if result['result'] == 'Unknown':
        raise Inconclusive('idcheck could not decide this history within 120 seconds')
    ctx.check(result['result'] == 'Ok', 'nonlinearizable history; see ' + name + '.html')
    ctx.check(result['operations'] > 100, 'checker received too few operations')
    return result
