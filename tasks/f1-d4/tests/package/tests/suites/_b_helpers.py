# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Shared helpers for direct member probes, fault workloads and recovery checks.

KVP supplies the wire constants. The local _b2_load module provides the exact
binomial bound for workload sampling.
"""

import concurrent.futures
import functools
import hashlib
import json
import os
import random
import signal
import subprocess
import time
from pathlib import Path

from cbtools import kvp
from native_grader.context import Inconclusive

from _b2_load import exact_bound


MIB = 1 << 20


def observation_only(function):
    """Classify a functional client's timeout.

    KVP client timeouts reaching this wrapper are at least 5 s. A timeout fails the default
    response deadline. Short probes handle timeouts locally and explicitly bounded checks enforce
    their own deadlines. Faulted writes catch OSError at the send site and may have an
    indeterminate outcome.
    """
    @functools.wraps(function)
    def guarded(ctx):
        try:
            return function(ctx)
        except TimeoutError as exc:
            ctx.fail(f"a KVP request got no response within the client's timeout of 5 s or more "
                     f"(task book Section 3: a response later than 5000 ms counts as a failure): {exc}")
    return guarded


def service_key(node, service):
    """Identify services by node and name because every replica uses the same service name."""
    return getattr(node, "name", None), service["name"]


def server_kw(ctx):
    """Select the admin endpoint used for metrics and snapshots. Single-node tests use the default
    endpoint. Replicated tests use the bound leader."""
    return {"node": ctx.bound_node()} if getattr(ctx, "rebind", None) == "leader" else {}


def admin_stats_at(ctx, node=None, wait_s=30):
    """Poll the named member for up to wait_s after restart. The snapshot index belongs to that
    member even if leadership changes. With no node, read the bound server's stats."""
    if node is None:
        return ctx.admin_stats()
    got = {}

    def answered():
        got["code"], got["body"], _ = ctx.admin("GET", "/stats", node=node, timeout=2)
        return got["code"] == 200 and isinstance(got["body"], dict)

    ctx.check(ctx.wait_until(answered, timeout=wait_s, interval=0.2),
              f"admin stats of {node}, the member that took the snapshot, answered {got.get('code')}")
    return got["body"]


def _json_default(value):
    if isinstance(value, bytes):
        return {"bytes_hex": value.hex()}
    raise TypeError(f"unsupported evidence type: {type(value).__name__}")


def save(ctx, name, obj):
    (Path(ctx.out) / name).write_text(json.dumps(obj, indent=2, sort_keys=True, default=_json_default) + "\n")


def evidence(ctx, kind, **fields):
    """A separate monotonic fault log; D4 ctx.fault primitives are not used."""
    row = dict(kind=kind, monotonic_ns=time.monotonic_ns(), **fields)
    with (Path(ctx.out) / "fault-plan.jsonl").open("a") as f:
        f.write(json.dumps(row, sort_keys=True, default=_json_default) + "\n")
    return row


def until(ctx, deadline):
    """Wait for a specified fault/TTL time, never a guessed readiness time."""
    remaining = deadline - time.monotonic()
    if remaining > 0:
        ctx.wait_until(lambda: time.monotonic() >= deadline,
                       timeout=remaining, interval=min(0.02, remaining))


def blob(seed, label, size):
    """Reproducible, non-repeating binary payload, including embedded zero bytes."""
    return hashlib.shake_256(f"{seed}:{label}".encode()).digest(size)


def prefix_end(prefix):
    for i in range(len(prefix) - 1, -1, -1):
        if prefix[i] != 255:
            return prefix[:i] + bytes([prefix[i] + 1])
    return b""  # no finite upper bound


def ok(ctx, response, what):
    ctx.check(response.status == "OK", f"{what}: {response.status}")
    return response


class Job:
    """Propagate worker exceptions through Future.result(), including assertions."""

    def __init__(self, fn, *args, **kwargs):
        self.pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
        self.future = self.pool.submit(fn, *args, **kwargs)

    def done(self):
        return self.future.done()

    def result(self, timeout=150):
        try:
            return self.future.result(timeout=timeout)
        except concurrent.futures.TimeoutError as exc:
            # A Future timeout is infrastructure/coverage, not a new SUT bound.
            if self.future.done():
                raise  # a TimeoutError raised by the function itself
            raise Inconclusive("background activity exceeded verifier observation budget") from exc
        finally:
            self.pool.shutdown(wait=False)


def crash(ctx, mode="kill"):
    evidence(ctx, "crash_begin", mode=mode)
    if mode == "kill":
        result = {"kill_time_ms": ctx.kill_all()}
    else:
        result = ctx.power_loss(torn=(mode == "torn"))
    evidence(ctx, "crash_end", mode=mode, result=result)
    return result


def sigterm_stop(ctx, bound_s=5.0):
    """Stop every server process before the grader changes its files.

    Before modifying files, send SIGTERM to every running service and wait for exit.
    REQ-F1-OPS-001 requires exit code 0 within 5000 ms. Allow 1 s for observation and reject
    services that remain active or restart. A controlled shutdown preserves scratch data.
    """
    running = [(n, v) for n, v in ctx.services() if v["state"] == "running"]
    pids = {service_key(n, v): v["pid"] for n, v in running}
    evidence(ctx, "sigterm_begin", services=[[*service_key(n, v), v["pid"]] for n, v in running])
    start = time.monotonic()
    for n, v in running:
        try:
            ctx.cluster.signal(v["name"], "TERM", node=n)
        except RuntimeError as exc:  # the process may have exited meanwhile; the wait below decides
            evidence(ctx, "sigterm_not_delivered", service=list(service_key(n, v)), error=str(exc))

    def gone():
        return all(not (v["state"] == "running" and pids.get(service_key(n, v)) == v["pid"])
                   for n, v in ctx.services())

    exited = ctx.wait_until(gone, timeout=bound_s + 1.0, interval=0.05)
    states = [[service_key(n, v)[0], v] for n, v in ctx.services()]
    evidence(ctx, "sigterm_end", exited=exited, seconds=time.monotonic() - start, services=states)
    ctx.check(exited, f"REQ-F1-OPS-001: a server process was still running {bound_s + 1.0:.0f} s after SIGTERM "
                      f"(it MUST exit with code 0 within 5000 ms; deploy.md Section 8: the grader stops the "
                      f"processes with SIGTERM before it changes their files): {states}")
    again = [s for s in states if s[1]["state"] in ("running", "backoff")]
    ctx.check(not again, f"REQ-F1-OPS-001: after SIGTERM a server process exited in a way that its restart "
                         f"policy restarts (it MUST exit with code 0, which deploy.md Section 8 does not "
                         f"restart): {again}")
    return time.monotonic() - start


def recover(ctx, observation_s=120):
    """Restart every stopped service after a crash and wait for readiness.

    REQ-F1-REC-001 requires an observed restart to reach readiness. Exit or prolonged
    unavailability fails that requirement. A start that the harness cannot observe is
    inconclusive. A refused KVP connection after readiness violates REQ-F1-OBS-002. The 30 s
    REC-002 deadline is checked in b_operations.py.
    """
    start = time.monotonic()
    before = {service_key(n, v): (v["pid"], v["started_at_ms"], v["restarts"], v["state"])
              for n, v in ctx.services()}
    ctx.restart(wait_ready=False)
    ready = ctx.wait_until(lambda: ctx.http("admin", "/readyz", timeout=0.5)[0] == 200,
                           timeout=observation_s, interval=0.05)
    evidence(ctx, "recovery_observed", ready=ready, seconds=time.monotonic() - start)
    if not ready:
        pairs = [(service_key(n, v), v) for n, v in ctx.services()]
        states = [v for _, v in pairs]
        started = all(k in before and
                      (before[k][3] == "running" or
                       (v["pid"], v["started_at_ms"], v["restarts"]) != before[k][:3])
                      for k, v in pairs)
        # A node-agent restart RPC can race its supervisor finishing. Do not
        # blame the service if it was never actually started by the harness.
        if not started or not states:
            raise Inconclusive("the harness did not observably start every service again; no SUT verdict")
        if all(v["state"] in ("exited", "failed") for v in states):
            ctx.fail(f"REQ-F1-REC-001: all services exited instead of recovering (the server MUST start "
                     f"and become ready): {states}")
        ctx.fail(f"REQ-F1-REC-001: the server was started again but not ready within {observation_s} s "
                 f"(it MUST start and become ready; REC-002 allows 30 s after 1024 MiB): {states}")
    try:
        with ctx.connect():
            pass
    except (ConnectionError, RuntimeError) as exc:
        ctx.fail(f"REQ-F1-OBS-002: readiness answered 200 but the KVP listener did not serve a new "
                 f"connection ({type(exc).__name__}: {exc})")


class Ledger:
    """Sequential, definite successful writes only; no inferred lost-write outcomes."""

    def __init__(self, ctx, name="data/"):
        self.ctx = ctx
        self.prefix = ctx.key(name)
        self.rows = {}  # key -> (value or None, acknowledged version, deletion invocation)
        self.writes = 0

    def key(self, i):
        return self.prefix + f"{i:06d}".encode()

    def put(self, conn, key, value, **kwargs):
        sent = time.monotonic()
        r = ok(self.ctx, conn.put(key, value, **kwargs), "ledger PUT")
        old = self.rows.get(key)
        possible = {old[1] + 1} if old else {1}
        if old and old[0] is None and time.monotonic() - old[2] >= 60:
            possible.add(1)
        self.ctx.check(r["Version"] in possible, f"PUT version {r['Version']} not in {possible}")
        self.rows[key] = (value, r["Version"], sent)
        self.writes += 1
        return r

    def delete(self, conn, key, **kwargs):
        old = self.rows[key]
        sent = time.monotonic()
        r = ok(self.ctx, conn.delete(key, **kwargs), "ledger DELETE")
        self.ctx.check(r["Version"] == old[1] + 1, "DELETE version did not increment")
        self.rows[key] = (None, r["Version"], sent)
        self.writes += 1
        return r

    def verify(self, scan=False, whole=False, deadline=None):
        with self.ctx.connect() as c:
            for key, (value, version, _) in self.rows.items():
                if deadline is not None and time.monotonic() >= deadline:
                    raise Inconclusive("bounded fault observation budget exhausted")
                r = c.get(key)
                assert_read(self.ctx, r, value, version, key)
            if scan:
                expected = [(k, v[1], v[0]) for k, v in sorted(self.rows.items()) if v[0] is not None]
                got = scan_range(self.ctx, c, b"" if whole else self.prefix,
                                 b"" if whole else prefix_end(self.prefix), 7, deadline=deadline)
                self.ctx.check(got == expected, "SCAN differs from acknowledged live ledger")
        self.ctx.note("ledger", {"acknowledged_writes": self.writes, "keys": len(self.rows)})

    def dump(self, name="ledger.json"):
        save(self.ctx, name, [{"key_hex": k.hex(), "version": v[1], "deleted": v[0] is None,
                              "bytes": len(v[0]) if v[0] is not None else 0,
                              "sha256": hashlib.sha256(v[0]).hexdigest() if v[0] is not None else None}
                             for k, v in sorted(self.rows.items())])


def probe_member(ctx, member, ledger, ready):
    """Inspect answers from this member itself, without following redirects to a healthy peer."""
    try:
        conn = kvp.connect(ctx.schema, ctx.node_addr(member), timeout=5 if ready else 0.25)
    except (OSError, RuntimeError):
        ctx.check(not ready, f"ready member {member} did not accept KVP")
        return
    replies = {}
    with conn:
        for key, (value, version, _) in ledger.rows.items():
            try:
                reply = conn.get(key)
            except OSError:
                ctx.check(not ready, f"ready member {member} stopped answering KVP")
                break
            replies[reply.status] = replies.get(reply.status, 0) + 1
            if reply.status not in ("UNAVAILABLE", "TIMEOUT", "NOT_LEADER"):
                assert_read(ctx, reply, value, version, key)
    ctx.note(f"direct_replies_{member}", replies)


def assert_read(ctx, response, value, version, key=b""):
    if value is None:
        ctx.check(response.status == "NOT_FOUND", f"deleted key {key!r}: {response.status}")
    else:
        ok(ctx, response, f"GET {key!r}")
        ctx.check(response["Version"] == version, f"GET {key!r}: acknowledged version changed")
        ctx.check(response["Value"] == value, f"GET {key!r}: acknowledged value changed")


def scan_range(ctx, conn, start, end, limit=1000, max_pages=1000000, deadline=None):
    result, cursor = [], b""
    for _ in range(max_pages):
        if deadline is not None and time.monotonic() >= deadline:
            raise Inconclusive("bounded fault scan observation budget exhausted")
        r = ok(ctx, conn.scan(start, end, limit, cursor), "SCAN")
        entries = r["Entries"]
        ctx.check(len(entries) <= limit, "SCAN page exceeds Limit")
        for e in entries:
            k = e["Key"]
            ctx.check(k >= start and (not end or k < end), "SCAN escaped the requested range")
            ctx.check(not result or result[-1][0] < k, "SCAN did not advance in byte order")
            result.append((k, e["Version"], e["Value"]))
        cursor = r["NextCursor"]
        ctx.check(entries or not cursor, "empty SCAN page carried a continuation")
        if not cursor:
            return result
    raise Inconclusive("SCAN exhausted the verifier page budget")


def seeded_ledger(ctx, count=24, value_bytes=4096):
    ledger = Ledger(ctx)
    rng = random.Random(ctx.seed)
    with ctx.connect() as c:
        for i in range(count):
            size = rng.choice([0, 1, 1024, value_bytes])
            ledger.put(c, ledger.key(i), blob(ctx.seed, f"initial-{i}", size))
        for i in range(0, count, 3):
            ledger.put(c, ledger.key(i), blob(ctx.seed, f"replacement-{i}", value_bytes))
        for i in range(1, count, 4):
            ledger.delete(c, ledger.key(i))
    ledger.dump()
    return ledger


def snapshot(ctx, acknowledged=0, name="snapshot", observation_s=120):
    """409 is valid; automatic snapshots may contribute additional increments.

    Target the same member for the snapshot, counter and stats. REQ-F1-OBS-001 covers missing
    metrics and REQ-F1-SNP-004 covers endpoint responses.
    """
    until(ctx, time.monotonic() + 2)  # observability card's quiescent window
    target = server_kw(ctx)
    before = ctx.metrics().get(ctx.metric_name("snapshots_total"))
    ctx.check(before is not None, "REQ-F1-OBS-001: snapshots counter missing")
    start = time.monotonic()
    responses = []
    while time.monotonic() - start < observation_s:
        code, body, _ = ctx.admin("POST", "/snapshot", timeout=observation_s, **target)
        responses.append(code)
        if code == 200:
            ctx.check(isinstance(body, dict) and isinstance(body.get("snapshot_index"), int),
                      "REQ-F1-SNP-004: snapshot 200 lacks integer snapshot_index")
            until(ctx, time.monotonic() + 2)
            after = ctx.metrics().get(ctx.metric_name("snapshots_total"))
            stats = ctx.admin_stats()
            ctx.check(after is not None and after >= before + 1,
                      "REQ-F1-SNP-004: persisted snapshot did not increment snapshots counter")
            ctx.check(stats["snapshot_index"] >= acknowledged,
                      "REQ-F1-SNP-004: snapshot_index does not cover all writes acknowledged before POST")
            ctx.note(name, {"counter_before": before, "counter_after": after,
                            "acknowledged_before": acknowledged, "stats": stats,
                            "responses": responses, "seconds": time.monotonic() - start})
            return stats["snapshot_index"]
        if code == 0:
            # A missing answer exceeds the default 5000 ms limit. A 409 throughout the observation
            # budget is inconclusive.
            ctx.fail(f"REQ-F1-SNP-004: POST snapshot got no answer within {observation_s} s (task book "
                     f"Section 3: a response later than 5000 ms counts as a failure)")
        ctx.check(code == 409, f"REQ-F1-SNP-004: snapshot endpoint returned {code}: {body}")
        until(ctx, time.monotonic() + 0.05)
    raise Inconclusive("only concurrent-snapshot conflicts observed; no specified snapshot completion deadline")


def load_args(ctx, name, workload, *, rate=None, window=None, warmup=None,
              no_load=False, slo=None, seed=None, fill=False, verify_keys=False, load_versions=None):
    out = Path(ctx.out) / f"{name}.json"
    args = ["idload", "fill" if fill else "run", "--kvp", ctx.kvp_json(),
            "--endpoints", ctx.endpoints_file(), "--workload", ctx.workload(workload),
            "--seed", str(ctx.seed if seed is None else seed), "--out", str(out)]
    for option, value in (("--rate", rate), ("--window", window), ("--warmup", warmup), ("--slo", slo)):
        if value is not None:
            args += [option, str(value)]
    if no_load:
        args.append("--no-load-phase")
    if verify_keys:
        args.append("--verify-keys")
    if load_versions is not None:
        args.extend(["--load-versions", str(load_versions)])
    return args


def load_summary(ctx, name, result, fill=False):
    out = Path(ctx.out) / f"{name}.json"
    (Path(ctx.out) / f"{name}.stderr").write_text(result.stderr)
    if result.returncode != 0 or not out.exists():
        raise Inconclusive(f"idload could not produce {name}: {result.stderr[-500:]}")
    summary = json.loads(out.read_text())
    if not fill and not summary.get("loader_ok", False):
        raise Inconclusive(f"load-generator self-check failed: {summary.get('loader_problems')}")
    return summary


def tool_run(ctx, name, workload, *, timeout=1200, **kwargs):
    args = load_args(ctx, name, workload, **kwargs)
    return load_summary(ctx, name, ctx.tool(args, timeout=timeout), fill=kwargs.get("fill", False))


class ToolProcess:
    """Public tool on grader CPUs, with deterministic cleanup on all exit paths."""

    def __init__(self, ctx, name, args):
        self.args = args
        self.stdout_path = Path(ctx.out) / f"{name}.stdout"
        self.stderr_path = Path(ctx.out) / f"{name}.stderr"
        command = ["taskset", "-c", ctx.grader_cpus, str(Path(ctx.tools_bin) / args[0]), *args[1:]]
        with self.stdout_path.open("w") as stdout, self.stderr_path.open("w") as stderr:
            self.proc = subprocess.Popen(command, stdout=stdout, stderr=stderr, start_new_session=True)

    def done(self):
        return self.proc.poll() is not None

    def result(self, timeout=1200):
        try:
            rc = self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired as exc:
            self.close()
            raise Inconclusive("public tool exceeded its observation budget") from exc
        return subprocess.CompletedProcess(self.args, rc, self.stdout_path.read_text(), self.stderr_path.read_text())

    def close(self):
        if self.proc.poll() is None:
            try:
                os.killpg(self.proc.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                self.proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                os.killpg(self.proc.pid, signal.SIGKILL)
                self.proc.wait(timeout=3)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


def latency_bound_ns(ctx, summary, op, bound_ms):
    """Count refusals and delays additively. A slow refusal contributes twice.

    The deduplicated count is diagnostic. The absolute threshold checks
    consistency of the two order statistics. The supervisor compares speed.
    """
    cl = summary["classes"][op]
    bound = exact_bound(ctx, cl, ok_only=True)
    n, budget = cl["count"], cl["p99_max_bad"]
    statuses, timeouts = cl["statuses"], cl["timeouts"]
    ctx.check(statuses.get("OK", 0) > 0, f"no successful measured {op}")
    ctx.check(summary["thresholds_ms"].get(op) == bound_ms, "wrong idload latency threshold")
    refused = n - statuses["OK"] - timeouts
    exceed, overlap = cl["exceed"], cl["exceed_non_ok"]
    ctx.check(type(exceed) is int and timeouts <= exceed <= n and type(overlap) is int
              and max(0, exceed - timeouts - statuses["OK"]) <= overlap <= min(refused, exceed - timeouts),
              f"{op}: inconsistent exceed and non-OK counts")
    bad = exceed + refused
    unique = bad - overlap
    passed, passed_unique = bad <= budget, unique <= budget
    alt = cl.get("p99_bound_unique_ns")
    ctx.check(type(alt) is int and 0 <= alt <= bound
              and (bound <= bound_ms * 1e6) == passed and (alt <= bound_ms * 1e6) == passed_unique,
              f"{op}: exact latency bounds disagree with threshold counts")
    ctx.note(f"{op}_latency", {"count": n, "exceed": exceed, "not_allowed": refused, "bad": bad,
                              "bound_ms": bound_ms, "early_stopping_pass": passed, "statuses": statuses,
                              "corrected_us": cl["corrected_us"], "timeouts": timeouts, "max_bad": budget,
                              "bad_unique": unique, "bound_ns": bound, "bound_unique_ns": alt})
    ctx.note("absolute_slo", {**ctx.notes.get("absolute_slo", {}),
                              op: {"threshold_ms": bound_ms, "count": n, "exceed": exceed,
                                   "bad": bad, "pass": passed, "bad_unique": unique, "pass_unique": passed_unique}})
    return bound


def check_history_file(ctx, name, timeout_s=120, model="kv-versioned"):
    """Use kv-session for session histories from b_end_to_end and kv-versioned for ordinary
    histories."""
    out = Path(ctx.out) / f"{name}.check.json"
    p = ctx.tool(["idcheck", "linearizability", "--model", model, "--history",
                  str(Path(ctx.out) / f"{name}.jsonl"), "--timeout", f"{timeout_s}s",
                  "--out", str(out), "--viz", str(Path(ctx.out) / f"{name}.violation.html")],
                 timeout=timeout_s + 30)
    if p.returncode != 0 or not out.exists():
        raise Inconclusive(f"idcheck could not run: {p.stderr[-500:]}")
    result = json.loads(out.read_text())
    ctx.note("linearizability", result)
    if result.get("result") == "Unknown":
        raise Inconclusive("linearizability checker exhausted its search budget")
    ctx.check(result.get("result") == "Ok", f"history is not linearizable: {result}")
    return result
