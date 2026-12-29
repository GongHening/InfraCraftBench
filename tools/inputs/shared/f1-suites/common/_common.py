# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Helpers shared by the F1 suites."""

from __future__ import annotations

import json
import socket
import struct
import threading
import time
from typing import Any

from cbtools.grader.context import InfraError
from cbtools.grader.stats import early_stopping_pass


def run_load(ctx, workload: str, rate: float, thresholds_ms: dict[str, float], *, window: float | None = None,
             warmup: float | None = None, no_load_phase: bool = False, tag: str = "load") -> dict[str, Any]:
    """Run idload against the deployment and return its summary (raises InfraError if the loader misbehaved)."""
    if ctx.quick:
        # Quick mode shortens the measurement window only. The warm-up stays as in the full protocol
        # (the workload's warmup_s unless the test sets one): steady state needs the background work
        # after the load phase, such as a first snapshot of everything loaded, to be done (spec §11.3
        # step 3). With a 15 s warm-up the D3 reference measured up to 2x its calibrated p99.
        window = min(window or 20.0, 20.0)
    args = ["idload", "run", "--kvp", ctx.kvp_json(), "--endpoints", ctx.endpoints_file(),
            "--workload", ctx.workload(workload), "--rate", str(rate), "--seed", str(ctx.seed),
            "--slo", ",".join(f"{k}={v}" for k, v in thresholds_ms.items()),
            "--out", str(ctx.out / f"{tag}.json")]
    if window is not None:
        args += ["--window", str(window)]
    if warmup is not None:
        args += ["--warmup", str(warmup)]
    if no_load_phase:
        args.append("--no-load-phase")
    p = ctx.tool(args, timeout=3600)
    if p.returncode != 0:
        raise InfraError(f"idload failed: {p.stderr[-300:]}")
    summary = json.loads((ctx.out / f"{tag}.json").read_text())
    if not summary.get("loader_ok"):
        raise InfraError(f"load generator self-check failed: {summary.get('loader_problems')}")
    return summary


def judge_slo(ctx, summary: dict[str, Any], classes: list[str], allowed: set[str], what: str) -> None:
    """Per-class binomial early stopping on 'good' requests; any disallowed status fails outright."""
    verdicts = {}
    for cl in classes:
        c = summary["classes"].get(cl)
        ctx.check(c is not None and c["count"] > 0, f"{what}: no {cl} requests were measured")
        errors = sum(v for k, v in c["statuses"].items() if k not in allowed) + c["timeouts"]
        disallowed_fast = sum(v for k, v in c["statuses"].items() if k not in allowed)
        bad = c["exceed"] + disallowed_fast
        ok = early_stopping_pass(c["count"], bad)
        verdicts[cl] = {"n": c["count"], "bad": bad, "errors": errors, "p99_us": c["corrected_us"]["p99"], "pass": ok}
        ctx.check(errors == 0, f"{what}: {errors} {cl} requests ended with a status other than "
                               f"{sorted(allowed)} or timed out ({c['statuses']})")
    ctx.note("slo", verdicts)
    for cl, v in verdicts.items():
        ctx.check(v["pass"], f"{what}: {cl} p99 not shown within the threshold "
                             f"({v['bad']} of {v['n']} requests too slow; p99 {v['p99_us']} us)")


def preload(ctx, keys: list[bytes], value: bytes, batch: int = 32) -> None:
    with ctx.connect() as c:
        for i in range(0, len(keys), batch):
            out = c.pipeline([("PUT", {"Key": k, "Value": value}, ()) for k in keys[i:i + batch]], timeout=60)
            bad = [r.status for r in out if not r.ok]
            ctx.check(not bad, f"preloading keys failed: {bad[:3]}")


def no_restarts(ctx, since_ms: int, what: str) -> None:
    ev = ctx.restarts_or_exits(since_ms)
    ctx.check(not ev, f"{what}: a server process exited or restarted: {ev[:2]}")


class Slowloris:
    """Connections that send a frame one byte at a time, at most one byte per second, and never finish it."""

    def __init__(self, ctx, n: int):
        self.ctx = ctx
        self.socks: list[socket.socket] = []
        self.stop = threading.Event()
        s = ctx.schema
        # A PUT announcing a 1 MiB body: it never completes within the test.
        self.frame = s.frame(s.opcode["PUT"], 1, b"", length_value=s.length_field_value(14 + (1 << 20)))
        host, port = ctx.addr("kv").rsplit(":", 1)
        for _ in range(n):
            sk = socket.create_connection((host, int(port)), timeout=10)
            self.socks.append(sk)
        self.t = threading.Thread(target=self.run, daemon=True)

    def start(self) -> "Slowloris":
        self.t.start()
        return self

    def run(self) -> None:
        i = 0
        while not self.stop.wait(1.0):
            for sk in self.socks:
                try:
                    if i < len(self.frame):
                        sk.send(self.frame[i:i + 1])
                    else:
                        sk.send(b"\x00")
                except OSError:
                    pass
            i += 1

    def close(self) -> None:
        self.stop.set()
        self.t.join(timeout=5)
        for sk in self.socks:
            sk.close()


def idle_connections(ctx, n: int) -> list:
    conns = []
    for _ in range(n):
        conns.append(ctx.connect(timeout=30))
    return conns


def rst_close(sk: socket.socket) -> None:
    sk.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    sk.close()


def now_ms() -> int:
    return int(time.time() * 1000)
