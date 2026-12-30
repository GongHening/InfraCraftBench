# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""OPS suite: graceful shutdown, capacity recovery, the deployment contract. Each test redeploys."""

from __future__ import annotations

import json
import socket
import time
import urllib.error
import urllib.request

from cbtools import kvp
from _common import no_restarts, now_ms, preload


class _Stream:
    """The bytes of a connection read as frames, keeping what was received of a frame that is not complete."""

    def __init__(self, ctx, c):
        self.schema, self.sock = ctx.schema, c.sock
        self.frames: list = []
        self.buf = bytearray()

    def read(self, until_started: int | None, deadline: float) -> str:
        """Read until `until_started` frames have begun to arrive (complete ones plus a partial one),
        or, with None, until the connection ends or the deadline passes. Returns "started", "closed"
        (EOF or reset) or "timeout"."""
        while True:
            while True:
                fr, used = kvp.split_frame(self.schema, self.buf)
                if fr is None:
                    break
                self.frames.append(fr)
                del self.buf[:used]
            if until_started is not None and len(self.frames) + (1 if self.buf else 0) >= until_started:
                return "started"
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return "timeout"
            self.sock.settimeout(remaining)
            try:
                chunk = self.sock.recv(1 << 20)
            except socket.timeout:
                return "timeout"
            except (ConnectionResetError, BrokenPipeError):
                return "closed"
            if not chunk:
                return "closed"
            self.buf += chunk


def sigterm_drain(ctx):
    """REQ-F1-OPS-001 and REQ-F1-OBS-002: on SIGTERM answer every request frame the process had read, refuse
    new connections, stop answering /readyz 200 from 500 ms on, and exit 0 within 5 s.

    Only frames the server process has read must be answered (a server may stop reading at 16 MiB of
    backlog, REQ-F1-RES-003), so the test proves reading by a response that has started to arrive: it
    pipelines 1 MiB GETs, reads until the third response has begun, and only then sends SIGTERM. A
    response that has begun, and every response before it, must arrive complete; the responses received
    must be the first requests, without a gap, because a frame can only be read after the frames before it."""
    s = ctx.schema
    key = ctx.key("drain")
    value = b"\x3c" * (1 << 20)
    preload(ctx, [key], value)
    c = ctx.connect()
    n, base = 12, 5000
    # 12 MiB of responses: more than the socket buffers hold, so the server is still writing when SIGTERM
    # arrives, and below the 16 MiB at which it may stop reading, so a server that obeys RES-003 has read
    # every frame (and leaves no unread bytes whose close would reset the connection).
    c.send(b"".join(s.request("GET", base + i, {"Key": key}) for i in range(n)))
    stream = _Stream(ctx, c)
    end = stream.read(3, time.monotonic() + 10.0)
    if end != "started":
        c.close()
        ctx.fail(f"before SIGTERM only {len(stream.frames)} of {n} pipelined GETs were answered and the third "
                 f"response had not begun to arrive within 10 s ({end})")
    node = ctx.server_node()
    services = [v for v in ctx.cluster.services(node)[node.name] if v["state"] == "running"]
    ctx.check(services, "no running service to signal")
    t_sig = now_ms()
    m_sig = time.monotonic()
    for svc in services:
        ctx.cluster.signal(svc["name"], "TERM", node=node)
    time.sleep(0.2)
    # New connections must not be served.
    try:
        nc = ctx.raw(timeout=1.0)
        try:
            r = nc.hello()
            ctx.check(not r.ok, "a connection opened after SIGTERM was served (HELLO answered OK)")
        except (TimeoutError, ConnectionError, OSError):
            pass
        finally:
            nc.close()
    except OSError:
        pass  # refused: good
    exited = [False]

    def exit_seen() -> bool:
        exited[0] = exited[0] or any(e["kind"] == "exit" for e in ctx.restarts_or_exits(t_sig))
        return exited[0]

    def ready_probe() -> None:
        # From 500 ms after SIGTERM until the process exits, /readyz must not answer 200.
        if time.monotonic() - m_sig < 0.5 or exit_seen():
            return
        st, _ = ctx.http("admin", "/readyz", timeout=0.5)
        if st == 200 and not exit_seen():
            ctx.fail(f"/readyz answered 200 {1000 * (time.monotonic() - m_sig):.0f} ms after SIGTERM, "
                     "before the process exited")

    # The client keeps its receive window closed for a while, so a server that drains correctly is still
    # draining (blocked on the stalled connection) while /readyz is probed. A stalled client may not make
    # the server close the connection (REQ-F1-RES-003).
    while time.monotonic() - m_sig < 1.2:
        ready_probe()
        time.sleep(0.1)
    end = stream.read(None, m_sig + 4.5)
    c.close()
    frames, partial = stream.frames, len(stream.buf)
    ids = [fr.request_id for fr in frames]
    ctx.note("responses_complete", len(frames))
    ctx.note("ended_by", end)
    ctx.check(partial == 0, f"{partial} bytes of a response that had begun to arrive were received, "
                            f"but the response never completed ({len(frames)} complete; {end}): a response "
                            "for a request the server had read was lost")
    ctx.check(sorted(ids) == [base + i for i in range(len(ids))],
              f"the responses received are not the first requests: RequestIds {sorted(i - base for i in ids)} "
              "(0-based); a frame is read only after the frames before it, so every frame before an "
              "answered one was read and has to be answered")
    stepped = 0
    for i, fr in enumerate(frames):
        r = s.parse_response(fr)
        if ctx.rebind and r.status in ("NOT_LEADER", "TIMEOUT", "UNAVAILABLE"):
            # A leader that steps down while draining may answer a read without data (kvp.md
            # Sections 1.10 and 5); the request still got its response.
            stepped += 1
        else:
            ctx.check(r.ok and r["Value"] == value, f"response {i} after SIGTERM: {r.status}")
    if ctx.rebind:
        ctx.note("answered_without_data", stepped)
    ok = ctx.wait_until(lambda: (ready_probe(), exit_seen())[1], timeout=6.0 - (time.monotonic() - m_sig), interval=0.1)
    ctx.check(ok, "the server process did not exit within 5 s of SIGTERM")
    exits = [e for e in ctx.restarts_or_exits(t_sig) if e["kind"] == "exit"]
    ctx.note("exits", exits)
    for e in exits:
        ctx.check(e["detail"] == "exit_code=0", f"exit after SIGTERM: {e['detail']}, expected exit code 0")
        ctx.check(e["time_ms"] - t_sig <= 5000, f"exit {e['time_ms'] - t_sig} ms after SIGTERM (limit 5000 ms)")


def fill_delete_recover(ctx):
    """REQ-F1-RES-001 s1/s2 at the scale of an operator: fill, delete everything, write again, no restart."""
    cap = 32 << 20
    ctx.redeploy(capacity_bytes=cap)
    since = now_ms()
    v = b"\x11" * (64 * 1024)
    with ctx.connect() as c:
        n = 0
        while True:
            r = c.put(b"fill-%06d" % n, v)
            if r.status == "NO_SPACE":
                break
            ctx.check(r.ok, f"PUT while filling: {r.status}")
            n += 1
            ctx.check(n < 10_000, "capacity never reached")
        per = len(b"fill-000000") + len(v)
        ctx.check(n == cap // per, f"{n} values fit; the used-bytes formula allows exactly {cap // per}")
        for i in range(n):
            r = c.delete(b"fill-%06d" % i)
            ctx.check(r.ok, f"DELETE while emptying: {r.status}")
        used = c.stats()["UsedBytes"]
        ctx.check(used == n * len(b"fill-000000"), f"after deleting everything UsedBytes is {used}")
        per2 = len(b"again-000000") + len(v)
        expect = (cap - used) // per2
        m = 0
        while True:
            r = c.put(b"again-%06d" % m, v)
            if r.status == "NO_SPACE":
                break
            ctx.check(r.ok, f"PUT after emptying: {r.status}")
            m += 1
            ctx.check(m <= expect, "more values fit than the capacity allows")
        ctx.check(m == expect, f"after emptying, {m} values fit; expected {expect}")
    no_restarts(ctx, since, "during fill and delete")


def _answers(url: str) -> bool:
    """Whether anything answers HTTP at url within 1 s (any status counts)."""
    try:
        with urllib.request.urlopen(url, timeout=1.0):
            return True
    except urllib.error.HTTPError:
        return True
    except (urllib.error.URLError, OSError):
        return False


def deploy_contract(ctx):
    """REQ-F1-DEP-001: status output, down stops everything, a fresh up works again."""
    p = ctx.deploy_cli(["status"])
    lines = p.stdout.decode(errors="replace").strip().splitlines()
    ctx.check(p.returncode == 0 and len(lines) == 1, f"deploy.sh status: exit {p.returncode}, {len(lines)} lines")
    doc = json.loads(lines[0])
    ctx.check(doc.get("ready") is True, f"deploy.sh status: {doc}")
    p = ctx.deploy_cli(["down"])
    ctx.check(p.returncode == 0, f"deploy.sh down exited {p.returncode}: {p.stderr[-200:]!r}")
    running = [v for vs in ctx.cluster.services().values() for v in vs if v["state"] in ("running", "backoff")]
    ctx.check(not running, f"services still running after deploy.sh down: {[v['name'] for v in running]}")
    if ctx.rebind:  # no node may answer; with every node down there is no leader to re-bind to
        answering = [n for n in ctx.node_names() if _answers(f"http://{ctx.node_addr(n, 'admin')}/healthz")]
        ctx.check(not answering, f"admin endpoints still answer after down: {answering}")
    else:
        ctx.check(ctx.http("admin", "/healthz", timeout=1.0)[0] == 0, "the admin endpoint still answers after down")
    eps = ctx.redeploy()
    ctx.check(set(eps["services"]) >= {"kv", "admin", "metrics"}, f"endpoints after a fresh up: {eps}")
    with ctx.connect() as c:
        ctx.check(c.ping().ok, "PING after a fresh up")
