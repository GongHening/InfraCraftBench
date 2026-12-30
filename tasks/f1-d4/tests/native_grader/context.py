"""What a hidden test sees: endpoints, the cluster, the variant's constants and
helpers. Tests raise TestFailure (or any AssertionError) to fail and
Inconclusive when a checker cannot decide."""

from __future__ import annotations

import http.client
import json
import resource
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Callable

from cbtools.protocols import kvp
from native_grader import promparse
from cbtools.runtime import InfraError
from cbtools.runtime.namespace import LocalCluster, SignalTargetGone

# Defaults of the calibration keys that bound waiting for a leader after a crash (bound_node):
# REQ-F1-REC-002's rec_ready_s and REQ-F1-REP-004's t_recover_ms.
REC_READY_S = 30.0
T_RECOVER_MS = 10000


class TestFailure(AssertionError):
    pass


class Inconclusive(Exception):
    pass


class TestContext:
    def __init__(self, *, pkg: Path, out_dir: Path, test: dict[str, Any], seed: int, schema: kvp.Schema,
                 hidden: dict[str, Any], constants: dict[str, Any], endpoints: dict[str, Any],
                 get_cluster: Callable[[], LocalCluster], tools_bin: Path, grader_cpus: str,
                 redeploy: Callable[..., dict[str, Any]], deploy_cli: Callable[[list[str]], Any], quick: bool,
                 run_index: int = 0):
        self.pkg = pkg
        self.out = out_dir
        self.test = test
        self.seed = seed
        self.run_index = run_index  # 0-based; lets a test cover its cases in a fixed order across runs
        self.schema = schema
        self.hidden = hidden
        self.params = hidden["params"]
        self.cal = hidden["calibration"]
        self.cc = constants
        self.endpoints = endpoints
        self._get_cluster = get_cluster
        self.tools_bin = tools_bin
        self.grader_cpus = grader_cpus
        self._redeploy = redeploy
        self._deploy_cli = deploy_cli
        self.quick = quick
        self.notes: dict[str, Any] = {}
        self.out.mkdir(parents=True, exist_ok=True)
        # Ladder inheritance (spec §1): a test written for a single-node depth runs on a replicated one
        # with rebind "leader": "the server" means the current leader, re-resolved after anything that
        # can move it (crash, power loss, restart, redeploy); its connections follow NOT_LEADER. Its
        # fault-volume calls go to the leader's volume, or with volumes "members" to every member's.
        self.rebind = test.get("rebind")
        self.volumes = test.get("volumes", "leader")
        self._leader: str | None = None
        # Monotonic time of the last crash, power loss or restart, until a leader is bound after it.
        self._recovering_since: float | None = None

    @property
    def cluster(self) -> LocalCluster:
        """The current deployment's cluster (it changes when a test redeploys)."""
        return self._get_cluster()

    # ------------------------------------------------------------ addressing
    def addr(self, service: str = "kv", i: int = 0) -> str:
        if self.rebind == "leader" and i == 0:
            return self.node_addr(self.bound_node(), service)
        return self.endpoints["services"][service][i]

    def bound_node(self) -> str:
        """The node a rebound test addresses as "the server": the current leader."""
        if self._leader is None:
            self._leader = self._await_leader()
        return self._leader

    def _await_leader(self) -> str:
        if self._recovering_since is None:
            # REQ-F1-REP-004 s2: within 10000 ms after the readiness gate the members report one leader.
            found = self.leader(timeout=10)
            if found is None:
                self.fail("no leader within 10 s of the readiness gate (REQ-F1-REP-004: within 10000 ms the "
                          "cluster status of every running member must report one and the same leader)")
            return found
        # After a crash, power loss or restart the members recover first and are not ready meanwhile
        # (REQ-F1-REC-003). Read with REQ-F1-REC-002, that fault ends for REQ-F1-REP-004 s1 when every node
        # answers its readiness endpoint again, at the latest rec_ready_s after the crash or restart.
        # After another t_recover_ms, and never sooner than t_recover_ms after this call, the
        # members must name a leader. A leader found earlier is bound at once. The rec_ready_s count from the
        # grader's crash or restart, up to about 1 s before a restart policy starts the processes.
        rec_s = float(self.cal.get("rec_ready_s", REC_READY_S))
        settle_s = float(self.cal.get("t_recover_ms", T_RECOVER_MS)) / 1000
        first = time.monotonic()
        since, ready = self._recovering_since, None
        while True:
            if self._leader is not None:  # bound meanwhile by another thread
                return self._leader
            found = self.leader(timeout=0)
            if found is not None:
                self._recovering_since = None
                return found
            mark = self._recovering_since
            if mark is not None and mark > since:  # restarted after the crash: count from the restart
                since, ready = mark, None
            if ready is None and self._all_ready():
                ready = time.monotonic()
            end = since + rec_s if ready is None else min(ready, since + rec_s)
            if time.monotonic() >= max(first, end) + settle_s:
                seen = (f"every node answered /readyz 200 {ready - since:.1f} s after it" if ready is not None
                        else f"not every node answered /readyz 200 within {rec_s:.0f} s of it")
                self.fail(f"no leader within {settle_s:.0f} s of the end of the crash or restart ({seen}): "
                          f"REQ-F1-REP-004 requires definite answers {settle_s * 1000:.0f} ms after the last "
                          f"fault ended, and a crash ends when every node is ready again, at the latest "
                          f"{rec_s:.0f} s after it (REQ-F1-REC-002, REC-003)")
            time.sleep(0.1)

    def _all_ready(self) -> bool:
        """Every node's readiness endpoint answers 200, as the deployment readiness gate requires."""
        for a in self.endpoints["services"]["admin"]:
            try:
                with urllib.request.urlopen(f"http://{a}/readyz", timeout=0.5) as r:
                    if r.status != 200:
                        return False
            except (urllib.error.URLError, OSError, http.client.HTTPException):
                return False
        return True

    def unbind(self) -> None:
        """Forget the bound leader (it may have moved)."""
        self._leader = None

    def server_node(self) -> Any:
        """The node that runs "the server": the bound leader of a rebound test, else the first node."""
        return self.cluster.node(self.bound_node()) if self.rebind == "leader" else self.cluster.nodes[0]

    def _relocate(self) -> str:
        self.unbind()
        return self.addr("kv")

    def key(self, name: str | bytes) -> bytes:
        """A key unique to this test and seed, so tests sharing a deployment never collide."""
        if isinstance(name, str):
            name = name.encode()
        return f"{self.test['id']}/{self.seed}/".encode() + name

    def connect(self, caps: list[str] | None = None, timeout: float = 10.0) -> kvp.Conn:
        if self.rebind == "leader":
            return kvp.leader_connect(self.schema, self.addr("kv"), self._relocate, caps, timeout)
        return kvp.connect(self.schema, self.addr("kv"), caps, timeout)

    def raw(self, timeout: float = 10.0) -> kvp.Conn:
        return kvp.Conn(self.schema, self.addr("kv"), timeout)

    # ------------------------------------------------------------ HTTP
    def http(self, service: str, path: str, method: str = "GET", timeout: float = 5.0) -> tuple[int, bytes]:
        req = urllib.request.Request(f"http://{self.addr(service)}{path}", method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.status, r.read()
        except urllib.error.HTTPError as e:
            return e.code, e.read()
        except (urllib.error.URLError, OSError) as e:
            return 0, str(e).encode()

    def metrics(self) -> promparse.Exposition:
        st, body = self.http("metrics", "/metrics")
        self.check(st == 200, f"GET /metrics returned {st}")
        return promparse.parse(body.decode(errors="replace"))

    def metric_name(self, suffix: str) -> str:
        return self.params["observability"]["metric_prefix"] + suffix

    def admin_stats(self) -> dict[str, Any]:
        st, body = self.http("admin", self.params["admin"]["prefix"] + "/stats")
        self.check(st == 200, f"admin stats returned {st}")
        return json.loads(body)

    # ------------------------------------------------------------ processes
    def procstat(self) -> dict[str, Any]:
        if self.rebind == "leader":
            return self.cluster.procstat(self.cluster.node(self.bound_node()))
        return self.cluster.procstat()

    def sut_rss(self) -> int:
        return int(self.procstat()["total_rss_bytes"])

    def sut_fds(self) -> int:
        return int(self.procstat()["total_fds"])

    def lifecycle(self) -> list[dict[str, Any]]:
        """Service starts, exits and restarts; on several nodes merged in time order, each with its node."""
        if len(self.cluster.nodes) == 1:
            return self.cluster.events()
        out = [dict(e, node=n.name) for n in self.cluster.nodes for e in self.cluster.events(n)]
        return sorted(out, key=lambda e: e["time_ms"])

    def restarts_or_exits(self, since_ms: int) -> list[dict[str, Any]]:
        return [e for e in self.lifecycle() if e["time_ms"] >= since_ms and e["kind"] in ("exit", "restart")]

    # ------------------------------------------------------------ crashes (crash-recovery tasks)
    def services(self) -> list[tuple[Any, dict[str, Any]]]:
        out = []
        for n in self.cluster.nodes:
            for v in self.cluster.agent(n, "GET", "/v1/services"):
                out.append((n, v))
        return out

    def _sigkill_all(self) -> int:
        t0 = int(time.time() * 1000)
        for n, v in self.services():
            if v["state"] == "running":
                try:
                    self.cluster.signal(v["name"], "KILL", node=n, group=True)
                except SignalTargetGone:
                    # An fsync fault can make the service exit between enumeration
                    # and KILL. idnode records that exit just after reaping the PID.
                    if not self.wait_until(lambda: self._confirmed_exit(n, v), timeout=1, interval=0.01):
                        raise InfraError(f"unconfirmed exit of {v['name']} on {n.name} after ESRCH")
        return t0

    def _confirmed_exit(self, node: Any, original: dict[str, Any]) -> bool:
        for service in self.cluster.agent(node, "GET", "/v1/services"):
            if service["name"] == original["name"]:
                if service["state"] in ("failed", "exited", "backoff"):
                    return True
                # A restart is also evidence that the original process died.
                # _wait_dead still checks the restart time against the crash.
                return (service["state"] == "running" and
                        service["started_at_ms"] > original["started_at_ms"] and
                        service["pid"] != original["pid"])
        return False

    def _wait_dead(self, t0: int) -> None:
        ok = self.wait_until(lambda: all(v["state"] != "running" or v["started_at_ms"] > t0
                                         for _, v in self.services()), timeout=15, interval=0.05)
        if not ok:
            raise InfraError("server processes did not die after SIGKILL")

    def _empty_scratch(self) -> None:
        """Empty the scratch tmpfs of every node, unless a service is running again (restart policy
        on-failure): its live scratch files stay."""
        if any(v["state"] == "running" for _, v in self.services()):
            return
        for n in self.cluster.nodes:
            for p in n.tmp_dir.iterdir():
                if p.is_dir() and not p.is_symlink():
                    import shutil
                    shutil.rmtree(p, ignore_errors=True)
                else:
                    p.unlink(missing_ok=True)

    def kill_all(self) -> int:
        """SIGKILL every server process tree; returns when none is running. As after every crash
        (REQ-F1-DEP-002) the scratch tmpfs is emptied; the fault volume keeps its dirty cache, which only
        a power loss drops."""
        self.unbind()
        self._recovering_since = time.monotonic()
        t0 = self._sigkill_all()
        self._wait_dead(t0)
        self._empty_scratch()
        return t0

    def _crash_volumes(self, torn: bool, t0: int) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for n in self.cluster.nodes:
            if n.fault_volume:
                out[n.name] = self.cluster.fs(n, "POST", "/crash", {"mode": "torn" if torn else "drop",
                                                                   "seed": self.seed + t0 % 100000})
        return out

    def power_loss(self, torn: bool = False, *, blocked_node: str | None = None) -> dict[str, Any]:
        """Kill everything, drop (or tear) unsynced data, empty the scratch tmpfs.

        The volume is crashed right after SIGKILL (which also releases an operation blocked by
        power_loss_before) and once more after the processes are gone, so that no write the
        dying processes still had in flight survives."""
        self.unbind()
        self._recovering_since = time.monotonic()
        t0 = self._sigkill_all()
        # /crash releases /arm checkpoints. A generic /block gate on a synchronous
        # write must be abandoned explicitly, after SIGKILL and before waiting for exit.
        if blocked_node is not None:
            node = self.cluster.node(blocked_node)
            gate = self.cluster.fs(node, "POST", "/unblock", {"abandon": True})
            if not isinstance(gate, dict) or gate.get("active") is not False:
                raise InfraError(f"failed to release the volume gate at power loss on {blocked_node}")
        out: dict[str, Any] = {"time_ms": t0, **self._crash_volumes(torn, t0)}
        if blocked_node is not None:
            out["released_gate"] = gate
        self._wait_dead(t0)
        late = self._crash_volumes(False, t0 + 1)
        out["late_dropped_bytes"] = sum(v.get("dropped_bytes", 0) for v in late.values())
        for n in self.cluster.nodes:
            for p in n.tmp_dir.iterdir():
                if p.is_dir() and not p.is_symlink():
                    import shutil
                    shutil.rmtree(p, ignore_errors=True)
                else:
                    p.unlink(missing_ok=True)
        return out

    def power_loss_before(self, op: str, nth: int, path_substr: str = "", torn: bool = True,
                          timeout: float = 60, when: str = "before") -> dict[str, Any]:
        """Cut power exactly before (or right after) the nth fsync or rename of a matching file.

        If the operation does not happen within timeout, the power is cut anyway (armed_hit false)."""
        self.fs("POST", "/arm", {"op": op, "nth": nth, "path_substr": path_substr, "when": when})
        hit = self.wait_until(lambda: self.fs("GET", "/stats").get("armed_hit"), timeout=timeout, interval=0.02)
        out = self.power_loss(torn=torn)
        out["armed_hit"] = bool(hit)
        return out

    def restart(self, wait_ready: bool = True, timeout: float = 120) -> float:
        """Restart every stopped service; return seconds until all readiness endpoints answer 200."""
        self.unbind()
        t0 = self._recovering_since = time.monotonic()
        for n, v in self.services():
            if v["state"] in ("exited", "failed"):
                try:
                    self.cluster.restart_service(n, v["name"])
                except Exception:  # noqa: BLE001 - already restarted by its own policy
                    pass
        if not wait_ready:
            return 0.0
        ok = self.wait_until(lambda: all(self.http("admin", "/readyz", timeout=1.0)[0] == 200
                                         for _ in [0]), timeout=timeout, interval=0.1)
        self.check(ok, f"the server was not ready within {timeout:.0f} s of a restart")
        return time.monotonic() - t0

    def fs(self, method: str, path: str, body: Any = None) -> Any:
        if self.rebind == "leader" and self.volumes == "members":
            # Every member's volume; numbers combine as the largest, flags as any, per-node under "nodes".
            res = {n: self.cluster.fs(self.cluster.node(n), method, path, body) for n in self.members()}
            out: dict[str, Any] = {"nodes": res}
            for r in res.values():
                for k, v in (r.items() if isinstance(r, dict) else ()):
                    if isinstance(v, bool):
                        out[k] = out.get(k, False) or v
                    elif isinstance(v, (int, float)):
                        out[k] = max(out.get(k, v), v)
            return out
        if self.rebind == "leader":
            return self.cluster.fs(self.cluster.node(self.bound_node()), method, path, body)
        n = next(n for n in self.cluster.nodes if n.fault_volume)
        return self.cluster.fs(n, method, path, body)

    def members(self) -> list[str]:
        """The current members, as the bound leader's cluster status lists them."""
        st = self.cluster_status(self.bound_node())
        if not st or not st.get("members"):
            self.fail("the leader's cluster status lists no members")
        return list(st["members"])

    def exits_since(self, since_ms: int) -> list[dict[str, Any]]:
        return [e for e in self.lifecycle() if e["time_ms"] >= since_ms and e["kind"] == "exit"]

    def logs(self, name: str, tail: int = 2000, node: str | None = None) -> str:
        n = self.cluster.node(node) if node else self.server_node()
        return self.cluster.service_logs(n, name, tail)

    def redeploy(self, **config: Any) -> dict[str, Any]:
        """Fresh nodes and a fresh `deploy.sh up` with inventory config overrides."""
        self.unbind()
        self._recovering_since = None
        self.endpoints = self._redeploy(config)
        return self.endpoints

    def deploy_cli(self, args: list[str]) -> subprocess.CompletedProcess:
        """Run `deploy.sh <args> --inventory <current inventory>` as the deployer would."""
        return self._deploy_cli(args)

    # ------------------------------------------------------------ tools
    def tool(self, args: list[str], timeout: float, cpus: str | None = None,
             mem_limit: int | None = None) -> subprocess.CompletedProcess:
        cmd = ["taskset", "-c", cpus or self.grader_cpus, str(self.tools_bin / args[0]), *args[1:]]

        def limit() -> None:
            if mem_limit:
                resource.setrlimit(resource.RLIMIT_AS, (mem_limit, mem_limit))

        try:
            return subprocess.run(cmd, capture_output=True, timeout=timeout, text=True, preexec_fn=limit)
        except subprocess.TimeoutExpired as e:
            raise InfraError(f"{args[0]} timed out after {timeout}s") from e

    def kvp_json(self) -> str:
        return str(self.pkg / "tests" / "kvp.json")

    def endpoints_file(self, all_nodes: bool = False) -> str:
        """The endpoints file for the public tools; for a rebound test it lists only the leader, unless
        all_nodes is set."""
        eps = self.endpoints
        name = "endpoints.json"
        if self.rebind == "leader" and not all_nodes:
            eps = {"services": {svc: [self.addr(svc)] for svc in self.endpoints["services"]}}
            name = "endpoints-leader.json"
        p = self.out / name
        p.write_text(json.dumps(eps))
        return str(p)

    def workload(self, name: str) -> str:
        return str(self.pkg / "task" / "workload" / f"{name}.yaml")

    # ------------------------------------------------------------ F1-D4: replicated deployments
    # Nodes are named n1, n2, ... in inventory order; endpoints list one address per node in that order.
    def node_names(self) -> list[str]:
        return [n.name for n in self.cluster.nodes]

    def node_addr(self, name: str, service: str = "kv") -> str:
        return self.endpoints["services"][service][self.node_names().index(name)]

    def node_of(self, addr: str) -> str:
        """The node name of a kv/admin/metrics address from the endpoints file."""
        for svc, addrs in self.endpoints["services"].items():
            if addr in addrs:
                return self.node_names()[addrs.index(addr)]
        raise KeyError(addr)

    def cluster_status(self, name: str, timeout: float = 2.0) -> dict[str, Any] | None:
        """GET <admin prefix>/cluster on one node; None if it does not answer 200 with JSON."""
        try:
            with urllib.request.urlopen(f"http://{self.node_addr(name, 'admin')}{self.params['admin']['prefix']}"
                                        f"/cluster", timeout=timeout) as r:
                return json.loads(r.read())
        except (urllib.error.URLError, OSError, ValueError, http.client.HTTPException):
            return None

    def leader(self, timeout: float = 15.0, among: list[str] | None = None) -> str | None:
        """The member that a majority of the reachable members name as leader and that calls itself
        leader; polls until there is one or timeout passes."""
        end = time.monotonic() + timeout
        while True:
            views = {n: self.cluster_status(n, 1.0) for n in (among or self.node_names())}
            views = {n: v for n, v in views.items() if v}
            members = max((v.get("members") or [] for v in views.values()), key=len, default=[])
            votes: dict[str, int] = {}
            for n, v in views.items():
                if n in members and v.get("leader"):
                    votes[v["leader"]] = votes.get(v["leader"], 0) + 1
            for cand, k in votes.items():
                if k > len(members) // 2 and (views.get(cand) or {}).get("role") == "leader":
                    return cand
            if time.monotonic() > end:
                return None
            time.sleep(0.1)

    def admin(self, method: str, path: str, body: Any = None, node: str | None = None, follow: int = 3,
              timeout: float = 10.0) -> tuple[int, Any, dict[str, str]]:
        """Call the admin API on a node (default: the first), following up to `follow` 307 redirects.
        `path` is relative to the variant's admin prefix. Returns (status, parsed JSON or text, headers)."""
        url = f"http://{self.node_addr(node or self.node_names()[0], 'admin')}{self.params['admin']['prefix']}{path}"
        for _ in range(follow + 1):
            req = urllib.request.Request(url, method=method, data=None if body is None else json.dumps(body).encode(),
                                         headers={"Content-Type": "application/json"})
            try:
                with _NoRedirect.opener().open(req, timeout=timeout) as r:
                    raw, code, hdrs = r.read(), r.status, dict(r.headers)
            except urllib.error.HTTPError as e:
                raw, code, hdrs = e.read(), e.code, dict(e.headers)
            except (urllib.error.URLError, OSError) as e:
                return 0, str(e), {}
            if code == 307 and hdrs.get("Location"):
                url = hdrs["Location"]
                continue
            try:
                return code, json.loads(raw), hdrs
            except ValueError:
                return code, raw.decode(errors="replace"), hdrs
        return code, "too many redirects", hdrs

    def cluster_client(self, **kw: Any) -> kvp.ClusterClient:
        """A client over every node that follows NOT_LEADER and retries per the family retry rule."""
        return kvp.ClusterClient(self.schema, self.endpoints["services"]["kv"], **kw)

    def fault(self, primitive: str, *args: Any, **kwargs: Any) -> dict[str, Any]:
        """Apply a fault primitive of the cluster (partition, heal_partitions, set_netem, clear_netem,
        pause, resume, node_down, node_up, power_loss_node, slow_disk, clock_offset, heal_all), log it
        to faults.jsonl and return its event; a primitive that cannot be applied or verified is an
        infrastructure error, never a test failure (spec §19.4 rule 4)."""
        fn = getattr(self.cluster, primitive, None)
        if fn is None:
            raise InfraError(f"fault primitive {primitive} is not available on this backend")
        try:
            ev = fn(*args, **kwargs)
        except (RuntimeError, OSError, subprocess.SubprocessError) as e:
            raise InfraError(f"{primitive} failed: {e}") from e
        with open(self.out / "faults.jsonl", "a") as f:
            f.write(json.dumps(ev) + "\n")
        return ev

    def cluster_history(self, name: str, duration_s: float, *, rate: float | None = None, clients: int = 32,
                        keys: int = 100, mix: str | None = None, final_read: bool = True,
                        extra: list[str] | None = None) -> subprocess.Popen:
        """Start `idload cluster-history` in the background (sessions, redirects; idload's own retries)
        writing <out>/<name>.jsonl; finish it with wait_history()."""
        args = ["idload", "cluster-history", "--kvp", self.kvp_json(), "--endpoints", self.endpoints_file(True),
                "--duration", f"{duration_s}s", "--clients", str(clients), "--keys", str(keys),
                "--rate", str(rate if rate is not None else self.cal.get("rate_flt", 1000)),
                "--seed", str(self.seed), "--key-prefix", f"{self.test['id']}/{self.seed}/{name}/",
                "--out", str(self.out / f"{name}.jsonl")]
        if mix:
            args += ["--mix", mix]
        if final_read:
            args.append("--final-read")
        args += extra or []
        cmd = ["taskset", "-c", self.grader_cpus, str(self.tools_bin / args[0]), *args[1:]]
        return subprocess.Popen(cmd, stdout=open(self.out / f"{name}.summary.json", "w"),
                                stderr=open(self.out / f"{name}.stderr", "w"))

    def wait_history(self, proc: subprocess.Popen, name: str, timeout: float = 3600) -> dict[str, Any]:
        try:
            rc = proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            proc.kill()
            raise InfraError(f"idload cluster-history {name} did not finish")
        if rc != 0:
            raise InfraError(f"idload cluster-history {name} failed: "
                             f"{(self.out / f'{name}.stderr').read_text()[-300:]}")
        return json.loads((self.out / f"{name}.summary.json").read_text())

    def history_events(self, name: str) -> list[dict[str, Any]]:
        with open(self.out / f"{name}.jsonl") as f:
            return [json.loads(line) for line in f]

    def check_history(self, name: str, timeout_s: int = 600, mem_limit: int = 16 << 30) -> dict[str, Any]:
        """idcheck --model kv-session on <out>/<name>.jsonl: TestFailure if not linearizable,
        Inconclusive if the checker cannot decide in time."""
        p = self.tool(["idcheck", "linearizability", "--model", "kv-session", "--history",
                       str(self.out / f"{name}.jsonl"), "--timeout", f"{timeout_s}s",
                       "--out", str(self.out / f"{name}.check.json"), "--viz", str(self.out / f"{name}.violation.html")],
                      timeout=timeout_s + 300, mem_limit=mem_limit)
        if not (self.out / f"{name}.check.json").exists():
            raise Inconclusive(f"idcheck did not finish (exit {p.returncode}): {p.stderr[-200:]}")
        res = json.loads((self.out / f"{name}.check.json").read_text())
        if res.get("result") == "Unknown":
            raise Inconclusive(f"idcheck could not decide {name} within {timeout_s} s")
        if res.get("result") != "Ok":
            self.fail(f"history {name} ({res.get('operations')} operations) is not linearizable "
                      f"(see {name}.violation.html)")
        return res

    def mono_ns(self) -> int:
        """The grader VM's CLOCK_MONOTONIC, the clock of fault events and of idload's base_monotonic_ns."""
        return time.monotonic_ns()

    # ------------------------------------------------------------ assertions
    def check(self, cond: Any, msg: str) -> None:
        if not cond:
            raise TestFailure(msg)

    def fail(self, msg: str) -> None:
        raise TestFailure(msg)

    def note(self, key: str, value: Any) -> None:
        self.notes[key] = value

    def wait_until(self, cond: Callable[[], bool], timeout: float, interval: float = 0.1) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if cond():
                return True
            time.sleep(interval)
        return cond()

    def status_code(self, name: str) -> int:
        return self.schema.status_code[name]


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """Return 3xx responses to the caller instead of following them (admin() follows 307 itself,
    resending the same method and body)."""

    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        return None

    @classmethod
    def opener(cls) -> urllib.request.OpenerDirector:
        return urllib.request.build_opener(cls)
