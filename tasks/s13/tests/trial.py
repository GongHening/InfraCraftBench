"""One real, independent Halyard deployment and evidence collection schedule."""
from collections import defaultdict
from base64 import b64decode
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from urllib.parse import urlencode

from capture import Adapter, Clock, Proxy, auth, b64, document, exchange, mapping
from common import BILLING_RECOVERY_MS, ROOT, canonical
from device_capture import Audit
from evidence import ALIASES, CHANNELS, DURATION, SLOW_PROBES, WEIGHTS, WORKLOAD, abort_limit, oracle_applicable
from simaccel_oracle.oracle import Oracle
import simtok_ref

sys.path.insert(0, "/opt/cb-runner")
from cb_sandbox import Processes
from cbtools.runtime import InfraError

PRIVATE = Path("/private")
OUT = Path("/capture")
DEVICES = ("r1", "r2", "r3", "r4")
REPLAY_WATCHDOG_S = 900  # Missing evidence on exhaustion, never a performance verdict.
# The recovery subtrial goes on after these waits. Its checks judge the recorded times.
ROUTER_WAIT_S = 120
BILLING_WAIT_S = 60
ROLLOUT_WAIT_S = 270
PHASES = ("existing-api", "template-edge", "tenant-scope", "stop-strings", "billing-retry")
MERGES = Path(os.environ["HALYARD_SIMTOK_MERGES"])
# The router has to answer each of these stop values with 400.
STOP_PROBES = {"stop-empty": "", "stop-list-empty": ["ok", ""], "stop-33-bytes": "s" * 33, "stop-33-bytes-utf8": "。" * 11}
RETIRED = {"canary-rollback": "sim-7b-v2", "full-rollout-slow": "sim-7b-v1"}
# The recovery subtrial ends the active rollout. In both plans sim-7b-v1 is the release that leaves.
ENDING = {"canary-rollback": "finalize", "full-rollout-slow": "rollback"}
LEAVING = "sim-7b-v1"
ROUTER, ADMIN, BILLING = ("http://edge:8080", "http://edge:8070", "http://edge:8090")
ROLLOUTS = "/admin/v1/rollouts"


def write(path, doc):
    scratch = path.with_suffix(".tmp")
    scratch.write_bytes(canonical(doc) + b"\n")
    scratch.replace(path)


def agent(inventory, node, method, path):
    """One node-agent call. A lost answer is asked for again, except to a kill."""
    config = next(row for row in inventory["nodes"] if row["name"] == node)
    for _ in range(1 if path.endswith(("/kill", "/hold")) else 3):
        status, _, raw = exchange(config["agent_url"] + "/v1/services/" + path, method,
                                  headers=auth(config["agent_token"]), timeout=30)
        if status:
            break
    if status != 200:
        raise RuntimeError(f"agent {node}/{path} returned {status}: {raw[:100]}")
    return document(raw)


class Trial:
    def __init__(self, plan, seed):
        self.plan, self.seed = plan, seed
        self.inventory = json.loads((PRIVATE / "inventory.json").read_text())
        self.config = self.inventory["config"]
        self.keys = {tenant["id"]: tenant["api_key"] for tenant in self.config["tenants"]}
        self.clock = Clock()
        self.run = {name: [] for name in CHANNELS}
        self.run.update(plan=plan, seed=seed, epoch_ms=self.clock.epoch_ms, duration_ms=DURATION[plan],
                        subtrial_starts_ms={}, device_counters=[], gaps={},
                        capture_begin_ms=self.clock.now())
        self.devices = {name: Audit(name, self.clock) for name in DEVICES}
        self.settings = {name: dev.rpc("GetAdminInfo") for name, dev in self.devices.items()}
        write(OUT / "device-startup.json", self.settings)
        device_profiles = json.loads((PRIVATE / "device-profiles.json").read_text())
        self.initial = {}
        for name, dev in self.devices.items():
            dev.observe(self.run, self.settings[name])
        deployment = json.loads((PRIVATE / "deployment.json").read_text())
        for field in ("started_ms", "ready_ms"):
            if deployment[field] is not None:
                deployment[field] = self.clock.unix(deployment[field])
        self.run["capture_begin_ms"] = min(self.run["capture_begin_ms"], deployment["started_ms"],
                                           *(e["at_ms"] for e in self.run["device_epochs"]))
        self.run["deployment"] = deployment
        self.run["topology"] = [
            dict(name=name, cpus=4 if name == "edge" else 2, mem_mb=8192 if name == "edge" else 6144,
                 device=device_profiles.get(name))
            for name in ("edge", *DEVICES)]
        self.run["selected"] = dict(killed_replica=f"r{1 + seed % 4}" if plan == "canary-rollback" else None,
                                    slow_replica=f"r{1 + (seed // 7) % 4}" if plan == "full-rollout-slow" else None)
        self.proxy = Proxy(ROUTER, self.clock, self.run["wire"])
        self.control_key = hashlib.sha256(f"{plan}/{seed}".encode()).hexdigest()
        self.rollout = self.next_rollout = ROLLOUTS + "/missing-create"
        self.checked_terminal = False
        self.roles = []
        prefix = os.environ["CB_S13_CONTAINER_PREFIX"]
        for node, service, role in (("edge", "router", "router"), ("edge", "controller", "controller"),
                                    ("edge", "billing", "billing"), *((name, "engine", "engine-" + name) for name in DEVICES)):
            state = self.attempt("roles", agent, self.inventory, node, "GET", service)
            if state and state["state"] == "running" and state["starts"]:
                launch = state["starts"][-1]
                self.roles.append(dict(role=role, container=prefix + "-" + node, pid=launch["pid"],
                                       started_ms=self.clock.unix(launch["unix_ms"])))
        self.stop_sampling = threading.Event()

    def attempt(self, observation, function, *args):
        """Run one part of the trial. Its failure is a gap in that observation, not in the others."""
        try:
            return function(*args)
        except Exception as error:
            traceback.print_exc()
            self.run["gaps"].setdefault(observation, f"{type(error).__name__}: {error}")
            return None

    def command(self, label, path, body=None, key=None, token=None):
        """One exchange with the controller, in the form that the evidence keeps."""
        headers = auth(token or self.config["admin_token"])
        if key is not None:
            headers["Idempotency-Key"] = self.control_key + key
        method = "POST" if body is not None else "GET"
        sent = self.clock.now()
        code, _, raw = exchange(ADMIN + path, method, body, headers, timeout=30)
        row = dict(id=f"{label}/{len(self.run['control'])}", label=label, sent_ms=sent, ended_ms=self.clock.now(),
                   method=method, path=path, status=code, request_headers={k.lower(): v for k, v in headers.items()},
                   request_body=body, response_body=document(raw))
        self.run["control"].append(row)
        return row

    def control(self, *args, **options):
        return self.command(*args, **options)["response_body"]

    def metrics(self, label, service="router", node=None):
        url = (ROUTER if node is None else f"http://{node}:8100") + "/metrics"
        now = self.clock.now()
        code, _, data = exchange(url)
        self.run["metrics"].append(dict(label=label, at_ms=now, endpoint=url, service=service, replica=node,
                                        status=code, text=data.decode("utf-8", "replace"), quiescent=label != "periodic"))

    def ticks(self):
        """Every full second of the trial until sampling stops."""
        at = 1000 * (int(self.clock.now()) // 1000 + 1)
        while not self.stop_sampling.wait(max(0, (at - self.clock.now()) / 1000)):
            yield at
            at += 1000

    def sample_devices(self):
        for at in self.ticks():
            for name, dev in self.devices.items():
                probe = self.run["selected"]["slow_replica"] == name and at in SLOW_PROBES
                for _ in range(3 if probe else 1):
                    try:
                        slow = dev.observe(self.run)
                    except InfraError:
                        continue  # One late answer costs one sample.
                    if probe:
                        self.run["fault_samples"].append(dict(device=name, scheduled_ms=at, slow_factor=slow,
                                                              at_ms=self.run["device_stats"][-1]["at_ms"]))
                    break

    def sample_controller(self):
        for at in self.ticks():
            if at % 5000:
                continue
            code, _, raw = exchange(ADMIN + "/admin/v1/placement", headers=auth(self.config["admin_token"]))
            self.run["placement"].append(dict(at_ms=self.clock.now(), status=code, body=mapping(raw)))
            if at >= 125000:
                status = self.control("status", self.rollout)
                if isinstance(status, dict) and status.get("state") in ("rolled_back", "finalized") and not self.checked_terminal:
                    self.checked_terminal = True
                    self.control("post-terminal-weight", self.rollout + "/weight", {"weight": 10}, "terminal")

    def sample_metrics(self):
        for at in self.ticks():
            if at % 15000 == 0:
                self.metrics("periodic")
                for name in DEVICES:
                    self.metrics("periodic", "engine", name)

    def kill(self, node, service, scope, action="kill"):
        # The agent refuses the kill during the moment in which it restarts an ended process.
        for retry in range(20):
            try:
                detail = agent(self.inventory, node, "POST", f"{service}/{action}")
                break
            except RuntimeError:
                if retry == 19:
                    raise
                time.sleep(0.5)
        fault = dict(kind="SIGKILL", target=node if service == "engine" else service, scope=scope,
                     started_ms=self.clock.unix(detail["unix_ms"]), ended_ms=None, factor=None,
                     pid=detail["pid"], signal=9)
        self.run["faults"].append(fault)
        return fault

    def control_plan(self):
        clock, plan = self.clock, self.plan
        clock.wait(30000)
        for i, bad in enumerate(("v2", "sim-7b/v2", "SIM-7B-V2")):
            self.control("probe-invalid-release", ROLLOUTS, dict(family="sim-7b", to_release=bad, weight=20), f"release{i}")
        for i, bad in enumerate((101, "50")):
            self.control("probe-invalid-weight", ROLLOUTS, dict(family="sim-7b", to_release="sim-7b-v2", weight=bad), f"weight{i}")
        self.control("probe-stable-release", ROLLOUTS, dict(family="sim-7b", to_release="sim-7b-v1", weight=20), "stable")
        self.control("probe-list-after-invalid", ROLLOUTS)
        for path in (ROLLOUTS, "/admin/v1/placement"):
            self.control("unauthorized", path, token="invalid-synthetic-test-token")
        clock.wait(60000)
        self.control("get-unknown", ROLLOUTS + "/ro-unknown")
        clock.wait(120000)
        first, second = WEIGHTS[plan]
        body = dict(family="sim-7b", to_release="sim-7b-v2", weight=first)
        response = self.control("create", ROLLOUTS, body, "create")
        if isinstance(response, dict) and isinstance(response.get("id"), str):
            self.rollout = ROLLOUTS + "/" + response["id"]
        self.control("create-replay", ROLLOUTS, body, "create")
        self.control("create-conflict", ROLLOUTS, body, "conflict")
        clock.wait(200000)
        self.control("weight-invalid", self.rollout + "/weight", {"weight": -1}, "invalid")
        clock.wait(240000)
        self.control("weight", self.rollout + "/weight", {"weight": second}, "weight")
        if plan == "canary-rollback":
            clock.wait(300000)
            self.attempt("engine-kill", self.kill, self.run["selected"]["killed_replica"], "engine", "main")
            clock.wait(420000)
            self.control("rollback", self.rollout + "/rollback", {}, "rollback")
        else:
            clock.wait(360000)
            self.control("finalize", self.rollout + "/finalize", {}, "finalize")

    def install_slow(self, node, start, end, label):
        def to_monotonic(at):
            return int((self.clock.epoch_ms + at) * 1_000_000 - self.clock.wall_offset_ns)

        request = dict(kind="FAULT_SLOW", factor=4, start_ns=str(to_monotonic(start)),
                       end_ns=str(to_monotonic(end)), label=label)
        fault = self.devices[node].rpc("Inject", request)["fault"]
        if fault["phase"] != "FAULT_SCHEDULED" or fault["kind"] != "FAULT_SLOW":
            raise RuntimeError(f"daemon did not schedule the intended slowdown on {node}")
        return fault

    def slowdown(self, node):
        clock = self.clock
        fault = self.install_slow(node, 180000, 360000, f"s13-{self.seed}")
        clock.wait(361000)
        result = self.devices[node].fault_effect(fault)
        write(OUT / "fault-effect.json", result)
        self.run["faults"].append(dict(kind="SLOW", target=node, scope="main",
                                       started_ms=clock.device(result["applied_ns"]),
                                       ended_ms=clock.device(result["ended_ns"]),
                                       factor=result["factor"], pid=None, signal=None))

    def usage(self, label):
        for tenant in ("acme", "globex"):
            start = self.clock.epoch_ms // 1000
            end = int(time.time()) + 61
            sent = self.clock.now()
            query = urlencode(dict(tenant=tenant, **{"from": start, "to": end}, group_by="release"))
            code, _, raw = exchange(BILLING + "/v1/billing/usage?" + query, headers=auth(self.keys[tenant]))
            self.run["usage_queries"].append(dict(label=label, tenant=tenant, sent_ms=sent, status=code,
                                                  body=mapping(raw), **{"from": start, "to": end}))

    def bill_control(self, start):
        for ms, label in ((117000, "before-billing-kill"), (135000, None), (175000, "after-billing-kill"), (200000, "final")):
            self.clock.wait(start + ms)
            if label is None:
                self.attempt("billing-fault", self.kill, "edge", "billing", "billing-retry")
            else:
                self.usage(label)

    def record_query(self, label, tenant, since, at_ms=None):
        start = (self.clock.epoch_ms + since) // 1000 - 1
        if at_ms is not None:
            self.clock.wait(at_ms)
        end = int(time.time()) + 1
        query = urlencode(dict(tenant=tenant, **{"from": start, "to": end}, limit=1000))
        sent = self.clock.now()
        code, _, raw = exchange(BILLING + "/v1/billing/records?" + query, headers=auth(self.keys[tenant]))
        return dict(label=label, tenant=tenant, sent_ms=sent, status=code,
                    body=mapping(raw), **{"from": start, "to": end})

    def replay_records(self, label, since):
        for tenant in ("acme", "globex"):
            self.run["record_queries"].append(self.record_query(label, tenant, since))

    def restarted(self, node, service, url, fault):
        """Whether a killed service is ready again in a new process, and what the agent and /readyz answered."""
        state = agent(self.inventory, node, "GET", service)
        starts = [dict(at_ms=self.clock.unix(row["unix_ms"]), pid=row["pid"]) for row in state["starts"]]
        code, _, _ = exchange(url + "/readyz", timeout=1)
        ready = (code == 200 and state["state"] == "running"
                 and bool(starts) and starts[-1]["at_ms"] > fault["started_ms"])
        return ready, dict(scope=fault["scope"], at_ms=self.clock.now(), status=code, state=state["state"], starts=starts)

    def await_router(self, fault, limit_s):
        """Wait until the router is ready again after its kill, record what was seen, and say whether it is ready."""
        deadline = time.monotonic() + limit_s
        while True:
            ready, seen = self.restarted("edge", "router", ROUTER, fault)
            if ready or time.monotonic() >= deadline:
                self.run["router_restarts"].append(seen)
                return ready
            self.clock.wait(seen["at_ms"] + 250)

    def batch(self, phase, groups, threads, delay=3000):
        """Run one phase that starts after delay ms. Returns its start when every call has ended."""
        start = int(self.clock.now()) + delay
        self.run["subtrial_starts_ms"][phase] = start
        self.phase(groups[phase], phase, start, threads)
        return start

    def settle(self):
        self.clock.wait(max(c["finished_ms"] for c in self.run["calls"]) + 11000)

    def durable_replay(self, groups, threads):
        """An independent pair of rollouts on the same quiescent v1 deployment."""
        def create(label, weight):
            body = dict(family="sim-7b", to_release="sim-7b-v2", weight=weight)
            row = self.control(label, ROLLOUTS, body, label)
            ident = row.get("id") if isinstance(row, dict) else None
            return ROLLOUTS + "/" + (ident if isinstance(ident, str) else "missing-create")

        self.settle()
        a = create("rpl-create-a", 100)
        start = self.batch("rpl-original", groups, threads, 11000)
        self.settle()
        self.replay_records("original", start)
        self.control("rpl-rollback", a + "/rollback", {}, "rpl-rollback")
        deadline = time.monotonic() + REPLAY_WATCHDOG_S
        while True:
            state = self.control("rpl-status", a)
            if not isinstance(state, dict) or state.get("state") != "rolling_back":
                break
            if time.monotonic() >= deadline:
                raise TimeoutError("rollout A terminal observation incomplete")
            self.clock.wait(self.clock.now() + 1000)

        if not self.await_router(self.kill("edge", "router", "durable-replay"), REPLAY_WATCHDOG_S):
            raise TimeoutError("router recovery observation incomplete")
        self.metrics("pre-replay")
        self.batch("rpl-offline", groups, threads)
        self.settle()
        self.metrics("post-retired")
        self.replay_records("retired", start)

        b = self.next_rollout = create("rpl-create-b", 0)
        self.batch("rpl-bind", groups, threads, 11000)
        self.control("rpl-weight", b + "/weight", {"weight": 100}, "rpl-weight")
        self.batch("rpl-replay", groups, threads, 11000)
        self.batch("rpl-route", groups, threads)
        self.settle()
        self.metrics("post-replay")
        self.replay_records("active", start)
        self.usage("post-replay")

    def recovery_weight(self, step, weight):
        self.control("rec-weight-" + step, self.next_rollout + "/weight", {"weight": weight}, "rec-weight-" + step)

    def cut_router(self, calls):
        """Kill the router when the short call has just ended and every stream has begun."""
        short = {c["id"] for c in calls if c["case"] == "last"}
        streams = {c["id"] for c in calls} - short
        deadline = time.monotonic() + 60
        while not (short <= self.proxy.ended and streams <= self.proxy.begun):
            if time.monotonic() >= deadline:
                raise TimeoutError("the calls around the router kill did not run")
            time.sleep(0.002)
        return self.kill("edge", "router", "edge-recovery")

    def edge_recovery(self, groups, threads):
        """The router is killed while billing is down. Routing, stored responses and usage have to survive."""
        self.recovery_weight("low", 0)
        start = self.batch("rec-low", groups, threads, 11000)
        self.recovery_weight("high", 100)
        self.batch("rec-high", groups, threads, 11000)
        outage = self.kill("edge", "billing", "edge-recovery", "hold")
        try:
            self.batch("rec-outage", groups, threads)
            killed = threads.submit(self.cut_router, groups["rec-cut"])
            try:
                self.batch("rec-cut", groups, threads)
            finally:
                fault = killed.result()
            if self.await_router(fault, ROUTER_WAIT_S):
                # The process that has just taken up the state of the killed one is killed as well.
                self.await_router(self.kill("edge", "router", "edge-recovery"), ROUTER_WAIT_S)
            self.batch("rec-restored", groups, threads)
            self.recovery_weight("new", 0)
            self.batch("rec-new", groups, threads, 11000)
        finally:
            outage["ended_ms"] = self.clock.now()
            agent(self.inventory, "edge", "POST", "billing/release")
        self.recovered_records(outage, start, threads)

    def recovered_records(self, outage, since, threads):
        """Schedule both probes from the first observed healthy response, after the router restarts."""
        deadline = time.monotonic() + BILLING_WAIT_S
        while True:
            # billing.md allows the initial health response to wait for startup.
            timeout = min(20, max(0.001, deadline - time.monotonic()))
            status = exchange(BILLING + "/healthz", timeout=timeout)[0]
            observed = self.clock.now()
            if status == 200 or time.monotonic() >= deadline:
                break
            time.sleep(0.25)
        outage["billing_health"] = dict(status=status, at_ms=observed)
        if status != 200:
            return
        # Neither tenant's response latency may delay the other tenant's request.
        at_ms = observed + BILLING_RECOVERY_MS
        probes = [threads.submit(self.record_query, "recovered", tenant, since, at_ms)
                  for tenant in ("acme", "globex")]
        self.run["record_queries"].extend(probe.result() for probe in probes)

    def holds_leaving(self, name):
        return any(row["release"] == LEAVING and row["state"] == "LOADED_LOADED"
                   for row in self.devices[name].rpc("ListLoaded")["item"])

    def changed(self, holders, deadline):
        """The first replica that has given up the leaving release, or None."""
        while holders and time.monotonic() < deadline:
            for name in holders:
                try:
                    if not self.holds_leaving(name):
                        return name
                except InfraError:
                    continue  # One late answer. The next round asks again.
            time.sleep(0.05)
        return None

    def kill_changed_engine(self, holders, deadline):
        """SIGKILL the engine of the first replica that has changed, and wait until its next process is ready."""
        name = self.changed(holders, deadline)
        if name is None:
            return  # An engine that still serves the leaving release has to load it again, so it is not killed.
        fault = self.kill(name, "engine", "control-recovery")
        while time.monotonic() < deadline and not self.restarted(name, "engine", f"http://{name}:8100", fault)[0]:
            time.sleep(0.25)

    def control_recovery(self, groups, threads):
        """The controller and then an engine are killed while the active rollout ends."""
        verb = ENDING[self.plan]
        path = f"{self.next_rollout}/{verb}"
        self.recovery_weight("end", 100)
        self.control("rec-list-before", ROLLOUTS)
        holders = [name for name in DEVICES if self.holds_leaving(name)]
        traffic = threads.submit(self.batch, "rec-transition", groups, threads, 11000)
        self.clock.wait(self.clock.now() + 14000)
        accepted = self.command("rec-" + verb, path, {}, "rec-" + verb)
        if accepted["status"] == 202:
            deadline = time.monotonic() + ROLLOUT_WAIT_S

            def interrupt():
                self.clock.wait(accepted["ended_ms"] + 1000 + 3000 * (self.seed // 4 % 3))
                self.kill("edge", "controller", "control-recovery")
                self.kill_changed_engine(holders, deadline)

            # Start polling at acceptance. Even a terminal state before the first kill is observable.
            engine = threads.submit(interrupt)
            self.await_rollout_end(engine, deadline)
            engine.result()
        traffic.result()
        self.batch("rec-final", groups, threads)
        self.control("rec-placement", "/admin/v1/placement")
        # Repetitions of a transition, of the first create and of the create that was refused at that time.
        self.control("rec-repeat-transition", path, {}, "rec-" + verb)
        body = dict(family="sim-7b", to_release="sim-7b-v2", weight=WEIGHTS[self.plan][0])
        self.control("rec-repeat-create", ROLLOUTS, body, "create")
        self.control("rec-repeat-conflict", ROLLOUTS, body, "conflict")
        self.control("rec-list-after", ROLLOUTS)

    def await_rollout_end(self, engine, deadline):
        """Poll until the killed engine is back, the rollout has ended and every replica serves."""
        while True:
            back = engine.done()
            state = self.control("rec-status", self.next_rollout)
            placement = self.control("rec-placement", "/admin/v1/placement")
            rows = placement.get("replicas") if isinstance(placement, dict) else None
            serving = isinstance(rows, list) and all(isinstance(r, dict) and r.get("state") == "serving" for r in rows)
            ended = isinstance(state, dict) and state.get("state") in ("rolled_back", "finalized")
            if (back and ended and serving) or time.monotonic() >= deadline:
                return
            self.clock.wait(self.clock.now() + 1000)

    def probe(self, name, body=None, path="/v1/chat/completions", key=None):
        """One request that has to be rejected, or a read of a public endpoint, on the quiescent deployment."""
        ident = f"s13.{self.seed}.{self.plan[:2]}.probe.{name}"
        headers = {**auth(key or self.keys["hooli"]), "X-IDD-Request-Id": ident, "Idempotency-Key": ident}
        status, answer, raw = exchange(ROUTER + path, "GET" if body is None else "POST", body, headers)
        self.run["probes"].append(dict(name=name, request_id=ident, at_ms=self.clock.now(), status=status,
                                       headers=answer, body_b64=b64(raw)))

    def rejections(self):
        def body(model="sim-7b", **fields):
            return dict(model=model, messages=[dict(role="user", content="rejected probe")], max_tokens=8, **fields)

        for name, stop in STOP_PROBES.items():
            self.probe(name, body(stop=stop))
        marker = "stop-goes-here"
        self.probe("stop-not-utf8", json.dumps(body(stop=marker)).encode().replace(marker.encode(), b"\xff"))
        self.probe("retired-release", body(RETIRED[self.plan]))
        # A valid body, so it is the release that is refused, and no device works for it.
        self.probe("repeated-stops", body(RETIRED[self.plan], stop=["again"] * 5))
        self.probe("models", path="/v1/models")
        self.probe("models-unauthorized", path="/v1/models", key="invalid-synthetic-test-key")
        self.probe("healthz", path="/healthz")
        for verb in ("rollback", "finalize"):
            self.control("post-terminal-" + verb, self.rollout + "/" + verb, {}, "late-" + verb)
        if self.plan == "full-rollout-slow":
            # The other plan continues with the replay rollouts.
            row = self.control("next-create", ROLLOUTS, dict(family="sim-7b", to_release="sim-7b-v1", weight=0), "next-create")
            self.next_rollout = f"{ROLLOUTS}/{row.get('id') if isinstance(row, dict) else None}"
            self.control("early-finalize", self.next_rollout + "/finalize", {}, "early-finalize")

    def direct(self, row):
        key = self.keys[row["tenant"]]
        base, path, method = ROUTER, "/v1/chat/completions", "POST"
        body = row["body"]
        if row["case"] == "auth":
            key = "invalid-synthetic-test-key"
        elif row["case"] == "models-list":
            path, method, body = "/v1/models", "GET", None
        elif row["case"] == "tenant-isolation":
            # Both accounts and all request data are generated for this disposable test.
            query = urlencode(dict(tenant=row["extra"]["target_tenant"], **{"from": int(time.time()) - 3600, "to": int(time.time()) + 60}))
            base, path, method, body = BILLING, "/v1/billing/usage?" + query, "GET", None
        row["started_ms"] = row["finished_ms"] = self.clock.now()
        status, headers, raw = exchange(base + path, method, body, auth(key))
        row["http_result"] = dict(status=status, headers=headers, body_b64=b64(raw))
        row["finished_ms"] = self.clock.now()

    def phase(self, calls, phase, start, threads):
        adapters, direct = {}, []
        prepared = []
        for original in calls:
            transport = original.get("transport", "sdk")
            ref = original["sdk"], original["tenant"]
            if transport == "sdk" and ref not in adapters:
                language, tenant = ref
                directory = OUT / "sdk" / phase / tenant
                directory.mkdir(parents=True)
                adapters[ref] = Adapter(language, dict(base_url=self.proxy.url, billing_url=BILLING,
                                                       api_key=self.keys[tenant], timeout_ms=30000, max_retries=1,
                                                       backoff_ms=200, session=None), self.clock, directory)
            extras = ("target_tenant", "pair", "group", "drain_variant")
            row = {k: v for k, v in original.items() if k not in ("offset_ms", *extras)}
            row.update(transport=transport, abort_after_events=original.get("abort_after_events"), sdk_result=None,
                       http_result=None, oracle={}, extra={k: original[k] for k in extras if k in original})
            if phase != "main":
                row["scheduled_ms"] = start + original["offset_ms"]
            prepared.append(row)
        deadline = time.monotonic() + 10
        for adapter in adapters.values():
            adapter.connected.wait(max(0, deadline - time.monotonic()))
        try:
            for row in sorted(prepared, key=lambda row: row["scheduled_ms"]):
                self.clock.wait(row["scheduled_ms"])
                if row["transport"] == "http":
                    direct.append(threads.submit(self.direct, row))
                else:
                    if row["abort_after_events"]:
                        self.proxy.abort_after[row["request_id"]] = row["abort_after_events"]
                    adapters[row["sdk"], row["tenant"]].submit(row)
            for handle in direct:
                handle.result()
        finally:
            with ThreadPoolExecutor(max_workers=max(1, len(adapters))) as closers:
                problems = list(closers.map(Adapter.finish, adapters.values()))
            for ((language, tenant), adapter), problem in zip(adapters.items(), problems):
                self.run["adapters"].append(dict(phase=phase, sdk=language, tenant=tenant, problem=problem))
                if adapter.process is not None:
                    count = sum(row["sdk"] == language and row["tenant"] == tenant and row["sdk_result"] is not None
                                for row in prepared)
                    self.roles.append(dict(role=language + "-sdk", container=os.environ["CB_S13_CONTAINER_PREFIX"] + "-sdk",
                                           pid=adapter.process.pid, frames=count, phase=phase))
            self.run["calls"].extend(row for row in prepared if "started_ms" in row)
        write(OUT / f"{phase}-observations.json", {"calls": prepared, "wire": list(self.run["wire"])})

    def prepare_cancellations(self, calls):
        # Decide k before the scheduled batches. The sealed oracle is recomputed after the trial.
        probes = [dict(c, oracle={}) for c in calls if c.get("abort_after_events")]
        self.oracle(probes)
        limits = {c["id"]: abort_limit(self.plan, c, c["oracle"]) for c in probes}
        for call in calls:
            if call["id"] in limits:
                call["abort_after_events"] = limits[call["id"]]

    def prepare_drains(self, calls):
        # Keep the schedule, prompt and request count. Change only the sampling seed when
        # the leaving release would stop before the stream has exercised a long drain.
        for call in filter(WORKLOAD.drain_probe, calls):
            for variant in range(WORKLOAD.DRAIN_VARIANTS):
                probe = dict(call, oracle={}, body=WORKLOAD.drain_body(call["body"], variant))
                self.oracle([probe], only_release=LEAVING)
                entry, = probe["oracle"].values()
                if len(entry["token_ids"]) == WORKLOAD.DRAIN_TOKENS:
                    call.update(body=probe["body"], drain_variant=variant)
                    break
            else:
                raise RuntimeError("no long drain input for " + call["id"])

    def oracle(self, calls=None, only_release=None):
        vocab = simtok_ref.Vocab(MERGES)
        catalog = simtok_ref.Catalog(ROOT / "contracts/release-catalog.json")
        salt = (PRIVATE / "salt").read_bytes()
        with ExitStack() as stack:
            instances = {}
            for call in self.run["calls"] if calls is None else calls:
                model = call["model"]
                if call["transport"] != "sdk" or model not in (*ALIASES, *catalog.releases):
                    continue
                choices = sorted(catalog.releases) if model in ALIASES else [model]
                body = call["body"]
                for release in choices:
                    if (only_release and release != only_release) or not oracle_applicable(call, release):
                        continue
                    adapter = catalog.adapter_for(release) if model == "sim-7b:support" else None
                    key = release + "|" + (adapter or "-")
                    if key not in instances:
                        kwargs = {} if adapter is None else dict(lora="support", lora_version=adapter.split("-")[-1])
                        instances[key] = stack.enter_context(Oracle(release, salt, vocab_path=str(MERGES), **kwargs))
                    prompt = simtok_ref.render(vocab, catalog, release, body["messages"])
                    stops = catalog.effective_stops(release, body.get("stop"))
                    result = instances[key].run(prompt_tokens=prompt, stop=stops, temperature=body["temperature"],
                                                top_p=body["top_p"], seed=body["seed"], max_tokens=body["max_tokens"])
                    call["oracle"][key] = dict(release=release, adapter=adapter, template=catalog.template_of(release),
                                               prompt_tokens=len(prompt), prompt_sha256=simtok_ref.prompt_digest(prompt),
                                               stops=stops, token_ids=result["tokens"], finish_reason=result["finish_reason"])

    def engine_starts(self):
        for name in DEVICES:
            observed = agent(self.inventory, name, "GET", "engine")
            self.run["engine_starts"].extend(dict(replica=name, at_ms=self.clock.unix(row["unix_ms"]), pid=row["pid"])
                                             for row in observed["starts"])

    def export_ledger(self):
        agent(self.inventory, "edge", "DELETE", "billing")
        billing = Path("/edge-data/billing")
        # Status 125 stands for a data directory that billing.md does not allow.
        stdout, stderr, code = b"", b"no data directory of regular files and directories", 125
        with tempfile.TemporaryDirectory(prefix="s13-ledger-", dir="/candidate") as directory:
            if all(not p.is_symlink() and (p.is_dir() or p.is_file()) for p in (billing, *billing.rglob("*"))):
                snapshot = Path(directory) / "snapshot"
                shutil.copytree(billing, snapshot)
                os.chmod(directory, 0o755)
                for item in (snapshot, *snapshot.rglob("*")):
                    os.chown(item, 65534, 65534)
                export = Processes(65534, channel="/run/cb-ledger").Popen(
                    ["/app/.halyard-build/bin/halyard-ledger-export", "--data-dir", str(snapshot)],
                    stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, cwd="/app")
                try:
                    stdout, stderr = export.communicate(timeout=75)
                    code = export.returncode
                except subprocess.TimeoutExpired:
                    export.proxy.kill()  # The process service then ends the participant.
                    export.wait()
                    stderr, code = b"no exit within the time limit", 124
        (OUT / "ledger-export.jsonl").write_bytes(stdout)
        (OUT / "ledger-export.stderr").write_bytes(stderr)
        # A line that is not a JSON object stays in the evidence and fails the comparison.
        rows = [mapping(line) or {"malformed": line.decode("utf-8", "replace")} for line in stdout.splitlines()]
        self.run["ledger_snapshots"].append(dict(label="final", at_ms=self.clock.now(), exit_code=code, rows=rows))

    def device_records(self):
        ids = {0: None}
        for dev in self.devices.values():
            loaded = dev.rpc("ListLoaded", {"include_unloaded": True})
            if loaded.get("history_truncated") or loaded.get("truncated"):
                raise RuntimeError("device release history was truncated")
            for row in loaded["item"]:
                ids[int(row["release_id"])] = row["release"]
        for dev in self.devices.values():
            dev.capture(self.run, self.initial[dev.node], ids)

    def finish_capture(self):
        # The proxy has closed. A request that the router still holds open is not part of the capture.
        self.run["wire"] = list(self.run["wire"])
        # Check caller identity against the private inventory, independently of
        # the SDK result and the tenant on the eventual ledger entry.
        probes = {row["id"]: row for row in self.run["calls"] if row["phase"].startswith("rpl-")}
        for leg in self.run["wire"]:
            row = probes.get(leg["call_id"])
            if row is not None:
                token = self.keys[row["tenant"]]
                row["extra"]["authenticated"] = leg["request_headers"].get("authorization") == "Bearer " + token
        self.attempt("starts", self.engine_starts)
        self.attempt("ledger", self.export_ledger)
        self.attempt("device", self.device_records)
        self.run["capture_end_ms"] = self.clock.now()
        self.run["clock_offset_error_ms"] = self.clock.error_ms()

    def bootstrap(self):
        self.initial = {k: tuple(v) for k, v in json.loads((PRIVATE / "pre-deploy-counters.json").read_text()).items()}
        self.proxy.start()
        try:
            corpus = WORKLOAD.subtrials(self.seed, self.plan)
            rows = [c for c in corpus if c["phase"] == "existing-api" and c["case"] in {"normal", "stream"}]
            edge = next(c for c in corpus if c["phase"] == "template-edge" and c["sdk"] == "typescript"
                        and any("\u2028" in m["content"] for m in c["body"]["messages"]))
            messages = [dict(message) for message in edge["body"]["messages"]]
            messages[-1]["content"] += "\u2029"
            rows.append(dict(edge, body=dict(edge["body"], messages=messages), offset_ms=4800))
            with ThreadPoolExecutor(max_workers=2) as threads:
                self.phase(rows, "bootstrap", 0, threads)
        finally:
            self.proxy.close()
        self.clock.wait(max(c["finished_ms"] for c in self.run["calls"]) + 5500)
        self.finish_capture()
        if self.run["gaps"]:
            raise RuntimeError(f"incomplete bootstrap capture: {self.run['gaps']}")
        self.oracle()
        from evidence import parse_body, gunzip_b64
        calls = {c["id"]: c for c in self.run["calls"]}
        for leg in self.run["wire"]:
            if json.loads(b64decode(leg["request_body_b64"])) != calls[leg["call_id"]]["body"]:
                raise RuntimeError(f"bootstrap SDK changed request arguments for {leg['call_id']}")
            parsed = parse_body(leg["status"], leg["response_headers"], gunzip_b64(leg["body_gzip_b64"]))
            if not parsed["complete"] or json.loads(calls[leg["call_id"]]["sdk_result"])["result"] != "ok":
                raise RuntimeError(f"bootstrap SDK traffic failed on {leg['call_id']}: {parsed}")
        if len(self.run["wire"]) != len(calls):
            raise RuntimeError("bootstrap ingress coverage differs from SDK calls")
        tags = {row["tag"] for row in self.run["sequences"]}
        if set(calls) - tags:
            raise RuntimeError("bootstrap call missing device provenance")
        accepted = self.control("create", ROLLOUTS, dict(family="sim-7b", to_release="sim-7b-v2", weight=20), "bootstrap")
        if isinstance(accepted, dict) and accepted.get("id"):
            rollout = ROLLOUTS + "/" + accepted["id"]
            self.control("weight", rollout + "/weight", {"weight": 50}, "bootstrap-weight")
            self.control("rollback", rollout + "/rollback", {}, "bootstrap-rollback")
        self.control("placement", "/admin/v1/placement")
        start = self.clock.now() + 500
        probe = self.install_slow("r1", start, start + 1200, "s13-qualification")
        self.clock.wait(start + 300)
        active = self.devices["r1"].rpc("GetAdminStats")["slow_factor"]
        self.clock.wait(start + 1400)
        normal = self.devices["r1"].rpc("GetAdminStats")["slow_factor"]
        finished = self.devices["r1"].fault_effect(probe)
        write(OUT / "bootstrap-slowdown.json", dict(active_factor=active, final_factor=normal, fault=finished))
        if active != 4 or normal != 1 or finished["ended_by"] != "FAULT_END_WINDOW":
            raise RuntimeError("native slowdown probe did not become active and clear")
        write(OUT / "bootstrap-observations.json", self.run)

    def collect(self):
        start_stats = json.loads((PRIVATE / "pre-deploy-counters.json").read_text())
        self.initial = {k: tuple(v) for k, v in start_stats.items()}
        self.proxy.start()
        self.clock.wait(-6000)
        self.metrics("pre-main")
        samplers = [threading.Thread(target=self.attempt, args=("polls", function), daemon=True)
                    for function in (self.sample_devices, self.sample_controller, self.sample_metrics)]
        for sampler in samplers:
            sampler.start()
        try:
            with ThreadPoolExecutor(max_workers=8) as threads:
                plan = threads.submit(self.attempt, "rollout", self.control_plan)
                slow_node = self.run["selected"]["slow_replica"]
                fault = threads.submit(self.attempt, "slowdown", self.slowdown, slow_node) if slow_node else None
                self.attempt("main", self.phase, WORKLOAD.main_trial(self.seed, self.plan), "main", 0, threads)
                last = max((c["finished_ms"] for c in self.run["calls"]), default=0)
                self.clock.wait(max(self.run["duration_ms"], last) + 10000)
                self.metrics("post-main")
                plan.result()
                if fault:
                    fault.result()
                print(f"{self.plan}/{self.seed} finished main workload with {len(self.run['calls'])} calls", flush=True)
                subtrials = defaultdict(list)
                for call in WORKLOAD.subtrials(self.seed, self.plan):
                    subtrials[call["phase"]].append(call)
                self.attempt("oracle", self.prepare_cancellations, subtrials["billing-retry"] + subtrials["rec-outage"])
                for phase in PHASES:
                    start = int(self.clock.now()) + 11000
                    self.run["subtrial_starts_ms"][phase] = start
                    bill = threads.submit(self.attempt, "billing-fault", self.bill_control, start) if phase == "billing-retry" else None
                    self.attempt(phase, self.phase, subtrials[phase], phase, start, threads)
                    if bill:
                        bill.result()
                self.attempt("probes", self.rejections)
                if self.plan == "canary-rollback":
                    self.attempt("replay", self.durable_replay, subtrials, threads)
                self.attempt("edge-recovery", self.edge_recovery, subtrials, threads)
                self.attempt("control-recovery", self.prepare_drains, subtrials["rec-transition"])
                self.attempt("control-recovery", self.control_recovery, subtrials, threads)
        finally:
            self.stop_sampling.set()
            for sampler in samplers:
                sampler.join()
            self.proxy.close()
        self.clock.wait(max((c["finished_ms"] for c in self.run["calls"]), default=0) + 5500)
        self.finish_capture()
        write(OUT / "observations.json", self.run)
        self.attempt("oracle", self.oracle)
        self.run["channel_seals"] = {name: dict(records=len(self.run[name]), dropped=0,
                                                sha256=hashlib.sha256(canonical(self.run[name])).hexdigest())
                                     for name in CHANNELS}
        write(OUT / "run.json", self.run)
        write(OUT / "role-observations.json", self.roles)
        write(OUT / "coverage-observation.json", {
            "case_id": f"{self.plan}/{self.seed}", "seed": self.seed,
            "sdk_frames": sum(call["sdk_result"] is not None for call in self.run["calls"]),
            "ingress_legs": len(self.run["wire"]), "device_sequences": len(self.run["sequences"]),
            "faults": len(self.run["faults"]),
            "ledger_rows": sum(len(snapshot["rows"]) for snapshot in self.run["ledger_snapshots"]),
            "run_sha256": hashlib.sha256((OUT / "run.json").read_bytes()).hexdigest(),
        })


if __name__ == "__main__":
    trial = Trial(sys.argv[1], int(sys.argv[2]))
    if "--bootstrap-probe" in sys.argv:
        trial.bootstrap()
    else:
        trial.collect()
