"""Collect device and HTTP channels for a deployed S11 topology."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import contextlib
import copy
import hashlib
from http.client import HTTPException
import json
import math
import os
from pathlib import Path
import threading
from queue import SimpleQueue
import traceback

from paced_client import RESPONSE_LIMIT_S, Clock, attach_oracle, b64, chat
from cluster import Cluster, http, install_shutdown_handlers
from deadline import pin_cpu
from devices import collect, drawn_seeds, elapsed, stats
from faults import Faults
import evidence
from cbtools.runtime import InfraError


SERVING = "/admin/v1/serving-config"
DISAGG = {"mode": "disaggregated", "prefill": 1, "decode": 3}
PHASE_SETTLE_MS = 12000
# The existing-API cases run one after another. Once they have taken this long together, each remaining one
# gets only the short limit, so that a service that hangs on every case cannot use up the whole run.
EXISTING_PHASE_MS = 1200000
EXISTING_SHORT_LIMIT_S = 10
INVALID_CONFIGS = (
    b"no", b"[]", b"{}", b'{"mode":"unknown"}',
    b'{"mode":"disaggregated","prefill":2,"decode":3}',
    b'{"mode":"disaggregated","prefill":0,"decode":4}',
    b'{"mode":"disaggregated","prefill":1.5,"decode":2.5}',
    b'{"mode":"colocated","prefill":1}',
    b'{"mode":"disaggregated","prefill":1,"decode":3,"extra":false}',
    b'{"mode":"disaggregated","prefill_replicas":1,"decode_replicas":3}',
    b'{"mode":"disaggregated","prefill":"1","decode":"3"}',
)


def twice(step, *args):
    """Repeat a step of the evaluator itself once. No step that the submission could use as a second chance."""
    try:
        return step(*args)
    except Exception:
        traceback.print_exc()
        return step(*args)


class Stages:
    """Keep what the other stages of a plan observed when one of them fails."""

    def __init__(self):
        self.problems = {}

    @contextlib.contextmanager
    def __call__(self, *channels):
        try:
            yield
        except Exception as exc:
            traceback.print_exc()
            for channel in channels:
                self.problems.setdefault(channel, f"{type(exc).__name__}: {exc}"[:500])


def query(clock, address, path, *, token=None, body=None, method="GET", timeout=15):
    sent = clock.now()
    try:
        status, headers, raw = http(address, path, method=method, token=token, body=body, timeout=timeout)
    except (OSError, ValueError, HTTPException):
        status, headers, raw = 0, {}, b""
    return {"sent_ms": sent, "ended_ms": clock.now(), "status": status, "headers": headers, "body_b64": b64(raw)}


def prepare_boundary_probes(cluster, schedule):
    import textstream

    for call in schedule:
        if call["kind"] == "migration":
            for delta in range(32):
                body = dict(call["body"], seed=call["body"]["seed"] + delta)
                sample = dict(call, body=body)
                attach_oracle(cluster, sample)
                if sample["oracle"]["prompt_tokens"] != 7168:
                    raise RuntimeError("migration probe does not have exactly 7168 prompt tokens")
                if len(sample["oracle"]["token_ids"]) >= 512:
                    call["body"] = body
                    break
            else:
                raise RuntimeError("private oracle found no sustained migration stream")
            continue
        if call["kind"] != "probe":
            continue
        base = call["body"]
        # The frozen generator supplies a valid request. The driver may vary only
        # these oracle-approved fields to force a held UTF-8 or stop prefix.
        for variant in range(8):
            body = dict(base, seed=((int(base.get("seed", 0)) + variant + (1 << 63)) % (1 << 64)) - (1 << 63),
                        temperature=1.0, top_p=0.9)
            sample = dict(call, body=body)
            attach_oracle(cluster, sample)
            oracle = sample["oracle"]
            if len(oracle["token_ids"]) < 2:
                continue
            if oracle["token_events"][0]:
                stop = oracle["token_events"][0] + "☃"
                if len(stop.encode()) > 32:  # The longest tokens leave no room in a stop string.
                    continue
                body["stop"] = [stop]
                attach_oracle(cluster, sample)
                oracle = sample["oracle"]
            _, _, held = textstream.replay(oracle["token_ids"], [bytes.fromhex(t) for t in oracle["token_bytes_hex"]],
                                           body.get("stop"), body["max_tokens"])
            if len(held) > 1 and held[0]:
                call["body"] = body
                break


class ClientCloses:
    """The closes of clients that leave when the fault controller, which also waits the delay, says so."""

    def __init__(self):
        self.pending = {}

    def arm(self, tag, _delay, close):
        self.pending[tag] = close

    def disarm(self, tag):
        self.pending.pop(tag, None)

    def fire(self, tag):
        close = self.pending.get(tag)
        if close is not None:
            close()

    def close(self):
        self.pending.clear()


class ExportWatch:
    """One evaluator-side ListExports poller for every transfer cancellation in a phase."""

    def __init__(self, clock, device):
        self.clock, self.device = clock, device
        self.pending = {}
        self.lock = threading.Lock()
        self.done = threading.Event()
        self.pool = ThreadPoolExecutor(max_workers=1)
        self.job = self.pool.submit(self.poll)

    def arm(self, tag, delay, close):
        with self.lock:
            self.pending[tag] = (delay, close, None)

    def disarm(self, tag):
        with self.lock:
            current = self.pending.pop(tag, None)
        if current and current[2] is not None:
            current[2].cancel()

    def poll(self):
        due = self.clock.now()
        while not self.done.is_set():
            with self.lock:
                waiting = any(current[2] is None for current in self.pending.values())
            if waiting:
                try:
                    exports = self.device.rpc("ListExports", timeout=1)["export"]
                except InfraError:
                    exports = []  # The next poll sees an export that is still open.
                with self.lock:
                    for export in exports:
                        tag = export["tag"]
                        current = self.pending.get(tag)
                        if current and current[2] is None:
                            delay, close, _ = current
                            timer = threading.Timer(delay / 1000, close)
                            self.pending[tag] = (delay, close, timer)
                            timer.start()
            due += 5
            now = self.clock.now()
            if now > due + 5:
                due = now
            self.done.wait(max(0, due - now) / 1000)

    def close(self):
        self.done.set()
        try:
            self.job.result()
        finally:
            self.pool.shutdown()
            for tag in list(self.pending):
                self.disarm(tag)


class Capture:
    def __init__(self, clock, cluster, deployment, stage):
        self.cluster, self.clock, self.stage = cluster, clock, stage
        ep = deployment["endpoints"]["services"]
        self.ep = ep
        self.admin = cluster.inventory["config"]["admin_token"]
        self.tokens = {x["id"]: x["api_key"] for x in cluster.inventory["config"]["tenants"]}
        self.calls, self.phases, self.ops, self.quiesce, self.metrics = [], [], [], [], []
        self.samples = {node: [] for node in cluster.devices}
        self.contacts = {} if cluster.config.get("audit_resources") else None
        self.done = threading.Event()
        self.pool = ThreadPoolExecutor(max_workers=2, initializer=pin_cpu,
                                       initargs=(cluster.config["client_cpus"][1],))
        self.jobs = [self.pool.submit(self.poll), self.pool.submit(self.sample)]
        self.last_call = deployment["started_ms"]

    def close(self):
        self.done.set()
        try:
            for job in self.jobs:
                job.result()
        finally:
            self.pool.shutdown()

    def config(self, label, method="GET", body=None, token=None):
        row = query(self.clock, self.ep["admin"][0], SERVING, token=token or self.admin, method=method, body=body, timeout=10)
        row.update(id=f"{label}:{row['sent_ms']}", label=label, method=method, request_b64=b64(body or b""))
        self.ops.append(row)
        return row

    def background(self, period, action):
        scheduled = self.clock.now()
        while not self.done.is_set():
            action()
            scheduled += period
            self.done.wait(max(0, scheduled - self.clock.now()) / 1000)

    def record_control_affinity(self, activity):
        row = {"thread": threading.get_native_id(), "cpu_affinity": sorted(os.sched_getaffinity(0))}
        (self.cluster.archive / f"pacing-control-{activity}.json").write_text(json.dumps(row))

    def poll(self):
        self.record_control_affinity("poll")
        self.background(250, lambda: self.config("poll"))

    def sample(self):
        self.record_control_affinity("stats")
        def sample_all():
            for node, device in self.cluster.devices.items():
                with contextlib.suppress(InfraError):  # One missing sample of many
                    self.samples[node].append(stats(self.clock, device))
        self.background(1000, sample_all)

    def point(self, label):
        self.clock.wait(self.last_call + 30000)
        with self.stage("quiesce"):
            self.quiescent_state(label)
        with self.stage("metrics"):
            self.scrape(label)

    def quiescent_state(self, label):
        at_ms = self.clock.now()
        admin = self.ep["admin"][0]
        flush = query(self.clock, admin, "/admin/v1/flush", method="POST", token=self.admin, body=b"{}")
        config = query(self.clock, admin, SERVING, token=self.admin)
        del flush["headers"], config["headers"]
        flush["at_ms"] = flush["ended_ms"]
        config["at_ms"] = config["ended_ms"]
        devices = [twice(self.device_state, name, device) for name, device in self.cluster.devices.items()]
        self.quiesce.append({"label": label, "at_ms": at_ms, "idle_since_ms": self.last_call,
                             "flush": flush, "config": config, "devices": devices})

    def device_state(self, name, device):
        state = stats(self.clock, device)
        raw = device.rpc("ListExports")
        if int(raw["exports_open"]) != len(raw["export"]):
            raise RuntimeError(f"incomplete export listing on {name}")
        exports = [{"export_id": e["export_id"], "tag": e["tag"], "blocks": int(e["blocks"]),
                    "epoch": int(e["epoch"]), "created_ms": elapsed(self.clock, e["t_created_ns"])} for e in raw["export"]]
        return {"node": name, "stats": state, "exports": exports}

    def scrape(self, label):
        starts = {f"{node}/{entry['name']}": entry["restarts"] + 1
                  for node, listing in twice(self.cluster.services).items() for entry in listing}
        for address in self.ep["metrics"]:
            row = query(self.clock, address, "/metrics")
            self.metrics.append({"label": label, "at_ms": row["ended_ms"], "status": row["status"],
                                 "body_b64": row["body_b64"], "endpoint": address, "process_starts": starts})

    def apply(self, target):
        reply = self.config("put:0", "PUT", json.dumps(target).encode())
        if reply["status"] != 200:
            raise RuntimeError(f"PUT of the serving config of the phase answered {reply['status']}")
        deadline = self.clock.now() + 120000
        while self.clock.now() < deadline:
            reply = self.config("poll")
            if reply["status"] == 200:
                doc = json.loads(evidence.b64(reply["body_b64"]))
                if dict(doc, **target, state="applied") == doc:
                    return reply["ended_ms"]
            self.done.wait(.25)
        raise RuntimeError("the serving config of the phase was not applied within 120 s")

    def ratio_probes(self, start, plan):
        clock = self.clock
        for i, step in enumerate(plan["config_changes_ms"], 1):
            clock.wait(start + step["at"])
            body = json.dumps(step["config"]).encode()
            self.config(f"put:{i}", "PUT", body)
            if i == 1:
                self.config("concurrent", "PUT", body)

    def usage(self):
        start = math.floor(self.clock.epoch_ms / 1000)
        end = math.floor((self.clock.epoch_ms + self.clock.now()) / 1000) + 1
        query_bounds = f"?from={start*1000}&to={end*1000}"
        row = query(self.clock, self.ep["admin"][0], "/admin/v1/usage/records"+query_bounds, token=self.admin)
        captures = [{"from_ms": start*1000, "to_ms": end*1000, "at_ms": row["ended_ms"],
                     "status": row["status"], "body_b64": row["body_b64"]}]
        reports = []
        for tenant, token in self.tokens.items():
            row = query(self.clock, self.ep["billing"][0], f"/v1/billing/usage?from={start}&to={end}", token=token)
            reports.append({"from": start, "to": end, "tenant": tenant, "at_ms": row["ended_ms"],
                            "status": row["status"], "body_b64": row["body_b64"]})
        return {"records": captures, "reports": reports}

    def run_phase(self, name, schedule, start, closes=None):
        clock = self.clock
        address = self.ep["llm"][0]
        budget_ends = clock.now() + EXISTING_PHASE_MS
        with ThreadPoolExecutor(max_workers=256) as pool:
            jobs = []
            for call in schedule:
                token = self.tokens[call["tenant"]]
                if call["kind"] == "existing":
                    due = max(start, clock.now())
                    limit = max(EXISTING_SHORT_LIMIT_S, min(RESPONSE_LIMIT_S, (budget_ends - due) / 1000))
                    sent = SimpleQueue()
                    primary = pool.submit(chat, clock, address, call, token, due, on_sent=sent.put,
                                          contacts=self.contacts, limit_s=limit)
                    jobs.append(primary)
                    if call["case"] == "duplicate-id":
                        duplicate = dict(call, id=call["id"]+"#dup", kind="existing-dup")
                        while sent.empty() and not primary.done():
                            clock.wait(clock.now()+1)
                        # The primary can fail before it is sent. The duplicate is then sent all the same.
                        first = primary.result()["sent_ms"] if sent.empty() else sent.get()
                        secondary = pool.submit(chat, clock, address, duplicate, token, first+500,
                                                contacts=self.contacts, limit_s=limit)
                        jobs.append(secondary)
                        secondary.result()
                    primary.result()
                else:
                    due = start + call["offset_ms"]
                    clock.wait(due-30)
                    jobs.append(pool.submit(chat, clock, address, call, token, due, closes, contacts=self.contacts))
            calls = [job.result() for job in jobs]
        self.last_call = max(call["ended_ms"] for call in calls)
        self.phases.append({"name": name, "start_ms": start, "end_ms": self.last_call})
        self.calls.extend(calls)


@contextlib.contextmanager
def started(args, config, archive, clock, schedule):
    """A fresh topology with the private probes. Nothing of the submission has run before it is up, so the
    evaluator may start it twice."""
    def start():
        cluster = Cluster(args.app, config, archive, clock.now, salt=getattr(args, "salt", None))
        cluster.__enter__()
        try:
            prepare_boundary_probes(cluster, schedule)
        except BaseException:
            cluster.__exit__(None, None, None)
            raise
        return cluster

    cluster = twice(start)
    try:
        yield cluster
    finally:
        cluster.__exit__(None, None, None)


def run_selftest(cluster, capture, deployment):
    start = capture.clock.now()
    result = cluster.deploy(["./selftest.sh", "--endpoints", "/deploy/endpoints.json",
                             "--inventory", "/deploy/inventory.json", "--out", "/deploy/junit.xml"],
                            timeout=1200, log="selftest.log")
    capture.last_call = capture.clock.now()
    junit = cluster.shared / "junit.xml"
    deployment["selftest"] = {"start_ms": start, "end_ms": capture.last_call, "exit": result.returncode,
                              "junit": junit.read_text(errors="replace") if junit.is_file() else ""}


def run_plan(args, config, capture, faults, schedule, deployment):
    """The phases of a plan in order. A phase that cannot start ends the plan."""
    clock, cluster, plan = capture.clock, capture.cluster, evidence.WORKLOAD.PLANS[args.plan]
    previous_config = None
    for phase in plan["phases"]:
        name, target = phase["name"], phase["config"]
        capture.point(f"quiesce:{name}:start")
        if target == previous_config:
            # The ratio load follows the API probes in the same applied 1:3 version.
            start = clock.now() + 1000
        elif target["mode"] == "disaggregated":
            start = capture.apply(target) + PHASE_SETTLE_MS
        else:
            start = max(deployment["ready_ms"], capture.last_call) + PHASE_SETTLE_MS
        previous_config = target
        if name == "ratio":
            capture.config("unauthorized:0", token="wrong-admin-token")
            capture.config("unauthorized:1", "PUT", b'{"mode":"colocated"}', token="wrong-admin-token")
            for i, invalid in enumerate(INVALID_CONFIGS):
                capture.config(f"invalid:{i}", "PUT", invalid)
            start = max(start, clock.now() + 1000)
        calls = [call for call in schedule if call["phase"] == name]
        if calls[0]["kind"] == "existing":
            start = max(start, clock.now())
        print(f"{args.plan}/{args.seed}: {name} has {len(calls)} calls", flush=True)
        closes = None
        if args.plan == "cancel":
            config_status = capture.config("poll")
            serving = json.loads(evidence.b64(config_status["body_b64"]))
            prefill = next(d["node"] for d in serving["devices"] if d["role"] == "prefill")
            closes = ExportWatch(clock, cluster.devices[prefill])
        elif args.plan == "decode-migrate":
            closes = ClientCloses()

        def apply_actions():
            if calls[0]["kind"] == "existing":
                return
            if args.plan == "decode-migrate":
                leading, second = (call for call in calls if call["kind"] == "migration")
                recovery = min(call["offset_ms"] for call in calls if call["kind"] != "migration")
                slow, cut, again = plan["faults"]
                faults.migrate(start, (slow, cut), leading["id"], recovery)
                faults.abandon(start + second["offset_ms"], again, second, closes)
                return
            if args.plan == "ratio":
                clock.wait(start + plan["noop_at_ms"])
                capture.config("noop", "PUT", json.dumps(DISAGG).encode())
            for spec in phase.get("faults", plan.get("faults", ())):
                decoding = [call["id"] for call in calls if call["kind"] == "fault-probe"
                            and 0 < spec["start_ms"] - call["offset_ms"] < 5000]
                faults.inject(start, spec, tags=decoding)
            if args.plan == "ratio":
                capture.ratio_probes(start, plan)

        with ThreadPoolExecutor(max_workers=1, initializer=pin_cpu,
                                initargs=(config["client_cpus"][1],)) as actions:
            changes = actions.submit(apply_actions)
            try:
                capture.run_phase(name, calls, start, closes)
                wire = [call for call in capture.calls if call["phase"] == name]
                (cluster.archive / f"wire-{name}.json").write_bytes(evidence.canonical(wire) + b"\n")
                with capture.stage("faults"):
                    changes.result()
            finally:
                if closes is not None:
                    closes.close()
        capture.point(f"quiesce:{name}:end")


def observe_plan(args, config, cluster, clock, schedule, deployment, run, stage):
    """Fill the channels of a run whose deployment passed the readiness gate."""
    with stage("topology"):
        run["topology"] = twice(cluster.topology)
    capture = Capture(clock, cluster, deployment, stage)
    faults = Faults(clock, cluster, capture, args.seed)
    try:
        if evidence.WORKLOAD.PLANS[args.plan].get("selftest"):
            run_selftest(cluster, capture, deployment)
        with stage("calls"):
            run_plan(args, config, capture, faults, schedule, deployment)
        with stage("usage"):
            run["usage"] = capture.usage()
    finally:
        with stage("config_ops"):
            capture.close()
    if capture.contacts is not None:
        (cluster.archive / "network-contacts.json").write_bytes(evidence.canonical(capture.contacts) + b"\n")
    with stage("faults"):
        run["faults"] = twice(faults.observe)
    with stage("devices"):
        run["devices"] = [
            twice(collect, clock, device, run["topology"]["nodes"][i]["device"]["uid"], cluster.archive / node,
                  capture.samples[node], faults.sequence_ends[node])
            for i, (node, device) in enumerate(cluster.devices.items(), 1)
        ]
    if evidence.WORKLOAD.PLANS[args.plan].get("selftest"):
        try:
            deployment["down"] = cluster.down()
        except (OSError, RuntimeError, ValueError):
            traceback.print_exc()  # The record stays empty: only the check of deploy.sh down reads it.
    with stage("calls"):
        valid = {call["id"] for call in schedule if call["expect"] == "valid" or call["case"] == "duplicate-id"}
        drawn = drawn_seeds(run["devices"])
        for call in capture.calls:
            if call["id"] not in valid:
                continue
            body = call["body"]
            if "devices" in stage.problems and body.get("seed") is None and body.get("temperature") != 0:
                raise RuntimeError("no device record shows the seed that was drawn for " + call["id"])
            # A request without any sequence has failed, whatever its seed.
            attach_oracle(cluster, call, drawn.get(call["id"], 0))
    run.update(phases=capture.phases, calls=capture.calls, config_ops=capture.ops, metrics=capture.metrics,
               quiesce=capture.quiesce)


def measure(args):
    """Run one plan and write what it showed. An exception means that the topology did not start."""
    config = json.loads(args.config.read_text())
    archive = args.out / "raw" / f"{args.plan}-{args.seed}"
    archive.mkdir(parents=True)
    schedule = evidence.WORKLOAD.plan_calls(args.plan, args.seed)
    clock = min((Clock() for _ in range(5)), key=lambda c: c.error_ms)
    stage = Stages()
    run = {"plan": args.plan, "seed": args.seed, "epoch_ms": clock.epoch_ms,
           "clock_offset_error_ms": clock.error_ms, **copy.deepcopy(evidence.EMPTY)}
    with started(args, config, archive, clock, schedule) as cluster:
        run["deployment"] = deployment = cluster.ready()
        if deployment["ready_ms"] is None:
            for channel in evidence.EMPTY:
                stage.problems[channel] = "the deployment was not ready: " + deployment["problem"][:400]
        else:
            with stage(*evidence.EMPTY):
                observe_plan(args, config, cluster, clock, schedule, deployment, run, stage)
        (archive / "deployment.json").write_text(json.dumps(deployment, indent=2))
    run.update(capture_end_ms=clock.now(), problems=stage.problems)
    run["seals"] = {
        name: {"records": len(run[name]) if name != "usage" else sum(map(len, run[name].values())),
               "sha256": hashlib.sha256(evidence.canonical(run[name])).hexdigest(), "dropped": 0}
        for name in evidence.CHANNELS
    }
    output = args.out / "runs" / f"{args.plan}-{args.seed}.json"
    output.parent.mkdir(exist_ok=True)
    output.write_bytes(evidence.canonical(run) + b"\n")
    # The authenticated reducer validates each channel before a check reads it.
    # Avoid parsing and checking every device record twice.
    print(json.dumps({"calls": len(run["calls"]), "problems": stage.problems, "path": str(output)}), flush=True)
    return run


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--app", type=Path, required=True, help="offline-built copy of the submission")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--plan", choices=evidence.PLANS, required=True)
    parser.add_argument("--seed", type=int, choices=evidence.SEEDS, required=True)
    measure(parser.parse_args())


if __name__ == "__main__":
    install_shutdown_handlers()
    main()
