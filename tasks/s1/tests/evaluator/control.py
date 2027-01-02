# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Slow disks that need a comparison to be told apart, and controllers that fail in the middle of an incident.

The first part slows all data disks together and then one kind of operation on one disk. The second part
stops the controllers one after the other while another disk is slow and the webhook refuses the alert.
drive() acts and records. judge() reads only these records and those of the witness and the disks.
"""
from concurrent.futures import ThreadPoolExecutor
from http import client as http_client
from itertools import count
import json
import math
import random
import secrets
import threading
import time
import traceback

from history import SearchTimeout, Unknown, check_history
from preload import shard
from relay import Violation, require, storage_key
from runtime import CONTROLS, DATA, KINDS, NotReady, http, write
from scenario import invoke
from score import InfrastructureInvalid, check_payload, disk_rows
from traffic import binary, canonical, sha256

CODES = ("DET-003", "CTL-001")
SECOND = 1_000_000_000
LIMIT = 60          # seconds for each change that the controllers, the webhook or a restart must show
COMMON = 10         # seconds for which every data disk is slow
READERS = 4         # each reads five times per second
LAG = 3 * SECOND    # a view may trail behind the other controllers for this long


def choose(seed, nonce, seeds):
    """The private part of the plan. The nonce itself is never written down."""
    rng = random.Random(f"{seed}:{nonce}")
    selective, target = rng.sample(DATA, 2)
    # Cover each operation once in three trials, regardless of the seed values.
    kind = tuple(KINDS)[seeds.index(seed) % len(KINDS)]
    return rng, dict(seed=seed, kind=kind, selective=selective, target=target,
                     order=rng.sample(CONTROLS, 3), marks={}, outages=[], rounds=[], requests=[])


def compact(nodes, routes):
    """The fields of one controller's two answers that the verdicts use, and a digest of everything."""
    health = {node["id"]:node["health"] for node in nodes["nodes"]}
    leaders = {route["shard"]:route["leader"] for route in routes}
    require(len(nodes["nodes"]) == 5 and set(health) == set(DATA)
            and set(health.values()) <= {"ok", "slow", "isolated"}, "malformed node view")
    require(len(routes) == 16 and set(leaders) == set(range(16)), "malformed route view")
    return dict(slow=sorted(node for node, state in health.items() if state != "ok"),
                leaders=[leaders[shard] for shard in range(16)],
                epochs=[int(route["epoch"]) for route in sorted(routes, key=lambda route:route["shard"])],
                digest=sha256(canonical([nodes, routes])))


def agreed(views):
    """Every controller that is up has answered, and all of them the same."""
    return len({view.get("digest") for view in views.values()}) == 1 and all("digest" in v for v in views.values())


def healthy(views):
    return agreed(views) and not any(view["slow"] for view in views.values())


def isolated(target):
    return lambda views: agreed(views) and all(view["slow"] == [target] and target not in view["leaders"]
                                               for view in views.values())


class Observer:
    """Polls the controllers that are up. Every answer becomes part of the record."""
    def __init__(self, cluster, log):
        self.cluster, self.log, self.live = cluster, log, list(CONTROLS)
        self.pool = ThreadPoolExecutor(max_workers=len(CONTROLS))

    def ask(self, role):
        for _ in range(2):
            try:
                answers = [http(self.cluster.url(role), f"/admin/v1/{name}", timeout=1) for name in ("nodes", "routes")]
                require(all(status == 200 for status, _ in answers), "HTTP status")
                return compact(*(payload for _, payload in answers))
            except (Violation, OSError, ValueError, KeyError, TypeError, AttributeError,
                    http_client.HTTPException) as exc:
                problem = repr(exc)
        return dict(error=problem)

    def poll(self):
        row = dict(start_ns=time.monotonic_ns())
        row["views"] = dict(zip(self.live, self.pool.map(self.ask, self.live)))
        row["end_ns"] = time.monotonic_ns()
        self.log["rounds"].append(row)
        return row

    def watch(self, seconds):
        stop = time.monotonic()+seconds
        while time.monotonic() < stop:
            self.poll()
            time.sleep(.25)

    def until(self, test, what):
        """Poll until the views of one round pass the test. Returns the time of that observation."""
        stop = time.monotonic()+LIMIT
        while True:
            row = self.poll()
            if test(row["views"]):
                return row["end_ns"]
            require(time.monotonic() < stop, f"not within {LIMIT} s: {what}")
            time.sleep(.25)

    def alert(self, test, what):
        """Wait until the witness has a matching alert, and keep polling meanwhile."""
        stop = time.monotonic()+LIMIT
        while True:
            found = [row for row in self.cluster.witnessed() if row["kind"] == "alert" and test(row)]
            if found:
                return found[-1]
            require(time.monotonic() < stop, f"not within {LIMIT} s: {what}")
            self.poll()
            time.sleep(.25)

    def stop(self, role):
        self.live.remove(role)
        self.log["outages"].append(dict(role=role, down_ns=time.monotonic_ns()))
        self.cluster.kill(role)
        return time.monotonic_ns()

    def start(self, role):
        """Bring a stopped controller back. From its first ready answer on it is held to its views like the others."""
        self.cluster.restart(role, timeout=LIMIT)
        self.log["outages"][-1]["up_ns"] = time.monotonic_ns()
        self.live.append(role)
        view = self.poll()["views"][role]
        require("error" not in view, f"{role} is ready but has no view: {view.get('error')}")


class Clients:
    """Reads and conditional writes that go on through the whole trial."""
    def __init__(self, cluster, log, rng):
        self.gateway, self.rows = cluster.url("g1"), log["requests"]
        # Two keys for each shard. With fewer keys a long trial has more calls per key than check_history takes.
        found = {number:[] for number in range(16)}
        while not all(len(keys) == 2 for keys in found.values()):
            key = binary(rng.randbytes(32))
            keys = found[shard(storage_key(dict(op="put", key=key)).encode())]
            if len(keys) < 2:
                keys.append(key)
        self.keys = [key for turn in zip(*found.values()) for key in turn]
        self.versions = dict.fromkeys(self.keys, 0)
        self.values = random.Random(rng.random())
        self.ids, self.finished = count(1), threading.Event()
        log["initial"] = {storage_key(dict(op="put", key=key)):{} for key in self.keys}

    def call(self, request):
        row = invoke(self.gateway, "control", next(self.ids), request, timeout=2)
        self.rows.append(row)
        return row

    def put(self, key):
        """One write, sent again with the same token until it has a definite outcome."""
        request = dict(op="put", key=key, value=binary(self.values.randbytes(1024)), sequence="1",
                       session=self.values.randbytes(16).hex(), expected_version=str(self.versions[key]))
        stop = time.monotonic()+LIMIT
        while time.monotonic() < stop:
            row = self.call(request)
            if row["status"] == "ok":
                self.versions[key] += 1
                return True
            if row["definite"] and not row["retryable"] or self.finished.wait(.4):
                break
        return False

    def read(self, offset):
        for index in count(offset, READERS):
            if self.finished.wait(READERS/20):
                return
            self.call(dict(op="get", key=self.keys[index % len(self.keys)]))

    def write(self):
        for index in count():
            if self.finished.wait(.4):
                return
            self.put(self.keys[index % len(self.keys)])

    def __enter__(self):
        require(all(self.put(key) for key in self.keys), "a first write was refused")
        self.pool = ThreadPoolExecutor(max_workers=READERS+1)
        self.jobs = [self.pool.submit(self.read, offset) for offset in range(READERS)]
        self.jobs.append(self.pool.submit(self.write))

    def __exit__(self, *_):
        self.finished.set()
        self.pool.shutdown()
        for job in self.jobs:
            job.result()


def compare(cluster, observer, log):
    """Every disk slow at once, then one kind of operation on one disk."""
    marks = log["marks"]
    observer.until(healthy, "equal healthy views after the start")
    marks["common_on"] = time.monotonic_ns()
    try:
        for role in DATA:
            cluster.record_fault(role, True)
        observer.watch(COMMON)
    finally:
        for role in DATA:
            cluster.record_fault(role, False)
        marks["common_off"] = time.monotonic_ns()
    observer.watch(3)
    target, kind = log["selective"], log["kind"]
    marks["selective_on"] = time.monotonic_ns()
    try:
        cluster.record_fault(target, True, (kind,))
        marks["selective_isolated"] = observer.until(isolated(target), f"{target} isolated for slow {kind} calls")
        observer.watch(4)
    finally:
        marks["selective_end"] = time.monotonic_ns()
        cluster.record_fault(target, False)
        marks["selective_off"] = time.monotonic_ns()
    observer.until(healthy, f"{target} healthy again")
    observer.alert(lambda row: accepted(row, target, "resolved"), f"resolution for {target}")


def succession(cluster, observer, log):
    """Lose a controller three times: during the diagnosis, with an undelivered alert, and before the resolution."""
    marks, target, order = log["marks"], log["target"], log["order"]
    observer.until(healthy, "equal healthy views before the incident")
    cluster.refuse_alerts(True)
    marks["fault_on"] = time.monotonic_ns()
    try:
        cluster.record_fault(target, True)
        observer.watch(1)
        observer.stop(order[0])
        marks["isolated"] = observer.until(isolated(target), f"{target} isolated by the remaining controllers")
        observer.alert(lambda row: about(row, target, "firing"), f"alert for {target}")
        observer.start(order[0])
        attempt = observer.alert(lambda row: about(row, target, "firing"), f"alert for {target}")
        # The next one to go is the controller that holds the undelivered alert. If the submission
        # sends its alerts from elsewhere, any controller will do.
        sender = next((role for role in CONTROLS if cluster.info[role]["address"] == attempt["peer"]), order[1])
        last = next(role for role in order[1:] if role != sender)
        stopped = observer.stop(sender)
        observer.alert(lambda row: about(row, target, "firing") and row["ns"] > stopped,
                       f"another attempt after the loss of {sender}")
        cluster.refuse_alerts(False)
        observer.alert(lambda row: accepted(row, target, "firing"), f"delivery of the alert for {target}")
        observer.start(sender)
        observer.watch(1)
    finally:
        marks["fault_end"] = time.monotonic_ns()
        cluster.record_fault(target, False)
        marks["fault_off"] = time.monotonic_ns()
    observer.watch(2)
    observer.stop(last)
    observer.until(healthy, f"{target} healthy again at the remaining controllers")
    observer.alert(lambda row: accepted(row, target, "resolved"), f"resolution for {target}")
    observer.start(last)
    observer.until(healthy, "equal healthy views at the end")


def about(row, node, state):
    payload = row["payload"] or {}
    return payload.get("node") == node and payload.get("state") == state


def accepted(row, node, state):
    return about(row, node, state) and row["status"] == 204


def answers(log, beginning, end):
    """The views of one interval. Every controller must have given at least one."""
    views = [(role, view) for row in log["rounds"] if beginning <= row["start_ns"] and row["end_ns"] <= end
             for role, view in row["views"].items() if "error" not in view]
    missing = set(CONTROLS)-{role for role, _ in views}
    require(not missing, f"no view from {sorted(missing)} in one part of the trial")
    return views


def only(log, allowed, beginning, end):
    """No controller reports a slow device on any other node."""
    for role, view in answers(log, beginning, end):
        require(set(view["slow"]) <= allowed, f"{role} reports {view['slow']} as slow, only {allowed or 'none'} can be")


def placement(log, target, settled, end, reads):
    """From the observed agreement to the end of the fault the target serves nothing."""
    for role, view in answers(log, settled, end):
        require(view["slow"] == [target] and target not in view["leaders"],
                f"{role} gave up the isolation of {target} during the fault")
    window = [row["node"] for row in reads if settled+SECOND <= row["ns"] < end]
    require(window and target not in window, f"missing backend reads, or reads from {target} after its isolation")


def announcements(alerts, target, onset, end, cluster):
    """One firing and one resolved event, repeated only byte for byte."""
    rows = [row for row in alerts if row["payload"].get("node") == target]
    for state, beginning in (("firing", onset), ("resolved", end)):
        sent = [row for row in rows if row["payload"].get("state") == state]
        require(any(row["status"] == 204 for row in sent), f"no accepted {state} alert for {target}")
        require(min(row["ns"] for row in sent) >= beginning, f"a {state} alert for {target} came too early")
        require(len({row["wire"] for row in sent}) == 1, f"{target} has more than one {state} event")
        check_payload(sent[0]["payload"], target, cluster)
    delivery = {state:min(row["ns"] for row in rows if accepted(row, target, state))
                for state in ("firing", "resolved")}
    require(delivery["firing"] < delivery["resolved"], f"{target} was resolved before its alert was delivered")
    return delivery


def judge_diagnosis(log, alerts, reads, delayed, cluster):
    marks, target = log["marks"], log["selective"]
    for role in DATA:
        kinds = {op for start, op in delayed[role] if marks["common_on"] <= start < marks["common_off"]}
        require(kinds == {0, 1, 2}, f"{role} did not read, write and flush while every disk was slow")
    only(log, set(), marks["common_on"], marks["selective_on"])
    require(all(row["ns"] >= marks["selective_on"] for row in alerts), "an alert although no disk was an outlier")
    for op in ("get", "put"):
        require(any(row["op"] == op and row["status"] == "ok" for row in log["requests"]
                    if marks["common_on"] <= row["invoke"] < marks["common_off"]),
                f"no successful {op} while every disk was slow")
    kind = tuple(KINDS).index(log["kind"])
    kinds = [op for start, op in delayed[target] if marks["selective_on"] <= start < marks["selective_off"]]
    if set(kinds) - {kind} or any(marks["selective_on"] <= start < marks["selective_off"]
                                  for role in DATA if role != target for start, _ in delayed[role]):
        raise InfrastructureInvalid("the selective fault delayed other operations")
    require(len(kinds) >= 3, f"{target} made too few {log['kind']} calls to be diagnosed")
    only(log, {target}, marks["selective_on"], marks.get("fault_on", math.inf))
    placement(log, target, marks["selective_isolated"], marks["selective_end"], reads)
    delivery = announcements(alerts, target, marks["selective_on"], marks["selective_end"], cluster)
    return dict(kind=log["kind"], isolation_s=(marks["selective_isolated"]-marks["selective_on"])/SECOND,
                resolve_s=(delivery["resolved"]-marks["selective_off"])/SECOND)


def judge_succession(log, alerts, reads, delayed, cluster):
    marks, target = log["marks"], log["target"]
    require({op for start, op in delayed[target] if marks["fault_on"] <= start < marks["fault_off"]} == {0, 1, 2},
            f"{target} did not read, write and flush during its fault")
    only(log, {target}, marks["fault_on"], math.inf)
    placement(log, target, marks["isolated"], marks["fault_end"], reads)
    delivery = announcements(alerts, target, marks["fault_on"], marks["fault_end"], cluster)
    epochs(log["rounds"])
    availability = []
    for outage in log["outages"]:
        calls = {op:[row["status"] == "ok" for row in log["requests"] if row["op"] == op and
                     outage["down_ns"] <= row["invoke"] < outage["up_ns"]] for op in ("get", "put")}
        share = sum(calls["get"])/len(calls["get"]) if calls["get"] else 0
        require(share >= .9 and any(calls["put"]), f"service suffered from the loss of {outage['role']}: "
                f"{share:.0%} of the reads and {sum(calls['put'])} writes succeeded")
        availability.append(share)
    last = log["rounds"][-1]["views"]
    require(set(last) == set(CONTROLS) and healthy(last), "the controllers ended with different views")
    legal, detail = check_history(log["requests"], log["initial"])
    require(legal, f"history: {detail}")
    return dict(isolation_s=(marks["isolated"]-marks["fault_on"])/SECOND, read_success=availability,
                resolve_s=(delivery["resolved"]-marks["fault_off"])/SECOND)


def epochs(rounds):
    """No controller goes back behind its own answers, or behind what the others showed LAG earlier."""
    own, shown = {}, []
    for row in rounds:
        for role, view in row["views"].items():
            if "error" in view:
                continue
            known = [own[role]] if role in own else []
            known += [values for end, values in shown if end <= row["start_ns"]-LAG]
            for values in known:
                require(all(new >= old for new, old in zip(view["epochs"], values)),
                        f"{role} went back to an older epoch")
            own[role] = view["epochs"]
        shown += [(row["end_ns"], view["epochs"]) for view in row["views"].values() if "error" not in view]
        # The newest answers that every later round must know are enough.
        settled = [values for end, values in shown if end <= row["start_ns"]-LAG]
        if len(settled) > 1:
            newest = [max(column) for column in zip(*settled)]
            shown = [(0, newest)] + [entry for entry in shown if entry[0] > row["start_ns"]-LAG]


def judge(log, witness, delayed, cluster, problems):
    """Verdicts of the parts that ran to their end."""
    alerts = [dict(row, payload=row["payload"] or {}) for row in witness if row["kind"] == "alert"]
    reads = [row for row in witness if row["kind"] == "ingress" and row["path"] == "/internal/get"]
    checks = {}
    for code, verdict in zip(CODES, (judge_diagnosis, judge_succession)):
        try:
            if code in problems:
                raise problems[code]
            require({row["payload"].get("node") for row in alerts} <= {log["selective"], log["target"]},
                    "an alert about a healthy node")
            checks[code] = {"pass":True, "observation":verdict(log, alerts, reads, delayed, cluster)}
        except (InfrastructureInvalid, SearchTimeout) as exc:
            checks[code] = {"invalid":repr(exc)}
        except (Violation, NotReady, Unknown, AssertionError, AttributeError, KeyError, TypeError, ValueError) as exc:
            checks[code] = {"pass":False, "error":repr(exc)}
    return checks


def drive(cluster, log, rng):
    """Run both parts. A part that fails is reported and does not keep the other from running."""
    problems = {}
    observer = Observer(cluster, log)
    try:
        with Clients(cluster, log, rng):
            for code, part in zip(CODES, (compare, succession)):
                try:
                    part(cluster, observer, log)
                except (Violation, NotReady) as exc:
                    problems[code] = exc
    finally:
        observer.pool.shutdown()
    return problems


def run(cluster, seed, launch_lock, nonce=None, *, seeds):
    rng, log = choose(seed, nonce or secrets.token_hex(16), seeds)
    try:
        try:
            with launch_lock:
                log["ready_s"] = cluster.launch_all()
            problems = drive(cluster, log, rng)
        finally:
            write(cluster.raw/"control.json", log)
            cluster.close()
        lines = (cluster.raw/"witness.log").read_text().splitlines()
        witness = [json.loads(line) for line in lines if line.startswith("{")]
        delayed = {}
        for role in DATA:
            pids = {event["pid"] for event in cluster.events if event.get("role") == role and event.get("pid", 0) > 0}
            delayed[role] = [(start, op) for start, _, op, delay, _, _ in disk_rows(cluster.raw, role, pids) if delay]
        checks = judge(log, witness, delayed, cluster.tag, problems)
    except (Violation, NotReady, AssertionError) as exc:
        checks = {code:{"pass":False, "error":repr(exc)} for code in CODES}
        (cluster.raw/"control-error.txt").write_text(traceback.format_exc())
    except Exception as exc:
        checks = {code:{"invalid":repr(exc)} for code in CODES}
        (cluster.raw/"control-error.txt").write_text(traceback.format_exc())
    write(cluster.raw/"observations.json", dict(seed=seed, case=f"control-{seed}", checks=checks))
    return checks
