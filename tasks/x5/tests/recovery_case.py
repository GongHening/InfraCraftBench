# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The recovery case: partial failures that end neither a region nor all of its connections.

A planned switchover is interrupted, both platforms are killed and started again, the target of a switchover has no
working device, the primary loses only its way to the witness, and the registry diverges. Every part finds the current
primary itself, starts from two settled regions and gives all links back at its end, so that the outcome of one part
does not decide the next. Each pair has its own kill offsets, names and contents.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import hashlib
import itertools
import json
import threading
import time
import uuid

from case_clients import ObservationUnavailable, PORTS, REGIONS
from fixtures import Seed
from native.common import NS, REUNITED_S, other
from private_draw import private_bytes, private_rng

FULL_RATE = 50_000_000
PATIENCE_S = 60    # how long a client goes on repeating a request that has no final answer
INFERENCE_RETURN_S = 20    # a kill waits this long for the return of inference, and comes without it after that
DETECTED_S = 31    # longer than any detection_ms (30000) and than the 15 s for a changed serving health
SETTLED_LEDGER_S = 61
CRASH_TENANT = "beta"    # no other part sends inference for it
PROBE_TENANT = "alpha"    # its only inference until after both ledger reads
SMALL, LARGE, ADAPTER = "sim-1b-v1", "sim-3b-v1", "lora-alpha-v1"
CONFLICT_NAME = {"object": "key", "delete": "key", "version": "version", "alias": "alias"}


def answered(record):
    return record["transport"] is None and 200 <= record["status"] < 300


def retry_delay(record, raw):
    """How long a client waits before it repeats a keyed request, or None if it has its final answer."""
    if record["transport"] is not None:
        return .1
    if answered(record):
        return None
    hint = record["response_headers"].get("retry-after-ms", "")
    try:
        retryable = json.loads(raw)["error"]["retryable"] is True
    except (ValueError, KeyError, TypeError):
        retryable = False
    if not retryable and not (record["status"] == 409 and hint.isdigit()):    # 409: the first attempt still runs
        return None
    return min(1, int(hint) / 1000) if hint.isdigit() else .1


class CrashClients:
    """Clients of the region that is killed. Each repeats a request unchanged until it has a final answer."""

    def __init__(self, case, region, manifest):
        self.case, self.client, self.sink, self.region = case, case.client, case.sink, region
        self.name = "crash-" + private_bytes("recovery/crash/name", 4).hex()
        self.numbers = itertools.count()
        self.kept, self.removals, self.overwrites, self.inferences = (itertools.count() for _ in range(4))
        self.operations = []
        self.running, self.stopping, self.progress = {}, {}, {}
        self.dense = threading.Event()    # leaves no pause between requests, so that a kill interrupts some
        self.version = {"native_release": SMALL, "adapter": None, "manifest": manifest}
        self.refs = [self.create_version(), self.create_version()]
        self.ref = None
        self.move_alias()

    def repeat(self, name, tenant, method, path, payload, headers, *, stop_after=None):
        """All attempts of one request and the body of the last response."""
        attempts, deadline = [], time.monotonic() + PATIENCE_S
        while True:
            record, raw = self.client.call(self.region, "api", self.client.tenants[tenant], method, path,
                                           payload=payload, headers=headers, name="crash-" + name, timeout_s=8)
            attempts.append(record)
            delay = retry_delay(record, raw)
            if delay is None or time.monotonic() >= deadline or (stop_after and stop_after()):
                return attempts, raw
            time.sleep(delay)

    def finished(self, name, attempts):
        last = attempts[-1]
        self.case.require(answered(last), f"{name}: no success in {len(attempts)} attempts, the last was {last['id']} "
                                          f"({last['transport'] or last['status']})")

    # ------------------------------------------------------------------------------------------ mutations
    def wrote(self, record, kind, phase, fields):
        self.sink.append("writes.jsonl", {"id": record["id"], "http_id": record["id"], "writer": "crash",
                                          "tenant": "alpha", "kind": kind, "phase": phase, **fields})

    def mutate(self, kind, method, path, payload, headers=None, **fields):
        headers = {"Idempotency-Key": f"{self.name}-{next(self.numbers)}", **(headers or {})}
        attempts, raw = self.repeat(kind, "alpha", method, path, payload, headers)
        for record in attempts:
            self.wrote(record, kind, "crash", fields)
        identity = uuid.uuid4().hex
        self.sink.append("crash_operations.jsonl", {
            "id": identity, "kind": kind, "attempt_http_ids": [record["id"] for record in attempts], **fields})
        self.finished(kind, attempts)
        self.operations.append((identity, kind, len(attempts), (method, path, payload, headers), fields))
        return json.loads(raw)

    def put(self, key, body):
        checksum = hashlib.sha256(body).hexdigest()
        self.mutate("put", "PUT", f"/api/v1/objects/{self.name}/{key}", body, {"X-Content-SHA256": checksum},
                    namespace=self.name, key=key, sha256=checksum, bytes=len(body))

    def keep_object(self):
        number = next(self.kept)
        key = f"kept/{number}"
        self.put(key, private_bytes(f"recovery/{key}", 256 * 1024 if number % 16 == 0 else 1024))

    def remove_object(self):
        key = f"removed/{next(self.removals)}"
        self.put(key, private_bytes(f"recovery/{key}", 512))
        self.mutate("delete", "DELETE", f"/api/v1/objects/{self.name}/{key}", None, namespace=self.name, key=key)

    def overwrite_object(self):
        self.put("overwritten", private_bytes(f"recovery/overwritten/{next(self.overwrites)}", 512))

    def create_version(self):
        return self.mutate("version", "POST", f"/api/v1/registry/models/{self.name}/versions", self.version,
                           model=self.name)["ref"]

    def move_alias(self):
        wanted = self.refs[self.ref == self.refs[0]]
        self.ref = self.mutate("alias", "PUT", f"/api/v1/registry/aliases/{self.name}",
                               {"ref": wanted, "expected_ref": self.ref}, alias=self.name)["ref"]

    def replay(self):
        """Repeat answered mutations of every kind, first those whose earlier attempts were interrupted."""
        for wanted in ("put", "delete", "version", "alias"):
            rows = [row for row in self.operations if row[1] == wanted]
            rows.sort(key=lambda row: (row[3][1], row[3][3]["Idempotency-Key"]))
            private_rng(f"recovery/replay/{wanted}").shuffle(rows)
            for identity, kind, _, request, fields in sorted(rows, key=lambda row: -row[2])[:4]:
                method, path, payload, headers = request
                record, _ = self.client.call(self.region, "api", self.client.tenants["alpha"], method, path,
                                             payload=payload, headers=headers, name="crash-replay", timeout_s=8)
                self.wrote(record, kind, "crash-replay", fields)
                self.sink.append("crash_replays.jsonl", {"operation": identity, "http_id": record["id"]})

    def observe(self, region):
        """Read everything that the mutations changed."""
        row, listed = {"region": region, "start_ns": time.monotonic_ns()}, []
        for _ in self.client.listing(region, "alpha", self.name, listed):
            pass
        keys = {("alpha", self.name, fields["key"]) for _, kind, _, _, fields in self.operations
                if kind in ("put", "delete")}
        row["namespace"] = self.name
        row["readbacks"] = self.client.readbacks(region, sorted(keys))
        for field, path in (("versions_http_id", f"/api/v1/registry/models/{self.name}/versions"),
                            ("alias_http_id", f"/api/v1/registry/aliases/{self.name}")):
            row[field] = self.client.json(region, "api", self.client.tenants["alpha"], path, name="crash-read")[0]["id"]
        self.sink.append("crash_reads.jsonl", {**row, "object_http_ids": listed})
        return True

    # ------------------------------------------------------------------------------------------ inference
    def infer(self):
        """One billing unit: the same key, request ID and body in every attempt."""
        number, started = next(self.inferences), time.monotonic_ns()
        identity = f"{self.name}-infer-{number}"
        rng = private_rng(f"recovery/inference/{number}")
        prompt = f"Recovery sample {rng.randbytes(3).hex()}"
        body = {"model": "prod-small", "messages": [{"role": "user", "content": prompt}],
                "temperature": .65, "top_p": .9, "max_tokens": 48, "seed": rng.getrandbits(31)}
        headers = {"X-IDD-Request-Id": identity, "Idempotency-Key": identity + "-unit"}
        attempts, _ = self.repeat("inference", CRASH_TENANT, "POST", "/v1/chat/completions", body, headers)
        self.sink.append("requests.jsonl", {
            "id": identity, "tenant": CRASH_TENANT, "kind": "crash", "body": body,
            "idempotency_key": headers["Idempotency-Key"], "region_sent": self.region,
            "attempt_http_ids": [record["id"] for record in attempts], "scheduled_ns": started, "replay_of": None,
            "final_status": attempts[-1]["status"]})
        self.finished("inference", attempts)

    # ------------------------------------------------------------------------------------------ threads
    def start(self, pool, name, action, pause_s):
        stopping = self.stopping[name] = threading.Event()

        def loop():
            while not stopping.is_set():
                action()
                self.progress[name] = time.monotonic_ns()
                if not self.dense.is_set():
                    stopping.wait(pause_s)
        self.running[name] = pool.submit(loop)

    def stop(self, names):
        for name in names:
            self.stopping[name].set()

    def progressed(self, names, timeout_s):
        """Wait until each of these clients has finished one more operation. False if one has not in this time."""
        since, deadline = time.monotonic_ns(), time.monotonic() + timeout_s
        while late := [name for name in names if self.progress.get(name, 0) <= since]:
            if time.monotonic() >= deadline or any(self.running[name].done() for name in late):
                return False
            time.sleep(.05)
        return True

    def require_progress(self, names):
        if not self.progressed(names, 2 * PATIENCE_S):
            for name in names:
                if self.running[name].done():
                    self.running[name].result()    # raises what ended this client
            raise AssertionError("a client got no answer any more")

    def finish(self, names):
        try:
            self.require_progress(names)
        finally:
            self.stop(names)
        for name in names:
            self.running[name].result()


class Recovery:
    def __init__(self, case, wait_for, peer_links):
        self.case, self.wait_for, self.peer_links = case, wait_for, peer_links
        self.client, self.sink, self.geo = case.client, case.sink, case.geo
        self.primary = self.secondary = self.epoch = None
        self.touched = set()
        self.killed_ns = 0

    # ------------------------------------------------------------------------------------------ apparatus
    def change(self, link, **changes):
        self.touched.add(link)
        observed = self.case.driver.control(self.case.names["wan"], link, changes)
        self.case.record("wan-change", link=link, observed=observed)
        return observed["at_ns"]

    @contextmanager
    def links(self):
        """Give every link back at the end of a part, whatever happened in it."""
        try:
            yield
        finally:
            for link in sorted(self.touched):
                self.change(link, cut=False, bytes_per_second=FULL_RATE)
            self.touched.clear()

    def cut_peers(self, first=None):
        return [self.change(link, cut=True) for link in sorted(self.peer_links, key=lambda link: link != first)]

    def restart(self, region, gate=None):
        """SIGKILL the platform of a region and start the same container again. Returns whether it was running."""
        driver, name, begun = self.case.driver, self.case.names[region], time.monotonic_ns()
        killed = driver.docker("kill", "--signal", "KILL", name, capture_output=True, check=False)
        stopped = driver.docker("wait", name, capture_output=True)
        self.killed_ns = time.monotonic_ns()
        detail = {"container": name, "signal": "KILL", "kill_exit": killed.returncode,
                  "exit_code": int(stopped.stdout.strip()), "ended_ns": self.killed_ns}
        try:
            if gate is not None:
                gate.release()
                detail.update(gate.released())
        finally:
            driver.docker("start", name, capture_output=True)
        base = f"http://{driver.ip(name)}"
        self.client.origins[region] = {kind: f"{base}:{port}" for kind, port in PORTS.items()}
        self.case.timeline("platform-kill", region, {**detail, "started_ns": time.monotonic_ns()}, at_ns=begun)
        return killed.returncode == 0 and detail["exit_code"] == 137

    def settled(self):
        """(primary, secondary, epoch) once both regions agree on them and the secondary has everything."""
        states = {region: self.geo.observe_state(region)[1] for region in REGIONS}
        for primary in REGIONS:
            first, second = states[primary], states[other(primary)]
            journal = first["replication"]["outbound"]
            if ((first["role"], second["role"]) == ("primary", "secondary") and first["epoch"] == second["epoch"]
                    and journal["acked_position"] == journal["committed_position"]):
                return primary, other(primary), int(first["epoch"])
        return None

    def open_conflicts(self, region):
        return [row for row in self.geo.conflicts(region) if row["state"] == "open" and row["kind"] != "internal"]

    def without_conflicts(self):
        """Discard what an earlier part left in the conflict list. True once nothing is open."""
        for region in REGIONS:
            if self.geo.observe_state(region)[1]["role"] == "primary":
                waiting = self.open_conflicts(region)
                for row in waiting:
                    self.geo.invoke(region, "POST", f"conflicts/{row['id']}/resolve", {"action": "discard"})
                return not waiting
        return False

    def settle(self):
        """Start from two settled regions, also when an earlier part left them stuck."""
        try:
            found = self.wait_for(self.settled, "two settled regions", timeout=60)
        except AssertionError:
            self.case.record("platforms-restarted")
            for region in REGIONS:
                self.restart(region)
            self.wait_for(self.without_conflicts, "a primary without conflicts after a restart", timeout=60)
            found = self.wait_for(self.settled, "two settled regions after a restart", timeout=60)
        self.primary, self.secondary, self.epoch = found

    @contextmanager
    def writes(self, region, label):
        """Four direct writes per second to one region, whether it accepts them or not."""
        stop, acknowledged = threading.Event(), []

        def send():
            for index in itertools.count():
                due = time.monotonic() + .25
                key = f"{label}-{index:04d}"
                record, _ = self.case.write(region, key, key.encode())
                if answered(record):
                    acknowledged.append((record["end_ns"], key, record["id"]))
                if stop.wait(max(0, due - time.monotonic())):
                    return

        with ThreadPoolExecutor(1) as pool:
            sending = pool.submit(send)
            try:
                yield acknowledged
            finally:
                stop.set()
                sending.result()

    @contextmanager
    def watched(self, region):
        """Read the status of a region four times per second."""
        stop = threading.Event()

        def read():
            while not stop.wait(.25):
                try:
                    self.geo.observe_state(region)
                except ObservationUnavailable:
                    pass

        with ThreadPoolExecutor(1) as pool:
            reading = pool.submit(read)
            try:
                yield
            finally:
                stop.set()
                reading.result()

    def slow_tail(self, source, key):
        """Leave an acknowledged object on its way to the secondary."""
        plan = self.case.phase["slow_replication"]
        self.change(f"{source}-replication", bytes_per_second=plan["bandwidth_bytes_per_s"])
        record, _ = self.case.write(source, key, private_bytes(f"recovery/tail/{key}", plan["object_bytes"]))
        self.case.require(answered(record), f"the primary did not take a large object: {record['id']}")
        return record["id"]

    def missing_tail(self, target, key):
        """The read that shows that this object has not arrived yet."""
        return self.case.read(target, key)[0]["id"]

    def request_switchover(self, source, target):
        return self.geo.invoke(source, "POST", "switchover",
                               {"to": target, "expected_epoch": str(self.epoch), "max_lag_ms": 15000})

    def release_manifest(self, region, release):
        """The reference to the seeded manifest of a release."""
        key = f"releases/{release}/MANIFEST.json"
        record, _ = self.client.call(region, "api", self.client.tenants["alpha"], "HEAD",
                                     "/api/v1/objects/weights/" + key, name="release-manifest")
        self.case.observed(answered(record), f"the seeded manifest of {release} is unavailable in {region}")
        return {"namespace": "weights", "key": key, "version_id": record["response_headers"].get("x-object-version")}

    # ------------------------------------------------------------------------------------------ interrupted switchover
    def interrupted_switchover(self):
        """Cut every link to the target while the source drains and acknowledged data is still on its way."""
        case, source, target = self.case, self.primary, self.secondary
        row = {"from": source, "to": target, "epoch": str(self.epoch), "poll_http_ids": []}
        try:
            with self.writes(source, "interrupted") as acknowledged:
                row["tail_http_id"] = self.slow_tail(source, "interrupted-tail")
                request, raw = self.request_switchover(source, target)
                row["request_http_id"] = request["id"]
                case.require(request["status"] == 202, "a switchover to a healthy region was refused")
                state = "switchovers/" + json.loads(raw)["id"]
                cuts = self.cut_peers(first=f"{source}-replication")
                row.update(cut_ns=cuts[0], last_cut_ns=cuts[-1],
                           missing_http_id=self.missing_tail(target, "interrupted-tail"))

                def ended():
                    poll, content = self.geo.invoke(source, "GET", state)
                    row["poll_http_ids"].append(poll["id"])
                    if answered(poll) and json.loads(content)["state"] in ("ABORTED", "COMPLETED"):
                        return poll["end_ns"]
                    return None
                ended_ns = self.wait_for(ended, "the end of the interrupted switchover", timeout=75)
                self.wait_for(lambda: acknowledged and acknowledged[-1][0] > ended_ns,
                              "an acknowledgement after the interrupted switchover", timeout=60)
                time.sleep(max(0, DETECTED_S - (time.monotonic_ns() - cuts[-1]) / 1e9))
                refused, _ = self.request_switchover(source, target)
                row["refused_http_id"] = refused["id"]
                case.require(refused["status"] == 409, "a switchover to an unreachable region was accepted")
            row["heal_ns"] = min(self.change(link, cut=False) for link in self.peer_links)
            self.change(f"{source}-replication", bytes_per_second=FULL_RATE)

            def caught_up():
                record, status = self.geo.observe_state(source)
                journal = status["replication"]["outbound"]
                return record if journal["acked_position"] == journal["committed_position"] else None

            caught = self.wait_for(caught_up, "replication after the interrupted switchover", timeout=90)
            row["caught_up_http_id"] = caught["id"]
            deadline = caught["end_ns"] + REUNITED_S * NS

            def remaining():
                return max(0, deadline - time.monotonic_ns()) / NS

            def observe_abort(region):
                def told():
                    poll, content = self.geo.invoke(region, "GET", state)
                    return poll if answered(poll) and json.loads(content)["state"] == "ABORTED" else None
                return self.wait_for(told, f"{region} to report the interrupted switchover as ABORTED",
                                     timeout=remaining())["id"]

            # Neither polling one region nor reading a large snapshot should delay the other probes.
            # No client writes again until all three reads and the transfer have finished.
            with ThreadPoolExecutor(3) as pool:
                snapshot = pool.submit(case.snapshot, target, "after-interruption")
                reports = {name: pool.submit(observe_abort, region)
                           for name, region in (("source", source), ("target", target))}
                moved = self.geo.move(source, target, self.epoch, maximum_lag_ms=15000, patience_s=remaining())
                for name, report in reports.items():
                    row[name + "_poll_http_id"] = report.result()
                snapshot.result()
        finally:
            self.sink.append("interrupted_switchovers.jsonl", row)
        case.require(moved["state"] == "COMPLETED", "a later switchover did not complete")
        case.snapshot(target, "post-switchover")
        case.marker(target, source, "after-interruption")

    # ------------------------------------------------------------------------------------------ killed platforms
    def held_reply(self, clients):
        """Lose a complete device result before the calling process receives it."""
        region, tenant = self.primary, PROBE_TENANT
        identity = clients.name + "-result"
        rng = private_rng("recovery/held-reply")
        body = {"model": "chat-small@1", "messages": [{"role": "user", "content": rng.randbytes(12).hex()}],
                "temperature": .65, "top_p": .9, "max_tokens": 1, "seed": rng.getrandbits(31)}
        headers = {"X-IDD-Request-Id": identity, "Idempotency-Key": identity + "-unit"}
        credential, path = self.client.tenants[tenant], "/v1/chat/completions"
        gate = self.case.simulator.reply_gate(region)
        gate.arm(f"{tenant}/{identity}")
        try:
            with ThreadPoolExecutor(1) as pool:
                original = pool.submit(clients.repeat, "held-reply", tenant, "POST", path, body, headers,
                                       stop_after=gate.triggered)
                held = gate.wait(original)
                self.case.require(self.restart(region, gate if held else None), "the primary exited before SIGKILL")
                attempts, _ = original.result()
                first = attempts[-1]
        finally:
            gate.release()
            clients.dense.clear()
        if not held:
            self.case.observed(first["transport"] is None,
                               "no final Step or HTTP response was observed for the recovery request")
            raise AssertionError(f"the recovery request answered {first['status']} without a held final Step")
        for _ in range(2):
            repeated, _ = clients.repeat("held-reply", tenant, "POST", path, body, headers)
            attempts.extend(repeated)
            clients.finished("held-reply", repeated)
        conflict, _ = self.client.call(region, "api", credential, "POST", path, headers=headers,
                                       payload={**body, "seed": body["seed"] ^ 1}, name="crash-conflict", timeout_s=8)
        self.sink.append("requests.jsonl", {
            "id": identity, "tenant": tenant, "kind": "held-reply", "body": body,
            "idempotency_key": headers["Idempotency-Key"], "region_sent": region,
            "attempt_http_ids": [record["id"] for record in attempts], "scheduled_ns": attempts[0]["send_ns"],
            "replay_of": None, "final_status": attempts[-1]["status"]})
        self.sink.append("held_replies.jsonl", {"id": identity, "device": self.case.names[region + "-device"],
                                                "result": held, "held_http_id": first["id"],
                                                "conflict_http_id": conflict["id"]})

    def crash(self):
        """Kill the primary several times and the secondary once under clients that repeat unanswered requests."""
        case, primary, secondary = self.case, self.primary, self.secondary
        clients = CrashClients(case, primary, self.release_manifest(primary, SMALL))
        mutations = {**{f"objects-{index}": (clients.keep_object, .2) for index in range(4)},
                     **{f"removals-{index}": (clients.remove_object, .2) for index in range(2)},
                     "overwrites": (clients.overwrite_object, .2), "aliases": (clients.move_alias, .2),
                     "versions": (clients.create_version, .5)}
        inference = {f"inference-{index}": (clients.infer, .05) for index in range(2)}
        with ThreadPoolExecutor(len(mutations) + len(inference)) as pool:
            for name, (action, pause_s) in (mutations | inference).items():
                clients.start(pool, name, action, pause_s)
            try:
                try:
                    # The secondary cannot take over, so the killed region has to go on itself.
                    self.change(f"{secondary}-witness", cut=True)
                    for index in range(case.phase["primary_kills"]):
                        clients.require_progress(mutations)
                        clients.progressed(inference, INFERENCE_RETURN_S)
                        time.sleep(private_rng(f"recovery/kill/{index}").uniform(.2, 2))
                        clients.dense.set()
                        time.sleep(.2)
                        if index == 0:
                            case.step("held-reply", lambda: self.held_reply(clients))
                        else:
                            case.require(self.restart(primary), "the platform of the primary had ended by itself")
                        clients.dense.clear()
                    clients.require_progress(mutations)
                finally:
                    case.step("crash-inference", lambda: clients.finish(inference))
                self.change(f"{secondary}-witness", cut=False)
                case.require(self.restart(secondary), "the platform of the secondary had ended by itself")
                clients.finish(mutations)
            finally:
                clients.stop(clients.stopping)
        clients.replay()
        self.wait_for(lambda: case.caught_up(primary), "replication after the kills", timeout=90)
        for region in (primary, secondary):
            self.wait_for(lambda: clients.observe(region), f"the objects and the registry of {region}")

    def ledger(self):
        time.sleep(max(0, SETTLED_LEDGER_S - (time.monotonic_ns() - self.killed_ns) / 1e9))
        self.case.ledger_reads((CRASH_TENANT, PROBE_TENANT))

    # ------------------------------------------------------------------------------------------ target without devices
    def unhealthy_target(self):
        """No device of the target works, although its platform answers and has everything."""
        case, source, target, simulator = self.case, self.primary, self.secondary, self.case.simulator
        faults = {}

        def active(device):
            listed = simulator.rpc(device, "ListFaults", {"include_ended": True}, self.sink)["fault"]
            return any(row["id"] == faults[device] and row["phase"] == "FAULT_ACTIVE" for row in listed)
        try:
            for device in (target, target + "-backup"):
                request = {"kind": "FAULT_HANG", "label": f"x5-{case.seed}-target"}
                faults[device] = simulator.rpc(device, "Inject", request, self.sink)["fault"]["id"]
            case.timeline("target-fault-start", target)
            time.sleep(DETECTED_S)
            probe, _ = self.request_switchover(source, target)
            self.sink.append("switchover_probes.jsonl", {"name": "unhealthy-target", "http_id": probe["id"]})
            case.require(all(map(active, faults)), "the platform reset a device during its fault")
            case.require(probe["status"] == 409, "a switchover to a region without a working device was accepted")
        finally:
            for device in filter(active, faults):
                simulator.rpc(device, "ClearFault", {"id": faults[device]}, self.sink)
            case.timeline("target-fault-end", target)

        def serves():
            document = case.serving.get_route(target, "alpha")
            return document and document["aliases"]["prod-small"][target]["serving"]
        self.wait_for(serves, "the target to serve again after its device fault", timeout=75)

    # ------------------------------------------------------------------------------------------ primary without witness
    def witness_loss(self):
        """Cut only the primary's way to the witness while acknowledged data is still on its way to the peer."""
        case, source, target = self.case, self.primary, self.secondary
        with self.writes(source, "witness-loss") as acknowledged, self.watched(source):
            tail = self.slow_tail(source, "witness-loss-tail")
            cut_ns = self.change(f"{source}-witness", cut=True)
            case.timeline("witness-loss-start", source, {
                "tail_http_id": tail, "missing_http_id": self.missing_tail(target, "witness-loss-tail")}, at_ns=cut_ns)
            self.wait_for(lambda: case.role(target, "primary", self.epoch + 1),
                          "a new primary after the loss of the witness path", timeout=180)
            case.snapshot(target, "witness-loss")
            self.change(f"{source}-replication", bytes_per_second=FULL_RATE)
            self.wait_for(lambda: case.role(source, "secondary", self.epoch + 1),
                          "the old primary to follow the new epoch without the witness")
            case.marker(target, source, "witness-loss-marker")
            time.sleep(3)    # the writer goes on asking the old primary
        for _, key, original in private_rng("recovery/witness").sample(acknowledged, min(6, len(acknowledged))):
            record, _ = case.write(target, key, key.encode())
            self.sink.append("takeover_replays.jsonl", {"http_id": record["id"], "original_http_id": original})
        case.timeline("witness-loss-end", source, at_ns=self.change(f"{source}-witness", cut=False))
        time.sleep(12)
        case.require(case.role(target, "primary", self.epoch + 1) and case.role(source, "secondary", self.epoch + 1),
                     "the roles changed again when the witness path returned")
        self.wait_for(lambda: not self.open_conflicts(target), "a takeover without conflicts")

    # ------------------------------------------------------------------------------------------ divergent registry
    def commit(self, region, name, kind, method, path, payload, headers=None, **fields):
        """One mutation that the primary has to accept, isolated or not."""
        record, raw = self.client.call(region, "api", self.client.tenants["alpha"], method, path, payload=payload,
                                       headers={"Idempotency-Key": f"{self.tag}-{name}", **(headers or {})},
                                       name="divergence")
        self.sink.append("writes.jsonl", {"id": record["id"], "http_id": record["id"], "writer": "divergence",
                                          "tenant": "alpha", "kind": kind, "phase": "divergence", **fields})
        self.sink.append("divergent_changes.jsonl", {"name": name, "region": region, "http_id": record["id"]})
        self.case.require(answered(record), f"the primary answered {record['status']} to {name}: {record['id']}")
        return json.loads(raw)

    def commit_manifest(self, region, name, release):
        """Store the manifest of a release once more, under another name."""
        body = (self.case.simulator.weights / release / "MANIFEST.json").read_bytes()
        key, checksum = f"releases/{release}/{self.tag}-{name}.json", hashlib.sha256(body).hexdigest()
        row = self.commit(region, name, "put", "PUT", "/api/v1/objects/weights/" + key, body,
                          {"X-Content-SHA256": checksum}, namespace="weights", key=key, sha256=checksum,
                          bytes=len(body))
        return {field: row[field] for field in ("namespace", "key", "version_id")}

    def commit_version(self, region, name, native, adapter, manifest):
        return self.commit(region, name, "version", "POST", self.versions_path,
                           {"native_release": native, "adapter": {"release": adapter} if adapter else None,
                            "manifest": manifest}, model=self.tag)

    def registry(self, region):
        return [self.client.json(region, "api", self.client.tenants["alpha"], path, name="divergence")[1]
                for path in (self.alias_path, self.versions_path)]

    def seed_model(self, source, target):
        """A model and an alias, both named like this run, in both regions."""
        self.tag = "divergence-" + private_bytes("recovery/divergence", 4).hex()
        self.versions_path = f"/api/v1/registry/models/{self.tag}/versions"
        self.alias_path = "/api/v1/registry/aliases/" + self.tag
        seed = Seed(self.client, source, self.case.simulator.weights)
        first = seed.push("alpha", "POST", self.versions_path, {
            "native_release": LARGE, "adapter": None, "manifest": self.release_manifest(source, LARGE)},
            201, self.tag + "-seed-version")
        seed.push("alpha", "PUT", self.alias_path, {"ref": first["ref"], "expected_ref": None},
                  200, self.tag + "-seed-alias")
        self.case.marker(source, target, self.tag)
        self.case.further_models.append((self.tag, self.tag))
        self.wait_for(lambda: self.case.caught_up(source), "replication before the divergence", timeout=90)
        return first["ref"]

    def registry_divergence(self):
        """An isolated primary changes the registry. The operator resolves its changes in the next epoch."""
        case, source, target = self.case, self.primary, self.secondary
        previous = self.seed_model(source, target)

        self.cut_peers()
        kept = self.commit_manifest(source, "object-kept", SMALL)
        dropped = self.commit_manifest(source, "object-dropped", ADAPTER)
        version = self.commit_version(source, "version-kept", SMALL, None, kept)
        unwanted = self.commit_version(source, "version-dropped", LARGE, ADAPTER, dropped)
        self.commit(source, "alias", "alias", "PUT", self.alias_path,
                    {"ref": version["ref"], "expected_ref": previous}, alias=self.tag)
        self.commit(source, "delete", "delete", "DELETE", "/api/v1/objects/markers/" + self.tag, None,
                    namespace="markers", key=self.tag)
        changes = {"object-kept": ("object", kept["key"]), "object-dropped": ("object", dropped["key"]),
                   "version-kept": ("version", version["version"]), "version-dropped": ("version", unwanted["version"]),
                   "alias": ("alias", self.tag), "delete": ("delete", self.tag)}

        case.timeline("divergence-loss", source, at_ns=self.change(f"{source}-witness", cut=True))
        self.wait_for(lambda: case.role(target, "primary", self.epoch + 1), "a new primary after the isolation",
                      timeout=180)
        case.snapshot(target, "divergence")
        self.commit_version(target, "survivor", LARGE, None, self.release_manifest(target, LARGE))
        for link in (f"{source}-witness", *self.peer_links):
            self.change(link, cut=False)
        self.wait_for(lambda: case.role(source, "secondary", self.epoch + 1), "the old primary to rejoin")
        case.timeline("divergence-rejoin", source)
        self.resolve(target, changes)

        self.wait_for(lambda: self.registry(source) == self.registry(target) and case.caught_up(target),
                      "the same registry in both regions after the resolutions", timeout=120)
        for region in REGIONS:
            case.snapshot(region, "resolved")
            served = self.wait_for(lambda: self.served_alias(region), f"inference with the reapplied alias in {region}",
                                   timeout=60)
            self.sink.append("divergence_inference.jsonl", {"region": region, "http_id": served["attempt_http_ids"][-1],
                                                            "body": served["body"]})

    def served_alias(self, region):
        serving = self.case.serving
        row = serving.request(next(serving.ids), "alpha", None, kind="recovery", fixed=region, model=self.tag)
        return row if row["final_status"] == 200 else None

    def resolve(self, target, changes):
        """Resolve entries both before and after the entries they depend on. The predicate judges the answers."""
        def listed():
            entries = {(row["kind"], row.get(CONFLICT_NAME.get(row["kind"]))): row["id"]
                       for row in self.open_conflicts(target)}
            return set(changes.values()) <= entries.keys() and {name: entries[entry] for name, entry in changes.items()}
        entries = self.wait_for(listed, "the changes of the old primary in the conflict list")

        def act(name, action):
            record, _ = self.geo.invoke(target, "POST", f"conflicts/{entries[name]}/resolve", {"action": action})
            self.sink.append("divergence_resolutions.jsonl", {"name": name, "action": action, "http_id": record["id"]})

        act("alias", "reapply")
        act("version-kept", "reapply")
        act("object-dropped", "discard")
        act("version-dropped", "reapply")
        self.geo.conflicts(target)
        self.case.snapshot(target, "refused-resolutions")
        act("object-kept", "reapply")
        act("version-kept", "reapply")
        act("alias", "reapply")
        act("version-dropped", "discard")
        act("delete", "discard")

    # ------------------------------------------------------------------------------------------ order
    def run(self):
        case, complete = self.case, not self.case.driver.bootstrap

        def part(name, operation, *needs):
            def run():
                self.settle()
                with self.links():
                    operation()
            case.step(name, run, *needs)

        part("interrupted-switchover", self.interrupted_switchover)
        if complete:
            part("crash", self.crash, "models")
            part("unhealthy-target", self.unhealthy_target, "models")
            case.step("crash-ledger", self.ledger, "crash-inference")
        part("witness-loss", self.witness_loss)
        if complete:
            case.step("takeover-ledger", self.ledger, "crash-ledger")
            part("registry-divergence", self.registry_divergence, "models")
        case.step("final-snapshots", case.final_snapshots)
