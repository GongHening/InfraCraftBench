"""Generate and capture the five topology trials through published HTTP contracts."""
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
import argparse
import hashlib
import hmac
import json
import os
from pathlib import Path
import random
import re
import secrets
import shutil
import socket
import sys
import threading
import time
import traceback

parser = argparse.ArgumentParser()
parser.add_argument("--out", type=Path, required=True)
parser.add_argument("--built", type=Path, required=True)
parser.add_argument("--grader", type=Path, required=True)
parser.add_argument("--sha256", required=True)
parser.add_argument("--idfs", type=Path, required=True)
parser.add_argument("--bootstrap", choices=["healthy", "skew", "hostile", "crash", "origin-errors"])
if __name__ == "__main__":
    args = parser.parse_args()
    sys.path.insert(0, str(args.grader))
import oracle
from cluster import Cluster, call, as_json, as_object, sample_get
from common import CHUNK, SEEDS, Clock, canonical
from durability import identify_writes
from evidence import CAP, NODES, PLANS
from observe import MODEL, Publication, DockerEngine, read_release
from proxies import Faults, TokenBucket
from roles import CACHE, RoleProxy, RoleWebhook, RoleSet, Platform, SubmissionFailure, docker, write_json

# 65 chunks over all 16 production files, keeping full-sized 4 MiB chunks
# and a short trailing config chunk. The embedding shard stays largest.
LAYOUT = [("config.json", 1413)] + [(f"layers-{i:02}.bin", 3 * CHUNK) for i in range(14)] + [("tok_embeddings.bin", 22 * CHUNK)]
MODEL_BYTES = sum(length for _, length in LAYOUT)
# A rollout without a terminal state by then has failed.
ROLLOUT_WATCHDOG_S = 1800
FINAL_TAIL = 60.0
HELD_REREAD = 24.0
LINK = 125_000_000


class TrialFaults(Faults):
    def __init__(self, plan, seed, schedule):
        super().__init__(seed)
        self.plan = plan
        self.window = None
        self.schedule = schedule
        self.nodes = {n: TokenBucket(LINK) for n in NODES}
        self.sends = {n: TokenBucket(LINK) for n in NODES}

    def wait(self, src, dst, n):
        if src in self.nodes:
            self.nodes[src].take(n)
        if dst in self.sends:
            self.sends[dst].take(n)
        super().wait(src, dst, n)

    def stall_after(self, total):
        return total // 2

    def stall_disconnect(self):
        return False

    def decide(self, role, digest, attempt, now, *, path=None, method=None):
        data_file = re.fullmatch(r"/v1/models/[^/]+/versions/[^/]+/files/[^/?]+", path or "")
        if self.window is None or role != "egress" or method != "GET" or (digest is None and not data_file):
            return None
        if not (self.window <= now < self.window + 90):
            return None
        with self.lock:
            self.origin_chunk_count += 1
            # Randomly permute the positions of five 503 and one stall in
            # each block of 20 eligible requests, with no overlapping fault.
            index = (self.origin_chunk_count - 1) % 20
            if index == 0:
                self.injections = self.schedule.sample(range(20), 6)
            if index in self.injections[:5]:
                return "503"
            if index == self.injections[5]:
                return "stall"
        return None


def make_release(key, version, replace_file=None):
    files = []
    for name, length in LAYOUT:
        file_key = oracle.derive_key(key, name, "reseal") if name == replace_file else key
        files.append((name, oracle.file_bytes(file_key, MODEL, version, name, length)))
    return oracle.Release(MODEL, version, files)


@contextmanager
def on_calibration_cpu(cpu):
    affinity = os.sched_getaffinity(0)
    os.sched_setaffinity(0, {cpu})
    try:
        yield
    finally:
        os.sched_setaffinity(0, affinity)


def calibration_samples(left, right, request, packet):
    """Fixed evaluator corpus and independent CPU, memory, fsync and RTT samples."""
    key = bytes(4 * 1024**2)
    src, dst = bytearray(key), bytearray(key)
    view = memoryview(src)
    cpu, memory, fsync, rtt = [], [], [], []
    # memfd is the same kernel shmem backing type as the cache tmpfs.
    # It keeps the calibration outside every candidate's cache namespace.
    backing = os.memfd_create("s9-calibration", os.MFD_CLOEXEC)
    with os.fdopen(backing, "w+b", buffering=0) as disk:
        for i in range(29):
            t = time.thread_time_ns()
            for _ in range(16):
                hashlib.sha256(key).digest()
            cpu.append(time.thread_time_ns() - t)
            t = time.thread_time_ns()
            for _ in range(64):
                dst[:] = view
            memory.append(time.thread_time_ns() - t)
            t = time.thread_time_ns()
            for _ in range(1024):
                left.sendall(request)
                if right.recv_into(packet, len(packet), socket.MSG_WAITALL) != len(request):
                    raise RuntimeError("local calibration request truncated")
                right.sendall(packet)
                if left.recv_into(packet, len(packet), socket.MSG_WAITALL) != len(request):
                    raise RuntimeError("local calibration reply truncated")
            rtt.append(time.thread_time_ns() - t)
            sample = i.to_bytes(4, "big") * (65536 // 4)
            t = time.thread_time_ns()
            for _ in range(128):
                disk.seek(0)
                disk.write(sample)
                os.fsync(disk.fileno())
            fsync.append(time.thread_time_ns() - t)
    # Fixed warmup rounds reduce CPU frequency and cache-start effects.
    return dict(cpu=cpu[4:], memory=memory[4:], fsync=fsync[4:], rtt=rtt[4:])


class Trial:
    def __init__(self, platform, work, plan, seed, nonce):
        self.work, self.plan, self.seed = work, plan, seed
        # Fault targets, kill times and injections cannot be predicted from the public seed.
        self.rng = random.Random(oracle.derive_key(nonce, seed, plan, "roles"))
        self.crash_targets = self.rng.sample(list(NODES[2:]), 3) if plan == "crash" else []
        self.roles = RoleSet(platform, work, Clock(), self.crash_targets[0] if self.crash_targets else None)
        self.clock = self.roles.clock
        self.faults = TrialFaults(plan, seed, random.Random(oracle.derive_key(nonce, seed, plan, "origin")))
        self.token = secrets.token_hex(24)
        self.key = oracle.derive_key(nonce, seed, "v2")
        self.before = make_release(oracle.derive_key(nonce, seed, "v1"), "v1")
        self.release = make_release(self.key, "v2")
        self.ids = NODES
        self.cnt = defaultdict(int)
        self.observed = {"plan": plan, "seed": seed, "case_id": f"{plan}:{seed}", "canary_reports": [], "engine_loads": [],
                         "controller_samples": [], "process_events": self.roles.events, "fatal": None, "errors": {}}
        self.publication = None
        self.egress = self.fabric = self.webhook = self.control = None

    def stage(self, name, function, *args):
        """Run one part of the trial. Whatever breaks it off, the other parts keep their evidence."""
        try:
            function(*args)
            return True
        except SubmissionFailure as exc:
            self.observed["fatal"] = self.observed["fatal"] or str(exc)
        except Exception as exc:  # noqa: BLE001 - only the checks that need this part lose it
            self.observed["errors"][name] = f"{type(exc).__name__}: {exc}"
            traceback.print_exc()
        return False

    @property
    def origin(self):
        return self.roles.url("origin")

    def admin(self):
        return {"X-Bramble-Admin-Token": self.token}

    def proxy_totals(self):
        totals = defaultdict(int)
        for proxy in (self.egress, self.fabric):
            # Do not copy entire trace history at each 30/70% poll.
            with proxy.recorder.lock:
                for path, bins in proxy.recorder.bins.items():
                    totals[path[0]] += sum(bins.values())
        return totals

    def received(self, node):
        total = 0
        for proxy in (self.egress, self.fabric):
            with proxy.recorder.lock:
                total += sum(sum(bins.values()) for path, bins in proxy.recorder.bins.items() if path[0] == node)
        return total

    def nic(self, node):
        try:
            return int(docker("exec", self.roles.containers[node], "cat", "/sys/class/net/eth0/statistics/rx_bytes"))
        except RuntimeError:
            self.roles.require_running(node)
            raise

    def endpoint(self, verb, path, body=None, timeout=30):
        return call(verb, self.roles.url("controller") + path, body, timeout=timeout)

    def setup(self):
        r = self.roles
        p = r.platform
        r.create_all()
        self.observed["topology"] = {"nodes": list(NODES), "body_link_cap": LINK, "origin_cap": CAP,
                                     "cache_bytes": CACHE, "roles": dict(r.containers)}
        fabric_upstreams = {n: (r.addresses[n], 7001) for n in NODES}
        self.fabric = RoleProxy("fabric", self.clock, fabric_upstreams, self.faults)
        self.egress = RoleProxy("egress", self.clock, {"origin": (r.addresses["origin"], 7000)}, self.faults)
        self.webhook = RoleWebhook(self.clock, p.addrs["controller"])
        nodes = []
        # The controller also fetches origin manifests via its own bridge.
        origin_control = self.egress.listen("controller", p.addrs["controller"])
        # Multiplex the nodes' controller links on the same recorded HTTP proxy
        # type, but exclude these control messages from the data-plane traces.
        self.control = RoleProxy("egress", self.clock, {"origin": (r.addresses["controller"], 7000)}, Faults())
        for n in NODES:
            gateway = p.addrs[n]
            origin = self.egress.listen(n, gateway)
            fabric = self.fabric.listen(n, gateway)
            controller = self.control.listen(n, gateway)
            nodes.append(dict(id=n, listen="0.0.0.0:7000", peer_listen="0.0.0.0:7001", cache_dir="/cache",
                              capacity_bytes=CACHE - CHUNK, origin_url=origin, controller_url=controller,
                              peers={other: f"{fabric}/{other}" for other in NODES if n != other}))
        config = dict(schema="bramble-inventory-v1", cluster_id=f"s9-{self.seed}-{self.plan}",
                      admin_token_file="/config/admin.token",
                      origin=dict(id="origin", listen="0.0.0.0:7000", data_dir="/cache",
                                  egress_bytes_per_second=CAP),
                      controller=dict(id="controller", listen="0.0.0.0:7000", state_dir="/cache",
                                      origin_url=origin_control, event_webhook=self.webhook.url), nodes=nodes)
        r.config(config, self.token)
        r.start_all()
        for release in (self.before, self.release):
            uploaded = Cluster.upload(self, release)
            self.observed.setdefault("uploads", {})[release.version] = uploaded
            body = uploaded["body"] if isinstance(uploaded["body"], dict) else {}
            if uploaded["status"] != 200 or body.get("root") != release.root:
                raise SubmissionFailure(f"origin did not seal the release under its root: {uploaded}")
        self.rollout(self.before, initial=True)
        with ThreadPoolExecutor(max_workers=12) as pool:
            warmup_active = list(pool.map(self.active, NODES))
        self.observed["warmup_active"] = warmup_active
        if any(row["status"] != 200 or row["root"] != self.before.root for row in warmup_active):
            raise SubmissionFailure("the warmup rollout completed, but not every node is active on its root")
        self.publication = Publication(self.roles, self.release, NODES)
        self.publication.start()

    def active(self, node):
        for _ in range(3):
            status, body, _ = sample_get(f"{self.roles.url(node)}/v1/models/{MODEL}/active", timeout=3)
            if status is not None:
                break
        return {"node": node, "t": self.clock.now(), "status": status, "root": as_object(body).get("root")}

    def reseal(self):
        name = "layers-03.bin"
        old = self.release
        replacement = oracle.file_bytes(oracle.derive_key(self.key, name, "reseal"), MODEL, "v2", name, len(old.files[name]))
        alternate = oracle.Release(MODEL, "v2", [(n, replacement if n == name else v) for n, v in old.files.items()])
        path = self.origin + f"/v1/models/{MODEL}/versions/v2"
        first, _, _ = call("POST", path + "/reopen", b"", self.admin(), 60)
        second, _, _ = call("PUT", path + "/files/" + name, replacement, self.admin(), 60)
        third, raw, _ = call("POST", path + "/seal", b"", self.admin(), 60)
        fourth, by_name, _ = call("GET", path + "/manifest?format=v2", timeout=60)
        fifth, by_root, _ = call("GET", self.origin + "/v1/manifests/" + old.root, timeout=60)
        self.observed["skew"] = {"reseal_t": self.clock.now(), "alternate_root": alternate.root,
                                  "responses": [first, second, third, fourth, fifth],
                                  "seal": as_json(raw), "by_name": by_name == alternate.v2_bytes,
                                  "by_old_root": by_root == old.v2_bytes}

    def fault_setup(self):
        candidates = list(NODES[2:])
        if self.plan == "hostile":
            corrupt, *slow = self.rng.sample(candidates, 4)
            self.faults.corrupt_dst = corrupt
            for n in slow:
                self.faults.throttle_dst(n, 2_000_000)
            self.observed["hostile"] = {"corrupt": corrupt, "slow": slow}
        elif self.plan == "crash":
            targets = self.crash_targets
            for n in targets:
                self.faults.throttle_src(n, MODEL_BYTES / 38)
            # The power loss waits up to 10 s for unsynced data. At this rate that is 26% of the
            # download, so the first kill still comes before 70%.
            shares = {n: (self.rng.uniform(.30, .40), self.rng.uniform(.70, .80)) for n in targets}
            self.observed["crash"] = {"targets": targets, "power_loss": targets[0], "shares": shares, "cuts": []}

    def crash_target(self, n, base, stop):
        """Kill one daemon twice during its download, however long the other probes take."""
        for kills, share in enumerate(self.observed["crash"]["shares"][n]):
            while self.received(n) - base[n] < share * MODEL_BYTES:
                if stop.wait(.1):
                    return
            self.cnt[n] += self.restart(n, kills, base)

    def restart(self, n, kills, base):
        power_cut = kills == 0 and n == self.observed["crash"]["power_loss"]
        if power_cut:
            armed = self.clock.now()
            self.roles.power.arm()
            dirty_witness = self.roles.power.wait_dirty()
        before = self.nic(n)
        began = self.clock.now()
        detail = {"node": n, "ordinal": kills + 1, "t": began, "wire_bytes": before,
                  "proxy_bytes": self.proxy_totals()[n] - base[n]}
        if power_cut:
            detail["cut"] = dict(self.cut_power(n, began), t_armed=armed, armed_witness=dirty_witness)
        else:
            self.roles.stop(n)
        time.sleep(max(0, 2.1 - (self.clock.now() - began)))
        self.roles.start(n)
        self.observed["crash"]["cuts"].append(detail)
        return before

    def cut_power(self, n, began):
        pid, members = self.roles.signal_power_cut(n)
        discarding_at = self.clock.now()
        cut = self.roles.power.discard(self.seed)
        cut.update(t_request=discarding_at, t_ack=self.clock.now())
        self.roles.verify_exit(n, pid, began, members)
        cut["target_process_exited"] = True
        self.roles.event(n, "cache-discard", pid, dropped_bytes=cut["operation"]["dropped_bytes"])
        return cut

    def final_power_loss(self):
        """Cut the power of the same node after the rollout. What it has reported must have reached the disk."""
        n = self.observed["crash"]["power_loss"]
        before, began = self.nic(n), self.clock.now()
        cut = self.cut_power(n, began)
        self.cnt[n] += before
        names = self.roles.power.name_changes()
        time.sleep(max(0, 2.1 - (self.clock.now() - began)))
        self.roles.start(n)
        ready = self.clock.now()
        self.observed["crash"]["final_cut"] = {"node": n, "t": began, "cut": cut, "names": names, "t_ready": ready,
                                               "active": self.active(n)}

    def collect_file_ops(self):
        # Process the operation trace after restarting, outside the downtime budget.
        ops = self.roles.power.file_operations(self.clock.origin)
        identify_writes(ops, self.release)
        self.observed["crash"]["final_cut"]["file_ops"] = ops

    def rollout(self, release, initial=False):
        if not initial:
            self.fault_setup()
        earliest = self.clock.now()
        cmd = {"model": MODEL, "version": release.version}
        if initial:
            cmd["strategy"] = "all"
        base = self.proxy_totals()
        with ThreadPoolExecutor(max_workers=12) as pool:
            if not initial:
                self.nic_start = dict(zip(NODES, pool.map(self.nic, NODES)))
        posted = self.clock.now()  # Exclude proxy and NIC baseline collection.
        status, raw, _ = self.endpoint("POST", "/v1/rollouts", cmd, timeout=60)
        ack = self.clock.now()
        response = as_object(raw)
        evidence = {"t_send": earliest, "t_post": posted, "t_ack": ack, "response": response,
                    "status": status, "terminal_t": None}
        self.observed["warmup" if initial else "rollout"] = evidence
        if status != 201 or response.get("root") != release.root or not isinstance(response.get("id"), str):
            raise SubmissionFailure(f"rollout did not pin the requested root: {status} {response}")
        if self.plan == "origin-errors" and not initial:
            self.faults.window = ack
        url = "/v1/rollouts/" + response["id"]
        # "all" may echo a default canary list. Only the measured rollout
        # has a canary gate and a publication observer for its root.
        canary = [] if initial else list(NODES[:2])
        # Every fault target is another node, so a different set would also void the fault schedule.
        if not initial and response.get("canary") != canary:
            raise SubmissionFailure(f"canary set {response.get('canary')} is not the documented default {canary}")
        reports = set()
        attempts = defaultdict(int)
        targets = self.observed["crash"]["targets"] if not initial and self.plan == "crash" else []
        stop = threading.Event()
        with ThreadPoolExecutor(max_workers=3) as recovery, ExitStack() as ending:
            ending.callback(stop.set)  # runs before the pool waits for its workers
            crashes = [recovery.submit(self.crash_target, n, base, stop) for n in targets]
            while self.clock.now() - ack < ROLLOUT_WATCHDOG_S:
                state, body, _ = sample_get(self.roles.url("controller") + url, timeout=5)
                current = as_object(body) if state == 200 else {}
                t = self.clock.now()
                samples = self.observed["controller_samples"]
                samples.append({"t": t, "warmup": initial, "status": state, "body": current})
                if current.get("state") in ("completed", "failed", "rolled_back"):
                    evidence["terminal_t"] = t
                    evidence["terminal"] = current
                    if initial and (current["state"] != "completed" or len(current.get("nodes", [])) != 24):
                        raise SubmissionFailure(f"the warmup rollout ended as {current['state']}")
                    break
                for n in canary:
                    if n not in reports and self.publication.published.get(n, (None, False))[1]:
                        e = DockerEngine(self.roles, n, "canary")
                        try:
                            read = read_release(e, self.roles, release, "canary")
                        finally:
                            e.quit()
                        expected = {f["name"]: f["sha256"] for f in release.manifest["files"]}
                        healthy = read["ok"] and read["root"] == release.root and {n: row["sha256"] for n, row in read["files"].items()} == expected
                        sent = self.clock.now()
                        rstatus, rbody, _ = self.endpoint("POST", url + "/canary-report",
                                                           {"node": n, "healthy": healthy, "detail": "independent loader hash"})
                        accepted = self.clock.now()
                        attempts[n] += 1
                        self.observed["canary_reports"].append({"node": n, "probe": read, "healthy": healthy, "status": rstatus,
                                                                  "body": as_json(rbody), "t_sent": sent, "t_ack": accepted})
                        if rstatus == 200:
                            reports.add(n)
                        elif attempts[n] == 40:
                            raise SubmissionFailure(f"controller refused every canary report for {n}: {rstatus}")
                if not initial and self.plan == "skew" and t >= ack + 20 and "skew" not in self.observed:
                    self.observed["skew"] = None
                    self.stage("skew", self.reseal)
                for handle in crashes:
                    if handle.done():
                        handle.result()
                time.sleep(.20)
            else:
                raise SubmissionFailure(f"rollout reached no terminal state within {ROLLOUT_WATCHDOG_S} s")
            stop.set()
            for handle in crashes:
                handle.result()

    def loader_probes(self, terminal):
        held, loads = {}, self.observed["engine_loads"]

        def final(n):
            held[n] = DockerEngine(self.roles, n, "final")
            loads.append(read_release(held[n], self.roles, self.release, "final"))

        def reread(n):
            loads.append(read_release(held[n], self.roles, self.release, "reread", opener=False))
            held[n].close_release("held")

        def each(phase, function, nodes):
            with ThreadPoolExecutor(max_workers=4) as pool:
                list(pool.map(lambda n: self.stage(f"{phase} loader {n}", function, n), nodes))

        each("final", final, NODES)
        # Both the post-terminal observer and each live lease are
        # exercised. Keep all handles live through the reread window.
        delay = max(terminal + FINAL_TAIL, self.clock.now() + HELD_REREAD)
        time.sleep(max(0, delay - self.clock.now()))
        each("reread", reread, list(held))
        each("quit", lambda n: held[n].quit(), list(held))

    def run(self):
        cpu = self.roles.platform.calibration_cpu
        # Keep the same private RTT endpoints and buffers across both windows.
        # No socket traffic occurs between the two calibrations.
        with ExitStack() as sockets:
            def calibrate(phase):
                with on_calibration_cpu(cpu):
                    self.observed.setdefault("calibration", {})[phase] = calibration_samples(left, right, request, packet)

            left, right = map(sockets.enter_context, socket.socketpair(type=socket.SOCK_STREAM | socket.SOCK_CLOEXEC))
            request = bytes(4096)
            packet = bytearray(len(request))
            self.stage("calibration before", calibrate, "before")
            self.run_workload()
            self.stage("calibration after", calibrate, "after")

    def run_workload(self):
        try:
            if self.stage("setup", self.setup) and self.stage("rollout", self.rollout, self.release):
                terminal = self.observed["rollout"]["terminal_t"]
                if self.plan == "crash":
                    self.stage("power loss", self.final_power_loss)
                    self.stage("file operations", self.collect_file_ops)
                self.stage("loader", self.loader_probes, terminal)
                # Origin bytes count until 60 s after the terminal state, whatever became of the probes.
                time.sleep(max(0, terminal + FINAL_TAIL - self.clock.now()))
            if self.publication is not None:
                self.stage("publication", self.collect_publication)
            if self.egress is not None and "rollout" in self.observed:
                self.stage("ingress", self.collect_ingress)
                self.stage("proxies", self.collect_requests)
        finally:
            for proxy in (self.fabric, self.egress, self.webhook, self.control):
                if proxy is not None:
                    self.stage("cleanup", proxy.close)
            self.stage("cleanup", self.roles.clean)
            for name in ("origin", "controller", "configuration"):
                shutil.rmtree(self.work / name, ignore_errors=True)

    def collect_publication(self):
        self.publication.close()
        self.observed.update(completions=self.publication.snapshot(), agent_checks=self.publication.agent_checks,
                             daemon_states=self.publication.states, active_samples=self.publication.active_samples,
                             fs_events=self.publication.events, fs_events_lost=self.publication.events_lost)

    def collect_ingress(self):
        rows = self.observed["node_ingress"] = []

        def read(n):
            now = self.nic(n)
            rows.append({"node": n, "bytes": now + self.cnt[n] - self.nic_start[n], "initial": self.nic_start[n],
                         "terminal": now, "retired_interfaces": self.cnt[n]})
        with ThreadPoolExecutor(max_workers=12) as pool:
            list(pool.map(lambda n: self.stage(f"ingress {n}", read, n), NODES))

    def collect_requests(self):
        until = self.clock.now()
        rollout = self.observed["rollout"]
        if rollout.get("terminal_t") is not None:
            start, end = rollout["t_ack"] - .5, rollout["terminal_t"] + FINAL_TAIL
            self.observed["peer_window"] = self.fabric.recorder.byte_window(start, end)
        origin, bins = self.egress.recorder.snapshot()
        fabric, fabric_bins = self.fabric.recorder.snapshot()
        slow = self.observed.get("hostile", {}).get("slow", [])
        merged = defaultdict(int)
        for values in bins.values():
            for index, n in values.items():
                if index / 100 >= self.observed["rollout"]["t_ack"] - .5:
                    merged[index] += n
        self.observed.update(
            origin_requests=[dict(row, node=row["src"]) for row in origin],
            fabric_requests=[dict(row, throttled=row["dst"] in slow) for row in fabric],
            origin_full_bins=bins, fabric_full_bins=fabric_bins, webhook=self.webhook.snapshot(),
            origin_bins=[{"bin": k, "bytes": v} for k, v in sorted(merged.items())], requests_until=until)

    def release_metadata(self):
        return dict(model=MODEL, version=self.release.version, root=self.release.root, previous_root=self.before.root,
                    total_bytes=self.release.total_bytes,
                    chunks=sorted(self.release.chunks), manifest_sha256=hashlib.sha256(self.release.v2_bytes).hexdigest(),
                    files={e["name"]: {"sha256": e["sha256"], "bytes": e["bytes"], "chunks": e["chunks"]}
                           for e in self.release.manifest["files"]})


def capture(platform, work, plan, seed, nonce, key):
    work.mkdir()
    trial = Trial(platform, work, plan, seed, nonce)
    payload = {"schema": "s9-single-host-evidence-v1", "submission_sha256": args.sha256,
               "release": trial.release_metadata(), "run": trial.observed}
    trial.stage("trial", trial.run)
    payload = signable(payload)
    write_json(work / "capture.json",
               {"payload": payload, "hmac_sha256": hmac.new(key, canonical(payload), hashlib.sha256).hexdigest()})


def signable(payload):
    """The canonical form the verifier will read. The keys become strings. Lone surrogates and
    non-finite numbers, which a submission can send, have no such form."""
    text = json.dumps(payload, ensure_ascii=False).encode("utf-8", "replace")
    return json.loads(text, parse_constant=lambda name: None)


def main():
    args.out.mkdir(exist_ok=True)
    key = hmac.digest(bytes.fromhex(os.environ["CB_S9_PAIR_SEED"]), b"24-node plans", hashlib.sha256)
    # The key signs the evidence. Releases, roles and faults follow from a second value derived from it.
    nonce = hmac.digest(key, b"corpus", hashlib.sha256)
    key_file = args.out / "evaluator.key"
    fd = os.open(key_file, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    with os.fdopen(fd, "wb") as stream:
        stream.write(key)
    with Platform(args.out, args.built, args.idfs) as platform:
        platform.grader = args.grader
        plans = PLANS if args.bootstrap is None else (args.bootstrap,)
        for plan in plans:
            for seed in SEEDS:
                print(f"{plan}:{seed} starting", flush=True)
                try:
                    capture(platform, args.out / f"{plan}-{seed}", plan, seed, nonce, key)
                except Exception:  # noqa: BLE001 - the next trial does not depend on this one
                    traceback.print_exc()
                print(f"{plan}:{seed} finished", flush=True)


if __name__ == "__main__":
    main()
