# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Release admission, drain and placement control for halyard-rollout/2."""
import copy
from concurrent.futures import ThreadPoolExecutor
import json
import re
import threading
import time
import urllib.request


class ControlError(Exception):
    def __init__(self, status, code):
        super().__init__(code)
        self.status, self.code = status, code


def now_ms():
    return time.time_ns() // 1_000_000


class Controller:
    def __init__(self, config, catalog):
        self.config = config
        self.router_url = config["router_url"].rstrip("/")
        self.replicas = {row["name"]: row["engine_url"].rstrip("/") for row in config["replicas"]}
        self.releases = {row["release"]: row for row in catalog["releases"]}
        self.adapters = {row["base_release"]: row["release"] for row in catalog["adapters"]}
        self.stable = config.get("stable", "").replace("/", "-")
        if self.stable not in self.releases:
            raise ValueError("stable release is absent from the release catalog")
        self.rollouts = {}
        self.responses = {}
        self.command_lock = threading.Lock()
        self.state_lock = threading.RLock()
        self.placement_pool = ThreadPoolExecutor(max_workers=len(self.replicas))

    def request(self, base, path, body=None, timeout=5):
        payload = None if body is None else json.dumps(body).encode()
        request = urllib.request.Request(base + path, data=payload,
                                         headers={"Authorization": "Bearer " + self.config.get("admin_token", ""),
                                                  "Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.read()

    def router(self, path, body=None):
        return json.loads(self.request(self.router_url, "/admin/v1/" + path, body) or b"null")

    def get(self, ident):
        with self.state_lock:
            if ident not in self.rollouts:
                raise ControlError(404, "not_found")
            return copy.deepcopy(self.rollouts[ident])

    def list(self):
        with self.state_lock:
            return copy.deepcopy(list(self.rollouts.values()))

    def active(self):
        with self.state_lock:
            return next((r["id"] for r in self.rollouts.values() if r["state"] in
                         {"active", "rolling_back", "finalizing"}), None)

    def set_state(self, row, state, weight):
        accepted = now_ms()
        row.update(state=state, weight=weight, accepted_at_ms=accepted, updated_at_ms=accepted)
        row["transitions"].append(dict(state=state, weight=weight, at_ms=accepted))

    def set_terminal(self, row, state):
        completed = now_ms()
        row.update(state=state, updated_at_ms=completed)
        row["transitions"].append(dict(state=state, weight=row["weight"], at_ms=completed))

    def replica_for(self, name):
        return next(r for r in self.router("replicas") if r["name"] == name)

    def drain_and_reload(self, name, release):
        self.router("replicas/" + name, {"state": "draining"})
        deadline = time.monotonic() + 180
        while self.replica_for(name)["inflight"]:
            if time.monotonic() >= deadline:
                raise TimeoutError("replica drain deadline elapsed")
            time.sleep(0.05)
        target = self.replicas[name]
        last_error = None
        while time.monotonic() < deadline:
            try:
                reply = json.loads(self.request(target, "/admin/v1/reload", {"release": release}, timeout=90))
                if reply.get("release") != release:
                    raise RuntimeError("engine loaded an unexpected release")
            except (OSError, ValueError, RuntimeError) as error:
                # A restarting engine can briefly refuse a load. Use its durable desired release on retry.
                last_error = error
                time.sleep(0.3)
                continue
            self.router("replicas/" + name, {"state": "active", "release": release})
            return
        raise RuntimeError(f"replica {name} did not reload {release}: {last_error}")

    @staticmethod
    def weight(body):
        weight = body.get("weight")
        if type(weight) is not int or not 0 <= weight <= 100:
            raise ControlError(400, "invalid_weight")
        return weight

    def create(self, body):
        family, release = body.get("family"), body.get("to_release")
        from_release = self.stable
        entry = self.releases.get(release) if isinstance(release, str) else None
        if entry is None or release == from_release or entry["family"] != family:
            raise ControlError(400, "invalid_release")
        weight = self.weight(body)
        if self.active() is not None:
            raise ControlError(409, "rollout_conflict")
        # Keep two active peers for each side during a canary on a four-replica deployment.
        # This lets release-affinity choices survive a lagging or restarting replica.
        candidates = sorted(self.router("replicas"), key=lambda item: (item["inflight"], item["name"]))
        canary_count = max(1, len(candidates) // 2)
        for replica in candidates[:canary_count]:
            self.drain_and_reload(replica["name"], release)
        self.router("canary", {"release": release, "weight": weight})
        with self.state_lock:
            ident = f"ro-{len(self.rollouts) + 1}"
            row = dict(id=ident, family=family, from_release=from_release, to_release=release, transitions=[])
            self.set_state(row, "active", weight)
            self.rollouts[ident] = row
            return 201, copy.deepcopy(row)

    def change(self, ident, verb, body):
        view = self.get(ident)
        weight = self.weight(body) if verb == "weight" else view["weight"]
        if view["state"] != "active" or (verb == "finalize" and weight != 100):
            raise ControlError(409, "invalid_state")
        if verb == "weight":
            self.router("canary", {"release": view["to_release"], "weight": weight})
            with self.state_lock:
                row = self.rollouts[ident]
                self.set_state(row, "active", weight)
                return 200, copy.deepcopy(row)
        finalizing = verb == "finalize"
        target = view["to_release" if finalizing else "from_release"]
        if finalizing:
            self.router("stable", {"release": target})
        self.router("canary", {"release": "", "weight": 0})
        with self.state_lock:
            self.stable = target
            row = self.rollouts[ident]
            self.set_state(row, "finalizing" if finalizing else "rolling_back", weight if finalizing else 0)
            response = copy.deepcopy(row)
        threading.Thread(target=self.complete, args=(ident, target, finalizing), daemon=True).start()
        return 202, response

    def complete(self, ident, target, finalizing):
        try:
            for replica in self.router("replicas"):
                if replica["release"] != target:
                    self.drain_and_reload(replica["name"], target)
        except (OSError, ValueError, RuntimeError) as error:
            with self.state_lock:
                self.rollouts[ident]["error"] = str(error)
            return
        with self.state_lock:
            self.set_terminal(self.rollouts[ident], "finalized" if finalizing else "rolled_back")

    def post(self, path, key, body):
        if not isinstance(body, dict):
            raise ControlError(400, "invalid_request")
        identity = (path, key, json.dumps(body, separators=(",", ":"), sort_keys=True))
        with self.command_lock:
            if key and identity in self.responses:
                return self.responses[identity]
            parts = path.split("/")
            if path == "/admin/v1/rollouts":
                response = self.create(body)
            elif len(parts) == 6 and parts[1:4] == ["admin", "v1", "rollouts"] and parts[-1] in {
                    "weight", "rollback", "finalize"}:
                response = self.change(parts[-2], parts[-1], body)
            else:
                raise ControlError(404, "not_found")
            if key:
                self.responses[identity] = response
            return response

    def replica_placement(self, replica):
        name = replica["name"]
        target = self.replicas[name]
        resident, adapters, serving = [], [], []
        try:
            text = self.request(target, "/metrics", timeout=1).decode()
        except (OSError, UnicodeError):
            return dict(name=name, state="down", resident=resident, adapters=adapters, serving=serving)
        samples = re.findall(r'^halyard_engine_resident_release\{release="([^"]+)"\} 1$', text, flags=re.MULTILINE)
        for release in samples:
            if release in self.releases:
                resident.append(release)
                adapter = self.adapters.get(release)
                if isinstance(adapter, str):
                    adapters.append(adapter)
        if replica["state"] == "draining":
            state = "draining"
        elif replica["release"] in resident:
            state = "serving"
            serving.append(replica["release"])
        else:
            state = "starting"
        return dict(name=name, state=state, resident=resident, adapters=adapters, serving=serving)

    def placement(self):
        replicas = list(self.placement_pool.map(self.replica_placement, self.router("replicas")))
        with self.state_lock:
            return dict(generated_at_ms=now_ms(), stable=self.stable, rollout=self.active(), replicas=replicas)
