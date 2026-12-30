# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Rollout state machine (task/interfaces/rollout.md).

One stored state holds everything that the controller has decided: the rollouts, the answers to their commands, the
release that each replica should serve, and the release and state that the router uses for it. A command changes the
state and is answered. One thread for each replica then takes it through drain and load to the release it should serve.
Every step is stored before it is taken, so a restarted controller goes on where the last one has stopped.
"""
import copy
import hashlib
import http.client
import json
import os
import re
import sys
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROLLOUTS = "/admin/v1/rollouts"
TERMINAL = {"rolling_back": "rolled_back", "finalizing": "finalized"}
ANSWER_LIFETIME_S = 3600
CREATE_LIMIT_S = 25  # The answer is due within 30 s.
ANNOUNCE_LIMIT_S = 5
LOAD_LIMIT_S = 90
FOLLOW_S = 1
DRAIN_POLL_S = 0.05
RETRY_S = 0.3
FAILURES = (OSError, http.client.HTTPException, ValueError)  # of another service, its answer or the disk


class ControlError(Exception):
    """A command that is refused and has no effect."""

    def __init__(self, status, code):
        super().__init__(code)
        self.status, self.body = status, {"error": {"code": code}}


def now_ms():
    return time.time_ns() // 1_000_000


def store(path, state):
    """Replace the file. A crash leaves the old or the new content, and the new one is on disk on return."""
    partial = path.with_suffix(".tmp")
    with partial.open("w") as file:
        json.dump(state, file)
        file.flush()
        os.fsync(file.fileno())
    partial.replace(path)
    directory = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def pending(state):
    """The rollout that has not reached a terminal state. There is at most one."""
    return next((row for row in state["rollouts"] if row["state"] not in TERMINAL.values()), None)


def routing(state):
    """The part of the state that the router needs, in the form of its admin API."""
    row = pending(state)
    canary = {"release": "", "weight": 0}
    if row is not None and row["state"] == "active":
        canary = {"release": row["to_release"], "weight": row["weight"]}
    return {"revision": state["revision"], "generation": state["generation"], "stable": state["stable"],
            "canary": canary, "replicas": state["replicas"]}


def enter(row, state, weight):
    """Record a transition of a rollout and return its time."""
    at = now_ms()
    row.update(state=state, weight=weight, updated_at_ms=at)
    row["transitions"].append(dict(state=state, weight=weight, at_ms=at))
    return at


def remember(state, identity, status, body):
    """Keep the answer to a command for its repetitions and return it."""
    now = time.time()
    state["answers"] = {key: answer for key, answer in state["answers"].items()
                        if now - answer["at"] < ANSWER_LIFETIME_S}
    if identity is not None:
        state["answers"][identity] = dict(status=status, body=body, at=now)
    return status, body


class Controller:
    def __init__(self, config, catalog, data_dir):
        self.token = config["admin_token"]
        self.router_url = config["router_url"].rstrip("/")
        self.engines = {row["name"]: row["engine_url"].rstrip("/") for row in config["replicas"]}
        self.releases = {row["release"]: row for row in catalog["releases"]}
        self.adapters = {row["base_release"]: row["release"] for row in catalog["adapters"]}
        if config["stable"] not in self.releases:
            raise ValueError("the stable release is not in the release catalog")
        self.commands = threading.Lock()  # held while a command is executed
        self.pushing = threading.Lock()  # held while the router is brought to the current state
        self.changed = threading.Condition()  # guards self.state, whose values are never modified
        self.observers = ThreadPoolExecutor(max_workers=2 * len(self.engines))
        Path(data_dir).mkdir(parents=True, exist_ok=True)
        self.file = Path(data_dir) / "state.json"
        self.state = self.restore(config["stable"])

    def restore(self, stable):
        if self.file.exists():
            state = json.loads(self.file.read_text())
        else:
            state = dict(revision=1, generation=0, stable=stable, rollouts=[], answers={},
                         replicas={name: dict(release=stable, state="active") for name in self.engines})
        if pending(state) is None:
            # Without a rollout there is one release. A create that was not finished has not been answered either.
            state["desired"] = dict.fromkeys(self.engines, state["stable"])
        return state

    def start(self):
        """Start to move the replicas and to follow the router."""
        for task in ((self.follow,), *((self.step, name) for name in self.engines)):
            threading.Thread(target=self.repeat, args=task, daemon=True).start()

    @staticmethod
    def repeat(task, *args):
        """Run a task again and again. Whatever fails is tried again soon, and each new reason is logged."""
        reason = None
        while True:
            try:
                task(*args)
                reason = None
            except Exception as error:  # The replica would stay where it is without its thread.
                if str(error) != reason:
                    reason = str(error)
                    print("controller:", task.__name__, *args, "failed:", reason, file=sys.stderr, flush=True)
                time.sleep(RETRY_S)

    # State and other services

    def commit(self, change):
        """Apply change to a copy of the state. The copy is stored before it counts."""
        with self.changed:
            state = copy.deepcopy(self.state)
            result = change(state)
            if routing(state) != routing(self.state):
                state["revision"] += 1
            store(self.file, state)
            self.state = state
            self.changed.notify_all()
            return result

    def request(self, url, body=None, timeout=5):
        request = urllib.request.Request(url, data=None if body is None else json.dumps(body).encode(),
                                         headers={"Authorization": "Bearer " + self.token,
                                                  "Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.read()

    def router(self, body=None):
        return json.loads(self.request(self.router_url + "/admin/v1/routing", body))

    def sync(self):
        """Bring the router to the current state. Returns its routing with the unfinished requests of each replica."""
        with self.pushing:
            status = self.router()
            if status["revision"] > self.state["revision"]:
                # The router remembers decisions that have been lost here. The next ones have to count as newer.
                self.commit(lambda state: state.update(revision=status["revision"]))
            if status["revision"] != self.state["revision"]:
                status = self.router(routing(self.state))
            return status

    def follow(self):
        """Give the routing to a router that was down when it changed or that has lost it."""
        self.sync()
        time.sleep(FOLLOW_S)

    def announce(self):
        """Put a command into effect before it is answered. A router that is down gets it later, from follow."""
        deadline = time.monotonic() + ANNOUNCE_LIMIT_S
        while True:
            try:
                self.sync()
                return
            except FAILURES as error:
                if time.monotonic() >= deadline:
                    print("controller: the router has not got the routing:", error, file=sys.stderr, flush=True)
                    return
                time.sleep(DRAIN_POLL_S)

    # Replicas

    def place(self, name, release, state):
        """Change the release or the state of a replica. The last one to serve the stable release ends the rollout."""
        def change(new):
            new["replicas"][name] = dict(release=release, state=state)
            row = pending(new)
            if row is not None and row["state"] in TERMINAL and all(
                    replica == dict(release=new["stable"], state="active") for replica in new["replicas"].values()):
                enter(row, TERMINAL[row["state"]], row["weight"])
        self.commit(change)

    def may_drain(self, name):
        """The replica should serve another release and no other replica is draining."""
        return self.state["desired"][name] != self.state["replicas"][name]["release"] and all(
            replica["state"] != "draining" for replica in self.state["replicas"].values())

    def step(self, name):
        """Take a replica one step towards the release it should serve. Waits while it has nothing to do."""
        replica = self.state["replicas"][name]
        if replica["state"] == "active":
            with self.changed:
                self.changed.wait_for(lambda: self.may_drain(name))
                self.place(name, replica["release"], "draining")
            self.sync()
            return
        release = self.state["desired"][name]
        if replica["state"] == "draining" and release != replica["release"]:
            if self.sync()["inflight"][name]:
                time.sleep(DRAIN_POLL_S)
            else:
                self.place(name, release, "loading")
            return
        if replica["state"] == "loading":
            # The engine answers when it serves the release, and at once if it already does.
            reply = json.loads(self.request(self.engines[name] + "/admin/v1/reload", {"release": release},
                                            timeout=LOAD_LIMIT_S))
            if reply["release"] != release:
                raise ValueError("the engine serves %s instead of %s" % (reply["release"], release))
        with self.changed:
            if self.state["desired"][name] == release:
                self.place(name, release, "active")
        self.sync()

    # Commands

    @staticmethod
    def weight(body):
        weight = body.get("weight")
        if type(weight) is not int or not 0 <= weight <= 100:
            raise ControlError(400, "invalid_weight")
        return weight

    def post(self, path, key, body):
        """Execute a command. One that repeats an earlier command with its key gets the answer of that one."""
        if not isinstance(body, dict):
            raise ControlError(400, "invalid_request")
        identity = hashlib.sha256(json.dumps([path, key, body], sort_keys=True).encode()).hexdigest() if key else None
        with self.commands:
            answer = self.state["answers"].get(identity)
            if answer is not None:
                return answer["status"], answer["body"]
            try:
                if path == ROLLOUTS:
                    return self.create(body, identity)
                match = re.fullmatch(ROLLOUTS + "/([^/]+)/(weight|rollback|finalize)", path)
                if match is None:
                    raise ControlError(404, "not_found")
                return self.change(match[1], match[2], body, identity)
            except ControlError as error:
                if identity is not None and error.status < 500:
                    self.commit(lambda state: remember(state, identity, error.status, error.body))
                raise

    def create(self, body, identity):
        release = body.get("to_release")
        entry = self.releases.get(release) if isinstance(release, str) else None
        if entry is None or entry["family"] != body.get("family") or release == self.state["stable"]:
            raise ControlError(400, "invalid_release")
        weight = self.weight(body)
        if pending(self.state) is not None:
            raise ControlError(409, "rollout_conflict")
        # Half of the replicas change to the new release, so that each side still has a peer when an engine fails.
        # Those that answer and have little to do are ready first.
        try:
            inflight = self.sync()["inflight"]
        except FAILURES as error:
            raise ControlError(503, "unavailable") from error
        loaded = self.observe()
        chosen = sorted(self.engines, key=lambda name: (loaded[name] is None, inflight[name], name))
        chosen = chosen[:max(1, len(chosen) // 2)]
        self.commit(lambda state: state["desired"].update(dict.fromkeys(chosen, release)))
        with self.changed:
            ready = self.changed.wait_for(lambda: all(
                self.state["replicas"][name] == dict(release=release, state="active") for name in chosen),
                timeout=CREATE_LIMIT_S)
        if not ready:
            self.commit(lambda state: state["desired"].update(dict.fromkeys(chosen, state["stable"])))
            raise ControlError(503, "unavailable")

        def accept(state):
            row = dict(id="ro-%d" % (len(state["rollouts"]) + 1), family=entry["family"], from_release=state["stable"],
                       to_release=release, transitions=[])
            row["accepted_at_ms"] = enter(row, "active", weight)
            state["rollouts"].append(row)
            return remember(state, identity, 201, copy.deepcopy(row))
        answer = self.commit(accept)
        self.announce()
        return answer

    def change(self, ident, verb, body, identity):
        row = self.get(ident)
        weight = self.weight(body) if verb == "weight" else row["weight"]
        if row["state"] != "active" or (verb == "finalize" and weight != 100):
            raise ControlError(409, "invalid_state")

        def accept(state):
            row = pending(state)
            if verb == "weight":
                row["accepted_at_ms"] = enter(row, "active", weight)
                return remember(state, identity, 200, copy.deepcopy(row))
            state["generation"] += 1
            if verb == "finalize":
                state["stable"] = row["to_release"]
                row["accepted_at_ms"] = enter(row, "finalizing", weight)
            else:
                row["accepted_at_ms"] = enter(row, "rolling_back", 0)
            state["desired"] = dict.fromkeys(self.engines, state["stable"])
            return remember(state, identity, 202, copy.deepcopy(row))
        answer = self.commit(accept)
        self.announce()
        return answer

    # Queries

    def list(self):
        return self.state["rollouts"]

    def get(self, ident):
        for row in self.state["rollouts"]:
            if row["id"] == ident:
                return row
        raise ControlError(404, "not_found")

    def observe(self):
        """The releases that each engine reports as loaded, None for one that does not answer."""
        return dict(zip(self.engines, self.observers.map(self.resident, self.engines)))

    def resident(self, name):
        try:
            text = self.request(self.engines[name] + "/metrics", timeout=1).decode()
        except FAILURES:
            return None
        loaded = re.findall(r'^halyard_engine_resident_release\{release="([^"]+)"\} 1$', text, re.MULTILINE)
        return [release for release in loaded if release in self.releases]

    def placement(self):
        observed, state, rows = self.observe(), self.state, []
        for name, replica in sorted(state["replicas"].items()):
            loaded = observed[name]
            row = dict(name=name, state="down", resident=loaded or [], serving=[],
                       adapters=[self.adapters[release] for release in loaded or [] if release in self.adapters])
            if loaded is not None:
                row["state"] = "draining" if replica["state"] == "draining" else "starting"
                if replica["state"] == "active" and replica["release"] in loaded:
                    row.update(state="serving", serving=[replica["release"]])
            rows.append(row)
        rollout = pending(state)
        return dict(generated_at_ms=now_ms(), stable=state["stable"], rollout=rollout and rollout["id"], replicas=rows)
