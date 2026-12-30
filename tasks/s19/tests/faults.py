"""Inject scoped faults into the owned cohort through its control channels."""
import json
import os
from pathlib import Path
import signal
import time

from cluster import digest, dump
from evaluator.link_receipt import dropped_packets
from partition import Partition

NS = 1_000_000_000
RECENT = 320    # audit rows that can hold the trigger of a fault, about two steps of four stages


def signal_registered(observer, process, signum):
    try:
        fd = os.pidfd_open(process["pid"])
    except ProcessLookupError:
        return False
    try:
        if not observer.process(process):
            return False
        signal.pidfd_send_signal(fd, signum)
        process["exit_signal"] = int(signum) if signum == signal.SIGKILL else None
        return True
    except ProcessLookupError:
        return False
    finally:
        os.close(fd)


def set_control(directory, name, values):
    tmp = directory / (name + ".tmp")
    dump(tmp, values)
    tmp.replace(directory / (name + ".json"))


class Faults:
    """Delivers the planned faults of a case in order. evaluator/plan.py defines when each one is due."""

    def __init__(self, case, observer, job):
        self.case, self.obs, self.job = case, observer, job
        self.cluster = observer.cluster
        self.rows, self.operations = [], []
        self.pending = list(case["faults"])
        self.extras = {}
        self.controller_restart = None
        self.controller_back_ns = 0
        self.partition = None

    def control_link(self, fault, **parameters):
        # The submission chooses the placement. Only the two stages of the link follow the rule.
        for directory in self.cluster.audit_mounts.values():
            set_control(directory, "control", {"link": fault["link"], **parameters})

    def split_phase(self, fault, phase):
        for directory in self.cluster.audit_mounts.values():
            set_control(directory, "split", {"step": fault["trigger_step"], "phase": phase,
                                             "released": fault["released"] if phase == "split" else []})

    def split_update(self, fault, target):
        # Wait for all four optimizer calls, then for two completed calls and
        # two independent step_end receipts. PID matching gates signal delivery.
        step = fault["trigger_step"]
        with self.obs.lock:
            hooks = [h for h in self.obs.hooks if h.get("step") == step]
            ended = {a["record"]["stage"]: a["pid"] for a in self.obs.audit
                     if a["record"]["event"] == "step_end" and a["record"]["step"] == step}
        if "split_ns" not in self.extras:
            entries = [h for h in hooks if h["kind"] == "adam_enter"]
            if sorted(h["stage"] for h in entries) == list(range(4)):
                self.extras["shared_extra_bytes"] = self.obs.shared_extra_bytes(self.job, self.case["spec"])
                self.extras["split_ns"] = time.monotonic_ns()
                self.split_phase(fault, "split")
            return
        held = {h["stage"]: h["pid"] for h in hooks if h["kind"] == "split_hold"}
        if sorted(held) != fault["released"] or ended != held or not target:
            return
        if target["pid"] != held[fault["stage"]]:
            return
        if signal_registered(self.obs, target, signal.SIGKILL):
            self.record(fault, target, observed_step=step,
                        shared_extra_bytes=self.extras["shared_extra_bytes"],
                        detail={"split_ns": self.extras["split_ns"], "held": held})
            self.split_phase(fault, "done")

    def before_submit(self):
        if not self.pending:
            return
        fault = self.pending[0]
        if fault.get("phase") == "split_update":
            self.split_phase(fault, "armed")
        if fault["kind"] == "link_delay":
            self.control_link(fault, ends=time.monotonic() + 1800, delay=fault["one_way_delay_ms"] / 1000)
            self.record(fault, detail={"one_way_delay_ms": fault["one_way_delay_ms"]})

    def record(self, fault, target=None, **extra):
        record = {**fault, "at_ns": time.monotonic_ns(), "effective": True,
                  "detail": {}, "trace_ref": "faults.json"}
        if target:
            record.update({field: target[field] for field in ("pid", "node")})
            record["attempt_id"] = target["env"]["HERON_ATTEMPT_ID"]
        record.update(extra)
        self.rows.append(record)
        self.pending = self.pending[1:] if self.pending and self.pending[0]["id"] == fault["id"] else self.pending
        return record

    def current(self, stage, attempt=None):
        with self.obs.lock:
            candidates = [p for p in self.obs.processes.values() if p["role"] == "stage" and p["end_ns"] is None
                          and p["env"].get("HERON_STAGE") == str(stage)
                          and (attempt is None or p["env"].get("HERON_ATTEMPT_ID") == attempt)]
        return candidates[-1] if candidates else None

    def reached(self, step, target):
        """Whether the target has begun the step after the previous fault."""
        after = self.rows[-1]["at_ns"] if self.rows else 0
        with self.obs.lock:
            recent = self.obs.audit[-RECENT:]
        return any(row["pid"] == target["pid"] and row["record"]["event"] == "fwd_begin"
                   and row["record"]["step"] == step and row["at_ns"] >= after for row in recent)

    def reacted(self, how, events):
        """Whether the system has made the given move since the last SIGKILL."""
        kills = [row for row in self.rows if row["kind"] == "SIGKILL"]
        if how == "failure_reported":
            reports = [event for event in events if isinstance(event, dict) and event.get("type") == "worker_failed"]
            return len(reports) >= len(kills)
        with self.obs.lock:
            attempts = {p["env"]["HERON_ATTEMPT_ID"] for p in self.obs.processes.values()
                        if p["role"] == "stage" and p["start_ns"] > kills[-1]["at_ns"]}
        same = kills[-1]["attempt_id"]
        return same in attempts if how == "stage_started" else bool(attempts - {same})

    def due(self, fault, target, events):
        if "trigger_step" in fault and not (target and self.reached(fault["trigger_step"], target)):
            return False
        if "after_seconds" in fault:
            since = max(self.rows[-1]["at_ns"], self.controller_back_ns)
            if time.monotonic_ns() < since + fault["after_seconds"] * NS:
                return False
        if "attempt" in fault and not target["env"]["HERON_ATTEMPT_ID"].endswith(f"-a{fault['attempt']}"):
            return False
        return "when" not in fault or self.reacted(fault["when"], events)

    def signal(self, fault, target):
        if not self.obs.process(target):
            return
        signum = signal.SIGSTOP if fault["kind"] == "SIGSTOP" else signal.SIGKILL
        if not signal_registered(self.obs, target, signum):
            return
        row = self.record(fault, target)
        if signum == signal.SIGSTOP:
            status = Path(f"/proc/{target['pid']}/status")
            observed = False
            # A stage that used up its CPU quota stops only in its next period.
            for _ in range(200):
                try:
                    observed = "\nState:\tT" in status.read_text()
                except FileNotFoundError:
                    break
                if observed:
                    break
                time.sleep(0.005)
            row["effective"] = observed
            row["detail"]["process_stopped"] = observed
            self.extras["stopped"] = (target, row, time.monotonic() + fault["hold_seconds"])

    def damage(self, fault, target):
        """Change one byte of a committed tensor file, or cut off its end."""
        root = self.cluster.shared / "ckpt" / self.job
        path = root / "manifests" / f"{fault['checkpoint_step']:08d}.json"
        if not path.is_file():
            return      # The commit may overlap the following step.
        # Keep the bytes that were published before they are gone.
        self.obs.checkpoint_inventory(self.job)
        manifest = json.loads(path.read_text())
        file = root / manifest["shards"][fault["stage"]]["dir"] / fault["file"]
        if file.resolve() != file or not file.is_relative_to(root):
            raise ValueError("invalid checkpoint corruption target")
        before = digest(file)
        with file.open("r+b") as stream:
            if fault["kind"] == "truncation":
                stream.truncate(file.stat().st_size - 4096)
            else:
                header = int.from_bytes(stream.read(8), "little")
                stream.seek(8 + header + 4096)
                value = stream.read(1)
                if not value:
                    raise ValueError("checkpoint corruption offset outside the tensor bytes")
                stream.seek(-1, os.SEEK_CUR)
                stream.write(bytes([value[0] ^ 1]))
            stream.flush()
            os.fsync(stream.fileno())
        self.record(fault, target, detail={"before_sha256": before, "after_sha256": digest(file)})

    def hold_durability(self, fault, target):
        """The hold is armed for the current attempt. It is delivered when a flush of the checkpoint has begun."""
        if not target:
            return
        if "holding" not in self.extras:
            attempt = target["env"]["HERON_ATTEMPT_ID"]
            set_control(self.cluster.audit_mounts[target["node"]], "control",
                        {"hold_attempt": attempt, "hold_path": f"/{fault['checkpoint_step']:08d}/",
                         "hold_seconds": fault["hold_seconds"],
                         "ends": time.monotonic() + self.case["timeout_seconds"]})
            self.extras["holding"] = attempt
        hit = next((h for h in self.obs.hooks if h["kind"] == "durability_held"), None)
        if hit is not None:
            self.record(fault, target, detail={"confirmed_path": hit["path"], "held_call_ns": hit["at_ns"]})

    def drop_link(self, fault, target):
        # Stage placement is chosen by the submission and may be permuted.
        attempt = target["env"]["HERON_ATTEMPT_ID"]
        peers = [self.current(rank, attempt) for rank in fault["link"]]
        if not all(peers):
            raise RuntimeError("partition target cohort not observed")
        partition = Partition(self.obs, peers)
        partition.start(fault["duration_seconds"])
        self.partition = partition
        self.record(fault, peers[0], at_ns=partition.at_ns, effective=False, detail=partition.detail)

    def cancel_job(self, fault):
        if "slow_node" in self.extras:
            # What is already on its way stays late, and the requests of the cancellation overtake it.
            set_control(self.cluster.controls, "management", {**self.extras.pop("slow_node"), "ends": 0})
        started_ns = time.monotonic_ns()
        response = self.cluster.http(f"/v1/jobs/{self.job}/cancel", method="POST")
        self.operations.append({"op": "cancel", "started_ns": started_ns, **response})
        self.record(fault)

    def delay_management(self, fault, target):
        rule = {"node": target["node"], "delay": fault["delay_seconds"],
                "ends": time.monotonic() + fault["window_seconds"]}
        set_control(self.cluster.controls, "management", rule)
        self.extras["slow_node"] = rule
        self.record(fault, target)

    def kill_controller(self, fault, events):
        daemon = self.obs.controller()
        if daemon is None or not signal_registered(self.obs, daemon, signal.SIGKILL):
            return
        self.extras["before_kill"] = events
        row = self.record(fault, detail={"pid": daemon["pid"]})
        self.operations.append({"op": "controller_kill", "at_ns": row["at_ns"]})
        self.controller_restart = time.monotonic() + fault["restart_after_seconds"]

    def end_effects(self):
        """End what has lasted long enough: a frozen process, a partition and the outage of the controller."""
        if "stopped" in self.extras:
            target, row, release = self.extras["stopped"]
            if time.monotonic() >= release or not self.obs.process(target):
                if self.obs.process(target):
                    signal_registered(self.obs, target, signal.SIGCONT)
                row["release_ns"] = time.monotonic_ns()
                self.extras.pop("stopped")
        if self.partition and self.partition.released.done():
            row = self.rows[-1]
            row["release_ns"] = self.partition.released.result()
            counts = dropped_packets(row["detail"])
            row["detail"]["dropped_packets"] = counts
            row["effective"] = sum(counts.values()) > 0
            self.partition = None
        if self.controller_restart is not None and time.monotonic() >= self.controller_restart:
            res = self.cluster.deploy("controller", "start")
            self.operations.append({"op": "controller_start", "at_ns": res["started_ns"], "settled_ns": res["at_ns"],
                                    "ready": res["exit_code"] == 0})
            self.controller_restart, self.controller_back_ns = None, res["at_ns"]
            body = self.cluster.http(f"/v1/jobs/{self.job}/events?limit=500")["body"]
            self.extras["after_restart"] = body.get("events") if isinstance(body, dict) else body

    def visit(self, events):
        """Deliver the next fault once it is due. The driver calls this every few milliseconds."""
        self.end_effects()
        if not self.pending:
            return
        fault = self.pending[0]
        kind = fault["kind"]
        target = self.current(fault.get("stage", 0))
        if fault.get("phase") == "split_update":
            self.split_update(fault, target)
        elif kind == "durability_hold":
            self.hold_durability(fault, target)
        elif kind == "api_cancel":
            # Nobody could answer while the controller is away.
            if self.controller_restart is None and self.due(fault, target, events):
                self.cancel_job(fault)
        elif kind == "controller_kill":
            if self.due(fault, target, events):
                self.kill_controller(fault, events)
        elif target and self.due(fault, target, events):
            if kind in ("SIGKILL", "SIGSTOP"):
                self.signal(fault, target)
            elif kind in ("byte_flip", "truncation"):
                self.damage(fault, target)
            elif kind == "link_drop":
                self.drop_link(fault, target)
            elif kind == "management_delay":
                self.delay_management(fault, target)
            elif kind == "management_redelivery":
                set_control(self.cluster.controls, "redeliver", {"at_ns": time.monotonic_ns()})
                self.record(fault)
            else:
                raise ValueError(f"unknown fault kind {kind}")
