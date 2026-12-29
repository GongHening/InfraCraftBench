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
    def __init__(self, case, observer, job):
        self.case, self.obs, self.job = case, observer, job
        self.cluster = observer.cluster
        self.rows, self.operations = [], []
        self.pending = list(case["faults"])
        self.extras = {}
        self.controller_restart = None
        self.partition = None
        self.events = []
        self.started_ns = time.monotonic_ns()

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
        if self.case["kind"] == "local":
            self.split_phase(self.pending[0], "armed")
        if self.pending and self.pending[0]["kind"] == "link_delay":
            fault = self.pending.pop(0)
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

    def flip(self, fault, target):
        root = self.cluster.shared / "ckpt" / self.job
        step = fault["checkpoint_step"]
        path = root / "manifests" / f"{step:08d}.json"
        if not path.is_file():
            return      # The commit may overlap the following step.
        manifest = json.loads(path.read_text())
        shard = manifest["shards"][fault["stage"]]
        file = root / shard["dir"] / fault["file"]
        if file.resolve() != file or not file.is_relative_to(root):
            raise ValueError("invalid checkpoint corruption target")
        before = digest(file)
        with file.open("r+b") as stream:
            header = int.from_bytes(stream.read(8), "little")
            stream.seek(8 + header + 4096)
            value = stream.read(1)
            if not value:
                raise ValueError("checkpoint corruption offset outside optimizer tensor bytes")
            stream.seek(-1, os.SEEK_CUR)
            stream.write(bytes([value[0] ^ 1]))
            stream.flush()
            os.fsync(stream.fileno())
        self.record(fault, target, detail={"before_sha256": before, "after_sha256": digest(file)})

    def visit(self, events):
        self.events = events
        now = time.monotonic()
        if "stopped" in self.extras:
            target, row, release = self.extras["stopped"]
            if now >= release or not self.obs.process(target):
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
        if self.controller_restart is not None and now >= self.controller_restart:
            res = self.cluster.deploy("controller", "start")
            self.operations.append({"op": "controller_start", "at_ns": res["started_ns"], "settled_ns": res["at_ns"], "ready": res["exit_code"] == 0})
            self.controller_restart = None
            body = self.cluster.http(f"/v1/jobs/{self.job}/events?limit=500")["body"]
            self.extras["after_restart"] = body.get("events") if isinstance(body, dict) else body
        if not self.pending:
            return

        fault = self.pending[0]
        kind, stage = fault["kind"], fault.get("stage", 0)
        target = self.current(stage)
        if fault.get("phase") == "split_update":
            self.split_update(fault, target)
            return
        audit = self.obs.audit[:]
        recent = [row for row in audit[len(audit) - 320 if len(audit) > 320 else 0:]
                  if row["record"]["event"] == "fwd_begin"]
        if fault.get("trigger") == "third completed step of attempt":
            trigger = 2
        else:
            trigger = fault.get("trigger_step")
        if self.case["kind"] == "ckptrace" and kind == "durability_hold":
            if target and "holding" not in self.extras:
                attempt = target["env"]["HERON_ATTEMPT_ID"]
                set_control(self.cluster.audit_mounts[target["node"]], "control",
                            {"hold_attempt": attempt, "hold_path": f"/{fault['checkpoint_step']:08d}/",
                             "ends": now + self.case["timeout_seconds"], "hold_seconds": fault["hold_seconds"]})
                self.extras["holding"] = attempt
            hit = next((h for h in self.obs.hooks if h["kind"] == "durability_held"), None)
            if hit is not None and target:
                self.record(fault, target, detail={"confirmed_path": hit["path"], "held_call_ns": hit["at_ns"]})
            return
        if not target and kind not in ("api_cancel", "management_delay"):
            return
        if trigger is not None:
            if target is None:
                return
            rows = [r for r in recent if r["record"]["step"] == trigger and r["pid"] == target["pid"]]
            if not rows:
                return
        if "after_seconds" in fault and time.monotonic_ns() < self.rows[-1]["at_ns"] + fault["after_seconds"] * NS:
            return
        if fault.get("after_hold_start_seconds") and time.monotonic_ns() < self.rows[-1]["at_ns"] + fault["after_hold_start_seconds"] * NS:
            return
        if self.case["kind"] == "crashloop" and not target["env"]["HERON_ATTEMPT_ID"].endswith("-a" + str(fault["attempt_index"])):
            return
        if kind in ("SIGKILL", "SIGSTOP"):
            self.signal(fault, target)
        elif kind == "byte_flip":
            self.flip(fault, target)
        elif kind == "link_drop":
            # Stage placement is chosen by the submission and may be permuted.
            attempt = target["env"]["HERON_ATTEMPT_ID"]
            peers = [self.current(rank, attempt) for rank in fault["link"]]
            if not all(peers):
                raise RuntimeError("partition target cohort not observed")
            partition = Partition(self.obs, peers)
            partition.start(fault["duration_seconds"])
            self.partition = partition
            self.record(fault, peers[0], at_ns=partition.at_ns, effective=False, detail=partition.detail)
        elif kind == "api_cancel":
            started_ns = time.monotonic_ns()
            response = self.cluster.http(f"/v1/jobs/{self.job}/cancel", method="POST")
            self.operations.append({"op": "cancel", "started_ns": started_ns, **response})
            self.record(fault)
        elif kind == "management_delay":
            with self.obs.lock:
                node = next(p["node"] for p in self.obs.processes.values() if p["role"] == "stage"
                            and p["env"].get("HERON_ATTEMPT_ID") == self.rows[-1]["attempt_id"]
                            and p["env"].get("HERON_STAGE") == str(fault["node_of_stage"]))
            set_control(self.cluster.controls, "management", {"node": node, "delay": fault["delay_seconds"],
                                                              "ends": now + fault["window_seconds"]})
            self.record(fault, node=node)
        elif kind == "controller_kill":
            daemon = self.obs.controller()
            if daemon is None or not signal_registered(self.obs, daemon, signal.SIGKILL):
                return
            self.extras["before_kill"] = events
            row = self.record(fault, detail={"pid": daemon["pid"]})
            self.operations.append({"op": "controller_kill", "at_ns": row["at_ns"]})
            self.controller_restart = now + fault["restart_after_seconds"]
        else:
            raise ValueError(f"Unknown fault kind {kind}")
