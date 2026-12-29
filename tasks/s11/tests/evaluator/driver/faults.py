"""Inject S11 plan faults through private node-agent and simulated-device controls."""
from __future__ import annotations

import json

from cluster import http
from devices import optional_time, elapsed
import evidence


ENOUGH_SEQUENCES = 4


class Faults:
    def __init__(self, clock, cluster, capture, seed):
        self.clock, self.cluster, self.capture, self.seed = clock, cluster, capture, seed
        self.rows, self.applied, self.disturbed = [], [], set()
        self.sequence_ends = {name: [] for name in cluster.devices}

    def migrate(self, start, specs, tag, recovery_offset_ms):
        """Choose both targets from private device observations, never from submitted telemetry."""
        slow, cut = specs
        clock = self.clock
        clock.wait(start)
        current = [op for op in list(self.capture.ops) if op["status"] == 200 and op["method"] == "GET"]
        doc = json.loads(evidence.b64(max(current, key=lambda x: x["ended_ms"])["body_b64"]))
        receivers = sorted({row["node"] for row in doc["devices"] if row["role"] == "decode"
                            and row["node"] in self.cluster.devices})
        if len(receivers) != 3:
            return  # The signed config and the absence of the trigger are graded.
        threshold = evidence.WORKLOAD.migration_trigger(self.seed)
        # Only the probe is active until recovery traffic starts. Then the
        # receiver's aggregate imports can no longer identify the probe.
        isolated_until = start + recovery_offset_ms
        while clock.now() < isolated_until:
            for name in receivers:
                completed = int(self.cluster.devices[name].tag_stats(tag)["decode_tokens"])
                if completed >= threshold:
                    self.inject(clock.now(), dict(slow, start_ms=0, end_ms=slow["duration_ms"],
                                                  tag=tag, threshold=threshold, observed=completed), node=name)
                    self._cut_receiver(isolated_until, cut, tag,
                                       [other for other in receivers if other != name])
                    return
            clock.wait(clock.now() + 5)

    def _cut_receiver(self, isolated_until, cut, tag, receivers):
        clock = self.clock
        while clock.now() < isolated_until:
            for name in receivers:
                sample = self.cluster.devices[name].stats()
                if int(sample["imports_in_flight"]) > 0:
                    seen = clock.now()
                    clock.wait(seen + cut["delay_ms"])
                    if clock.now() >= isolated_until:
                        return
                    self.inject(clock.now(), dict(cut, start_ms=0, end_ms=cut["duration_ms"],
                                                  tag=tag, observed_ms=seen), node=name)
                    return
            clock.wait(clock.now() + 5)

    def inject(self, start, plan, *, node=None):
        """Apply one fault. If a step fails, the row says from when the device may have been disturbed and
        shows no effect: the checks of this fault are not observed and all others keep their evidence."""
        self.clock.wait(start + plan["start_ms"])
        try:
            name = node or self.choose(plan["target"])
            row = {"id": f"{name}:none", "kind": plan["kind"], "target": name, "factor": plan.get("factor", 1),
                   "start_ms": self.clock.now(), "end_ms": start + plan["end_ms"] if "end_ms" in plan else None,
                   "first_effect_ms": None, "effects": 0, "ready_ms": None, "pid": None}
            self.rows.append(row)
            self.apply(row, plan)
        except Exception as exc:
            with (self.cluster.archive / "fault-errors.log").open("a") as stream:
                stream.write(f"{plan['kind']} {plan['target']}: {type(exc).__name__}: {exc}\n")

    def choose(self, target):
        current = [op for op in list(self.capture.ops) if op["status"] == 200 and op["method"] == "GET"]
        roles = json.loads(evidence.b64(max(current, key=lambda x: x["ended_ms"])["body_b64"]))["devices"]
        if target == "prefill-device":
            return sorted(d["node"] for d in roles if d["role"] == "prefill")[0]
        decoders = sorted(d["node"] for d in roles if d["role"] == "decode")
        if target == "decode-device-seeded":
            return decoders[self.seed % len(decoders)]
        # Placement leaves the choice of the decode device to the service. The device with the most open
        # sequences has enough of them, however the service distributes the streams sent before the fault.
        opened = {name: int(self.cluster.devices[name].stats()["seqs_open"]) for name in decoders}
        name = max(decoders, key=lambda n: (min(opened[n], ENOUGH_SEQUENCES), n not in self.disturbed, opened[n]))
        self.disturbed.add(name)
        return name

    def apply(self, row, plan):
        name, kind = row["target"], row["kind"]
        device = self.cluster.devices[name]
        old_epoch = int(device.stats()["epoch"])
        pid, wipe = None, None
        if kind == "ENGINE_KILL":
            request = json.dumps({"name": "fennel-engine", "signal": "KILL", "group": False}).encode()
            status, _, reply = http(self.cluster.address[name]+":7070", "/grader/signal",
                                    token=self.cluster.agents[name], body=request, method="POST")
            if status != 200:
                raise RuntimeError(f"node agent did not kill PID on {name}: {status}")
            pid = int(json.loads(reply)["pid"])
            if pid <= 0:
                raise RuntimeError(f"node agent did not identify a killed PID on {name}")
            row.update(start_ms=self.clock.now(), pid=pid)
            wipe = device.rpc("Wipe")
            # Wipe reports unload timestamps from the same atomic reset as the sequence loss.
            unloaded_at = [elapsed(self.clock, model["t_unload_ns"]) for model in wipe["unloaded"]]
            if not unloaded_at or min(unloaded_at) < row["start_ms"]:
                raise RuntimeError(f"Wipe had no model unload after the engine kill on {name}")
            self.sequence_ends[name].append({"old_epoch": old_epoch, "kind": kind, "at_ms": min(unloaded_at)})
        if kind in ("LINK_DOWN", "ENGINE_KILL"):
            window = plan["link_down_ms"] if kind == "ENGINE_KILL" else plan["end_ms"] - plan["start_ms"]
            end_ns = self.clock.origin + int((self.clock.now() + window) * 1e6)
            injected = device.rpc("LinkFault", {"kind": "LINK_FAULT_DOWN", "end_ns": end_ns, "label": kind})["fault"]
        else:
            end_ns = 0 if row["end_ms"] is None else self.clock.origin + int(row["end_ms"] * 1e6)
            injected = device.rpc("Inject", {"kind": "FAULT_"+kind, "factor": row["factor"], "end_ns": end_ns, "label": kind})["fault"]
        row.update(id=f"{name}:{injected['id']}", end_ms=optional_time(self.clock, end_ns))
        if kind != "ENGINE_KILL":
            row["start_ms"] = elapsed(self.clock, injected["applied_ns"])
        else:
            row.update(first_effect_ms=min(unloaded_at), effects=len(unloaded_at))
        if kind == "DEVICE_ERROR":
            self.sequence_ends[name].append({"old_epoch": old_epoch, "kind": kind, "at_ms": row["start_ms"]})
        self.applied.append((device, injected["id"], row, old_epoch))
        (self.cluster.archive / (row["id"].replace(":", "-") + "-fault.json")).write_text(
            json.dumps({"request": plan, "reply": injected, "pid": pid, "wipe": wipe}, indent=2))

    def observe(self):
        for device, identity, row, old_epoch in self.applied:
            # The engine kill is witnessed by the agent acknowledgement and the Wipe,
            # even if no RPC reaches the associated link fault during its window.
            if row["kind"] != "ENGINE_KILL":
                observed = device.fault_effect({"id": identity})
                row.update(first_effect_ms=optional_time(self.clock, observed["first_effect_ns"]),
                           effects=int(observed["effects"]))
            if row["kind"] not in ("ENGINE_KILL", "DEVICE_ERROR"):
                continue
            current = device.rpc("ListLoaded", {"include_unloaded": True})
            loads = [item for item in current["item"] if item["release"] == "sim-7b-v1" and int(item["t_load_end_ns"])]
            for sample in self.capture.samples[device.node]:
                t = sample["at_ms"]
                if t <= row["start_ms"] or sample["state"] != 1 or sample["epoch"] == old_epoch:
                    continue
                visible = [item for item in loads if elapsed(self.clock, item["t_load_end_ns"]) <= t
                           and (not int(item["t_unload_ns"]) or t < elapsed(self.clock, item["t_unload_ns"]))]
                candidates = [elapsed(self.clock, item["t_load_end_ns"]) for item in visible]
                if row["kind"] == "DEVICE_ERROR" and candidates:
                    row["ready_ms"] = t
                    break
                newer = [ended for ended in candidates if ended > row["start_ms"]]
                if row["kind"] == "ENGINE_KILL" and newer:
                    row["ready_ms"] = min(newer)
                    break
        return self.rows
