"""Inject S11 plan faults through private node-agent and simulated-device controls."""
from __future__ import annotations

import contextlib
import json

from cluster import http
from devices import optional_time, elapsed
import evidence
from cbtools.runtime import InfraError


ENOUGH_SEQUENCES = 4
# How long a second failure waits for the last interrupted stream to resume, and for the first one.
RESUME_PATIENCE_MS = 3000
RESUME_LIMIT_MS = 20000
# How long after its request the second migration stream may take to be copied for the first time.
COPY_LIMIT_MS = 30000


class Faults:
    def __init__(self, clock, cluster, capture, seed):
        self.clock, self.cluster, self.capture, self.seed = clock, cluster, capture, seed
        self.rows, self.applied, self.disturbed = [], [], set()
        self.sequence_ends = {name: [] for name in cluster.devices}

    def migrate(self, start, specs, tag, recovery_offset_ms):
        """Slow the decoder of the leading stream and cut the link of the first device that it is copied to."""
        slow, cut = specs
        # Only the probe is active until recovery traffic starts. Then the
        # receiver's aggregate imports can no longer identify the probe.
        isolated_until = start + recovery_offset_ms
        copy = self.first_copy(start, slow, tag, isolated_until)
        if copy is None:
            return
        name, seen = copy
        self.clock.wait(seen + cut["delay_ms"])
        if self.clock.now() < isolated_until:
            self.inject(self.clock.now(), dict(cut, start_ms=0, end_ms=cut["duration_ms"], tag=tag,
                                               observed_ms=seen), node=name)

    def abandon(self, start, slow, call, closes):
        """Slow the decoder of a stream that runs alone, and let its client leave during the first copy."""
        copy = self.first_copy(start, slow, call["id"], start + COPY_LIMIT_MS)
        if copy is not None:
            self.clock.wait(copy[1] + call["cancel"]["delay_ms"])
            closes.fire(call["id"])

    def first_copy(self, start, slow, tag, until):
        """Slow the device on which the stream reaches the seeded DECODE count. Returns the first other
        decode device with an import in flight and when it was seen, or None. Both devices come from
        private observations, never from submitted telemetry. A reading that fails is one of many."""
        clock = self.clock
        clock.wait(start)
        decoders = sorted({row["node"] for row in self.devices_listed() if row["role"] == "decode"
                           and row["node"] in self.cluster.devices})
        if len(decoders) != 3:
            return None  # The signed config and the absence of the trigger are graded.
        threshold = evidence.WORKLOAD.migration_trigger(self.seed)
        source = None
        while clock.now() < until:
            with contextlib.suppress(InfraError):
                for name in decoders:
                    device = self.cluster.devices[name]
                    if source is None:
                        completed = int(device.tag_stats(tag)["decode_tokens"])
                        if completed >= threshold:
                            self.inject(clock.now(), dict(slow, start_ms=0, end_ms=slow["duration_ms"], tag=tag,
                                                          threshold=threshold, observed=completed), node=name)
                            source = name
                            break
                    elif name != source and int(device.stats()["imports_in_flight"]) > 0:
                        return name, clock.now()
            clock.wait(clock.now() + 5)
        return None

    def devices_listed(self):
        """The devices of the last serving config that the service answered."""
        current = [op for op in list(self.capture.ops) if op["status"] == 200 and op["method"] == "GET"]
        return json.loads(evidence.b64(max(current, key=lambda x: x["ended_ms"])["body_b64"]))["devices"]

    def inject(self, start, plan, *, node=None, tags=()):
        """Apply one fault, and with "then" a second one on the device that takes over the streams named by
        tags. If a step fails, the row says from when the device may have been disturbed and shows no
        effect: the checks of this fault are not observed and all others keep their evidence."""
        self.clock.wait(start + plan["start_ms"])
        try:
            name = node or self.choose(plan["target"])
            interrupted = self.decoding(name, tags) if "then" in plan else []
            row = {"id": f"{name}:none", "kind": plan["kind"], "target": name, "factor": plan.get("factor", 1),
                   "start_ms": self.clock.now(), "end_ms": start + plan["end_ms"] if "end_ms" in plan else None,
                   "first_effect_ms": None, "effects": 0, "ready_ms": None, "pid": None,
                   "follows": plan.get("follows")}
            self.rows.append(row)
            self.apply(row, plan)
            if interrupted:
                self.follow(row, plan["then"], interrupted)
        except Exception as exc:
            with (self.cluster.archive / "fault-errors.log").open("a") as stream:
                stream.write(f"{plan['kind']} {plan['target']}: {type(exc).__name__}: {exc}\n")

    def decoding(self, name, tags):
        """The streams among tags that have decoded on the device and still have a sequence there."""
        listing = self.cluster.devices[name].rpc("GetTagStats", {"tag": list(tags)})["tag"]
        return [row["tag"] for row in listing if int(row["decode_tokens"]) > 0 and int(row["seqs_open"]) > 0]

    def follow(self, first, plan, interrupted):
        """Fail the device on which most of the interrupted streams have resumed. A reading that fails is one
        of many."""
        others = [name for name in self.cluster.devices if name != first["target"]]
        while (waited := self.clock.now() - first["start_ms"]) < RESUME_LIMIT_MS:
            with contextlib.suppress(InfraError):
                resumed = {name: len(self.decoding(name, interrupted)) for name in others}
                total = sum(resumed.values())
                if total >= len(interrupted) or (total and waited >= RESUME_PATIENCE_MS):
                    relief = max(others, key=resumed.get)
                    self.disturbed.add(relief)
                    self.inject(self.clock.now(), dict(plan, start_ms=0, follows=first["id"]), node=relief)
                    return
            self.clock.wait(self.clock.now() + 20)

    def choose(self, target):
        roles = self.devices_listed()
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
