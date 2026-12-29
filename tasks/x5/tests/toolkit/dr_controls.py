"""Issue and record the evaluator's regional control calls and verified WAN changes."""
from __future__ import annotations

import json
import socket
import time

from case_clients import ObservationUnavailable, REGIONS


class WanControl:
    def __init__(self, port, sink):
        if type(port) is not int or not 1 <= port <= 65535:
            raise ValueError("invalid loopback WAN control port")
        self.port, self.sink = port, sink

    def change(self, link, **changes):
        request = {"link": link, "update": changes}
        with socket.create_connection(("127.0.0.1", self.port), timeout=3) as connection:
            connection.sendall(json.dumps(request).encode() + b"\n")
            with connection.makefile("rb") as stream:
                answer = json.loads(stream.readline())
        if answer.get("link") != link or any(answer.get(key) != value for key, value in changes.items()):
            raise ObservationUnavailable(f"WAN did not acknowledge the requested change for {link}")
        if type(answer.get("at_ns")) is not int:
            raise ObservationUnavailable("WAN did not provide its evaluator-clock time")
        self.sink.append("wan-control.jsonl", {"request": request, "observed": answer})
        return answer


class Geo:
    def __init__(self, client):
        self.client, self.sink, self.operator = client, client.sink, client.keys["operator"]

    def invoke(self, region, method, operation, payload=None):
        return self.client.call(region, "admin", self.operator, method, "/geo/v1/" + operation,
                                payload=payload, name="case-control", timeout_s=5)

    def observe_state(self, region):
        record, response = self.invoke(region, "GET", "status")
        self.sink.append("status_reads.jsonl", {"region": region, "http_id": record["id"]})
        if record["status"] == 200 and record["transport"] is None:
            return record, json.loads(response)
        raise ObservationUnavailable(f"cannot observe control state of {region}: {record['id']}")

    def move(self, source, target, epoch, *, maximum_lag_ms=None, kind="planned"):
        if source == target or {source, target} != set(REGIONS):
            raise ValueError("invalid transfer endpoints")
        if kind not in ("planned", "failback"):
            raise ValueError("invalid direct control operation")
        opcode = "switchover" if kind == "planned" else "failback"
        payload = {"to": target, "expected_epoch": str(epoch)}
        if kind == "planned":
            payload["max_lag_ms"] = maximum_lag_ms
        accepted, response = self.invoke(target, "POST", opcode, payload)
        if accepted["status"] != 202 or accepted["transport"] is not None:
            self.sink.append("failed_transfers.jsonl", {"kind": kind, "request_http_id": accepted["id"],
                                                         "from": source, "to": target})
            raise ObservationUnavailable(f"{opcode} was not accepted: {accepted['id']}")
        protocol = json.loads(response)
        record = {"id": protocol["id"], "kind": kind, "request_http_id": accepted["id"],
                  "poll_http_ids": [], "from": source, "to": target}
        deadline = time.monotonic() + 180
        state = None
        try:
            while time.monotonic() < deadline:
                observed, payload = self.invoke(target, "GET", "switchovers/" + record["id"])
                record["poll_http_ids"].append(observed["id"])
                if observed["status"] == 200 and observed["transport"] is None:
                    state = json.loads(payload)
                    if state["state"] in ("COMPLETED", "ABORTED"):
                        return state
                time.sleep(.5)
        finally:
            self.sink.append("switchovers.jsonl", record)
        raise ObservationUnavailable(f"{opcode} did not reach a terminal state: {accepted['id']}")

    def preflight(self, target, epoch, max_lag_ms, *, observed_lag_ms=None, lag_http_id=None):
        if observed_lag_ms is not None and observed_lag_ms <= max_lag_ms:
            raise ObservationUnavailable("lag precondition was not established before the probe")
        record, _ = self.invoke(target, "POST", "switchover",
                                {"to": target, "expected_epoch": str(epoch), "max_lag_ms": max_lag_ms})
        if observed_lag_ms is None:
            probe = {"name": "stale-epoch", "http_id": record["id"]}
        else:
            probe = {"name": "lag-precondition", "http_id": record["id"], "measured_lag_ms": observed_lag_ms,
                     "max_lag_ms": max_lag_ms, "lag_http_id": lag_http_id}
        self.sink.append("switchover_probes.jsonl", probe)
        return record

    def conflicts(self, region):
        record, response = self.invoke(region, "GET", "conflicts")
        self.sink.append("conflict_reads.jsonl", {"region": region, "http_id": record["id"]})
        if record["status"] == 200 and record["transport"] is None:
            return json.loads(response)["conflicts"]
        raise ObservationUnavailable(f"could not observe {region} conflicts: {record['id']}")

    def resolve(self, region, conflicts, stream):
        for conflict in conflicts:
            if conflict["state"] != "open":
                continue
            identity = conflict["id"]
            action = stream.choice(("discard", "reapply"))
            record, response = self.invoke(region, "POST", "conflicts/" + identity + "/resolve", {"action": action})
            self.sink.append("resolutions.jsonl", {"conflict_id": identity, "action": action, "http_id": record["id"]})
            if record["status"] != 200 or record["transport"] is not None:
                raise ObservationUnavailable(f"could not apply conflict resolution: {record['id']}")
