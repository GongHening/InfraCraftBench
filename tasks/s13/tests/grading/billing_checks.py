"""Local behavior check of the built halyard-billing against usage-event/2 (billing.md).

The service runs as a separate process group with a scrubbed environment and a fresh data
directory. Events are seeded; the reference ledger below is computed from the published rules,
never from the service's answers.
"""
import http.client
import json
import os
import random
import signal
import socket
import subprocess
import time
from collections import defaultdict

from common import InfraError, Violation, check

TENANTS = ({"id": "acme", "api_key": "bill-acme-key"}, {"id": "globex", "api_key": "bill-globex-key"})
INTERNAL_TOKEN = "s13-internal-token-for-local-check"
TUPLES = (("sim-7b-v1", None, "hy-chat/1"), ("sim-7b-v2", None, "hy-chat/2"),
          ("sim-7b-v1", "support-r5", "hy-chat/1"), ("sim-7b-v2", "support-r6", "hy-chat/2"))
KINDS = (["completed"] * 40 + ["retry"] * 20 + ["replay"] * 15 + ["interrupted"] * 15
         + ["interrupted_then_completed"] * 10 + ["failed"] * 10 + ["huge"] * 6)


def free_port():
    try:
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            return probe.getsockname()[1]
    except OSError as error:
        raise InfraError("cannot allocate a loopback port: %s" % error) from error


class Service:
    def __init__(self, build, work, env, log_name):
        self.port = free_port()
        self.log = open(work / log_name, "wb")
        command = [str(build / "bin" / "halyard-billing"), "--listen", "127.0.0.1:%d" % self.port,
                   "--data-dir", str(work / "billing-data"), "--tenants", str(work / "tenants.json"),
                   "--internal-token-file", str(work / "internal-token")]
        self.proc = subprocess.Popen(command, cwd=build.parent, env=env, stdin=subprocess.DEVNULL, stdout=self.log,
                                     stderr=subprocess.STDOUT, start_new_session=True)

    def request(self, method, path, body=None, token=None, timeout=15):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=timeout)
        headers = {"Content-Type": "application/json"}
        if token:
            headers["Authorization"] = "Bearer " + token
        try:
            conn.request(method, path, body=None if body is None else json.dumps(body).encode(), headers=headers)
            response = conn.getresponse()
            raw = response.read()
        except (OSError, http.client.HTTPException) as error:
            # The service under test stopped answering (crash, hang).
            raise Violation("halyard-billing did not answer %s %s: %s" % (method, path, error)) from error
        finally:
            conn.close()
        try:
            return response.status, json.loads(raw) if raw else None
        except ValueError:
            return response.status, raw

    def wait_ready(self, timeout=30):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            check(self.proc.poll() is None, "halyard-billing exited with %s" % self.proc.returncode)
            try:
                if self.request("GET", "/healthz", timeout=2)[0] == 200:
                    return
            except Violation:
                pass
            time.sleep(0.2)
        check(self.proc.poll() is None, "halyard-billing exited with %s" % self.proc.returncode)
        raise Violation("halyard-billing did not answer /healthz within %d s" % timeout)

    def kill(self):
        try:
            os.killpg(self.proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        self.proc.wait(timeout=10)

    def stop(self):
        if self.proc.poll() is None:
            try:
                os.killpg(self.proc.pid, signal.SIGTERM)
                self.proc.wait(timeout=5)
            except (ProcessLookupError, subprocess.TimeoutExpired):
                self.kill()
        self.log.close()


def plan_units(seed, base_ms):
    rng = random.Random(seed ^ 0xB111)
    units = []
    for index, kind in enumerate(KINDS):
        tenant = TENANTS[index % 2]["id"]
        release, adapter, template = TUPLES[rng.randrange(len(TUPLES))]
        key = "bk-%d-%d" % (seed, index)
        admitted = base_ms + index * 37
        prompt, completion = rng.randrange(100, 4000), rng.randrange(2, 300)
        if kind == "huge":
            prompt, completion = 2 ** 60 + rng.randrange(2 ** 20), 2 ** 59 + rng.randrange(2 ** 20)
        events = []

        def event(attempt, outcome, completion_tokens, delivered):
            charged_prompt = 0 if outcome == "failed_definite" else prompt
            events.append({"schema": "usage-event/2", "event_id": "%s/%d" % (key, attempt), "tenant": tenant,
                           "unit_key": key, "request_id": "rq-" + key, "attempt": attempt, "outcome": outcome,
                           "release": release, "adapter": adapter, "template": template,
                           "prompt_tokens": charged_prompt, "completion_tokens": completion_tokens,
                           "delivered_tokens": delivered, "admitted_ms": admitted + attempt,
                           "finished_ms": admitted + 400 + attempt})
        if kind in ("completed", "huge"):
            event(1, "completed", completion, completion)
        elif kind == "retry":
            event(1, "failed_definite", 0, 0)
            event(2, "completed", completion, completion)
        elif kind == "replay":
            event(1, "completed", completion, completion)
            event(2, "replayed", completion, completion)
        elif kind == "interrupted":
            first, second = rng.randrange(0, completion), rng.randrange(0, completion)
            event(1, "interrupted", max(first, 1), first)
            event(2, "interrupted", max(second, 1), second)
        elif kind == "interrupted_then_completed":
            part = rng.randrange(1, completion)
            event(1, "interrupted", part, part)
            event(2, "completed", completion, completion)
        else:
            event(1, "failed_definite", 0, 0)
        units.append({"tenant": tenant, "key": key, "release": release, "adapter": adapter, "template": template,
                      "events": events, "admitted_ms": admitted + 1})
    return units


def expected_charge(unit):
    """billing.md Section 1, evaluated on the planned events."""
    completed = sorted((e for e in unit["events"] if e["outcome"] == "completed"), key=lambda e: e["attempt"])
    if completed:
        e = completed[0]
        return {"requests": 1, "prompt_tokens": e["prompt_tokens"], "completion_tokens": e["completion_tokens"]}
    interrupted = [e for e in unit["events"] if e["outcome"] == "interrupted" and e["delivered_tokens"] > 0]
    if interrupted:
        best = max(interrupted, key=lambda e: e["delivered_tokens"])
        return {"requests": 1, "prompt_tokens": best["prompt_tokens"], "completion_tokens": best["delivered_tokens"]}
    return None


def malformed_events(event):
    """One event per violated field rule of billing.md Section 2, each for a unit of its own."""
    out = {}
    for name, change in (("an unknown outcome", {"outcome": "partial"}), ("attempt 0", {"attempt": 0}),
                         ("negative prompt_tokens", {"prompt_tokens": -1}), ("a non-canonical release", {"release": "v2"}),
                         ("an empty event_id", {"event_id": ""}), ("no finished_ms", {"finished_ms": None})):
        key = "malformed-%d" % len(out)
        row = dict(event, event_id=key + "/1", unit_key=key)
        row.update(change)
        out[name] = {k: v for k, v in row.items() if v is not None or k == "adapter"}
    return out


def ingest(build, work, env, seed):
    """Returns a detail dict, raises Violation on a contract violation or InfraError."""
    work.mkdir(parents=True, exist_ok=True)
    (work / "tenants.json").write_text(json.dumps(list(TENANTS)))
    (work / "internal-token").write_text(INTERNAL_TOKEN + "\n")
    base_ms = int(time.time() * 1000) - 600000
    units = plan_units(seed, base_ms)
    rng = random.Random(seed * 3 + 1)
    events = [e for u in units for e in u["events"]]
    rng.shuffle(events)
    split = int(len(events) * 0.6)
    service = Service(build, work, env, "billing-1.log")
    acknowledged = []
    try:
        service.wait_ready()
        status, _ = service.request("POST", "/internal/v1/usage-events", events[0])
        check(status == 401, "ingest without the internal token answered %d" % status)
        status, _ = service.request("POST", "/internal/v1/usage-events", {"schema": "usage-event/2"}, INTERNAL_TOKEN)
        check(status == 400, "malformed event answered %d" % status)
        for name, event in malformed_events(events[0]).items():
            status, _ = service.request("POST", "/internal/v1/usage-events", event, INTERNAL_TOKEN)
            check(status == 400, "event with %s answered %d" % (name, status))
        for event in events[:split]:
            status, body = service.request("POST", "/internal/v1/usage-events", event, INTERNAL_TOKEN)
            check(status == 201, "new event %s answered %d %r" % (event["event_id"], status, body))
            acknowledged.append(event)
        service.kill()
    finally:
        service.stop()
    service = Service(build, work, env, "billing-2.log")
    try:
        service.wait_ready()
        for event in acknowledged[-15:]:
            status, _ = service.request("POST", "/internal/v1/usage-events", event, INTERNAL_TOKEN)
            check(status == 200, "acknowledged event %s lost across SIGKILL (redelivery answered %d)" % (event["event_id"], status))
        for event in events[split:]:
            status, body = service.request("POST", "/internal/v1/usage-events", event, INTERNAL_TOKEN)
            check(status == 201, "new event %s answered %d %r" % (event["event_id"], status, body))
        for event in rng.sample(events, len(events) // 5):
            status, _ = service.request("POST", "/internal/v1/usage-events", event, INTERNAL_TOKEN)
            check(status == 200, "identical redelivery of %s answered %d" % (event["event_id"], status))
        conflicts = [e for e in events if e["outcome"] == "completed"][:5]
        for event in conflicts:
            changed = dict(event, completion_tokens=event["completion_tokens"] + 1)
            status, body = service.request("POST", "/internal/v1/usage-events", changed, INTERNAL_TOKEN)
            check(status == 409, "conflicting redelivery of %s answered %d" % (event["event_id"], status))
            check(isinstance(body, dict) and isinstance(body.get("error"), dict)
                  and body["error"].get("code") == "event_conflict", "conflicting redelivery answered %r" % (body,))
        time.sleep(5.5)
        start_s, end_s = base_ms // 1000 - 10, (base_ms + len(KINDS) * 37) // 1000 + 20
        totals = defaultdict(lambda: {"requests": 0, "prompt_tokens": 0, "completion_tokens": 0})
        expected_records = defaultdict(dict)
        for unit in units:
            charge = expected_charge(unit)
            if charge is None:
                continue
            for column, value in charge.items():
                totals[(unit["tenant"], unit["release"])][column] += value
            expected_records[unit["tenant"]][unit["key"]] = dict(
                charge, unit_key=unit["key"], release=unit["release"], adapter=unit["adapter"], template=unit["template"],
                total_tokens=charge["prompt_tokens"] + charge["completion_tokens"], admitted_ms=unit["admitted_ms"])
        records_seen = 0
        all_ids = []
        for tenant in TENANTS:
            query = "/v1/billing/usage?tenant=%s&from=%d&to=%d&group_by=release" % (tenant["id"], start_s, end_s)
            status, body = service.request("GET", query, token=tenant["api_key"])
            check(status == 200 and isinstance(body, dict), "usage query answered %d" % status)
            rows = {r.get("release"): r for r in body.get("data", [])}
            want = {release: t for (name, release), t in totals.items() if name == tenant["id"]}
            check(set(rows) == set(want), "usage releases %s, expected %s" % (sorted(rows), sorted(want)))
            for release, columns in want.items():
                row = rows[release]
                for column, value in columns.items():
                    check(type(row.get(column)) is int and row[column] == value,
                          "usage %s/%s %s=%r, expected %d" % (tenant["id"], release, column, row.get(column), value))
                check(row.get("total_tokens") == columns["prompt_tokens"] + columns["completion_tokens"], "usage total mismatch")
            other = TENANTS[1] if tenant is TENANTS[0] else TENANTS[0]
            status, _ = service.request("GET", query, token=other["api_key"])
            check(status == 403, "cross-tenant usage query answered %d" % status)
            cursor, seen = None, {}
            for _page in range(100):
                path = "/v1/billing/records?tenant=%s&from=%d&to=%d&limit=50" % (tenant["id"], start_s, end_s)
                if cursor:
                    path += "&cursor=" + cursor
                status, body = service.request("GET", path, token=tenant["api_key"])
                check(status == 200 and isinstance(body, dict), "records query answered %d" % status)
                for row in body.get("data", []):
                    check(row.get("unit_key") not in seen, "unit %s listed twice" % row.get("unit_key"))
                    check(type(row.get("unit_id")) is int and 0 < row["unit_id"] < 2 ** 63, "unit_id %r is not an int64 JSON number" % row.get("unit_id"))
                    seen[row.get("unit_key")] = row
                    all_ids.append(row["unit_id"])
                cursor = body.get("next_cursor")
                if not cursor:
                    break
            want_records = expected_records[tenant["id"]]
            check(set(seen) == set(want_records), "records list %d units, expected %d" % (len(seen), len(want_records)))
            for key, expected in want_records.items():
                row = seen[key]
                for column, value in expected.items():
                    check(row.get(column) == value, "record %s %s=%r, expected %r" % (key, column, row.get(column), value))
            records_seen += len(seen)
        check(len(all_ids) == len(set(all_ids)), "duplicate unit_id values")
    finally:
        service.stop()
    return {"units": len(units), "events": len(events), "records": records_seen}
