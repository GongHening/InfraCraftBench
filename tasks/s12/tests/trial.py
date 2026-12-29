"""Observations against the frozen S12 workload."""
import contextlib
import gc
import json

from concurrent.futures import ThreadPoolExecutor
import hashlib
import hmac
import os
from pathlib import Path
import secrets
import subprocess
import sys
import threading
import time
import traceback
from types import SimpleNamespace

import native
from deployment import DeploymentFailure, tear_down
from fleet import DEVICES, MODEL, again, b64, mount, request, write_json

QUIET_S = 30
SELFTEST_WATCHDOG_S = 300
CORRUPT_SEARCH_MS = 3000  # The first request for the corrupted release follows 5 s after the fault.
KILL_MARGIN_MS = 2000  # A service may exit with the peer that is killed just before it.
BODY_LIMIT = 1 << 20


def response_json(raw):
    try:
        return json.loads(raw)
    except (ValueError, UnicodeError):
        return None


def decode_token_events(tokenizer, tokens, stops):
    """Apply the authored tokenizer §6.2 event-per-sample rule."""
    events = []
    with tokenizer.stream([stops] if isinstance(stops, str) else stops) as decoder:
        for index, token in enumerate(tokens):
            if token == tokenizer.eos_id:
                events.append(decoder.finish())
                break
            content = decoder.push(token)
            if index + 1 == len(tokens) and not decoder.stopped:
                content += decoder.finish()
            events.append(content)
    return events


class ChatOracle:
    def __init__(self, salt, plan):
        self.salt = salt
        self.plan = plan
        self.artifacts = {art["release"]: art for row in plan["catalog"] for art in row["artifacts"].values()}
        self.stack = contextlib.ExitStack()
        self.cores = {}

    def run(self, body, release):
        from simaccel_oracle.oracle import Oracle
        if release not in self.cores:
            artifact = self.artifacts.get(release)
            options = {"lora": artifact["lora_id"], "lora_version": artifact["lora_version"]} if artifact else {}
            self.cores[release] = self.stack.enter_context(Oracle(MODEL, self.salt, **options))
        core = self.cores[release]
        params = {name: body[name] for name in ("messages", "max_tokens", "temperature", "top_p", "seed", "stop")
                  if name in body}
        expected = core.run(**params)
        events = decode_token_events(core._v.tok, expected["tokens"], body.get("stop", []))
        if "".join(events) != expected["text"]:
            raise RuntimeError("oracle event reconstruction disagrees with oracle text")
        return {"token_ids": expected["tokens"], "token_events": events,
                "finish_reason": expected["finish_reason"], "prompt_tokens": expected["prompt_tokens"]}

    def close(self):
        self.stack.close()


def select_full_length(plan, fleet):
    """Resolve only the declared prompt variants, with the deployment salt and no SUT input."""
    for _ in range(3):
        try:
            bodies = full_length_bodies(plan, fleet.salt)
        except Exhausted:
            fleet.salt = secrets.token_bytes(16)  # No device has started with the old one.
            continue
        for item in plan["calls"]:
            if item["id"] in bodies:
                item["body"] = bodies[item["id"]]
        return
    raise RuntimeError("no deployment salt gives every full-length prompt")


class Exhausted(Exception):
    """No variant of a prompt decodes to its full length under this salt."""


def full_length_bodies(plan, salt):
    from evidence import WORKLOAD
    oracle = ChatOracle(salt, plan)
    bodies = {}
    try:
        for item in plan["calls"]:
            if not item.get("full_length"):
                continue
            name, tenant = item["adapter_ref"], item["tenant"]
            adapter = next(a for a in plan["catalog"] if (a["name"], a["tenant"]) == (name, tenant))
            version = "1" if item["case"] == "resident-stream" else "2"
            release = adapter["artifacts"][version]["release"]
            for variant in range(WORKLOAD.STREAM_VARIANTS):
                body = WORKLOAD.stream_variant(item["body"], variant)
                expected = oracle.run(body, release)
                if expected["finish_reason"] == "length" and len(expected["token_ids"]) == body["max_tokens"]:
                    bodies[item["id"]] = body
                    break
            else:
                raise Exhausted(item["id"])
    finally:
        oracle.close()
    return bodies


def raw_body(value):
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode()


class Clock:
    def __init__(self):
        before = time.monotonic_ns()
        epoch = time.time_ns()
        after = time.monotonic_ns()
        self.origin = (before + after) // 2
        self.epoch_ms = epoch // 1_000_000
        # The bracket includes scheduling delay during the wall-clock read.
        # It estimates epoch mapping uncertainty, not a device/client offset.
        self.error_ms = (after - before) / 2_000_000 + 1

    def ns(self, value):
        return (value - self.origin) / 1_000_000

    def now(self):
        return self.ns(time.monotonic_ns())

    def at(self, elapsed_ms):
        while (remaining := (elapsed_ms - self.now()) / 1000) > 0:
            time.sleep(remaining)


def wire_row(internal, clock):
    ended_ns = internal["ended_ns"] or time.monotonic_ns()  # The capture ended before the exchange.
    return {
        "id": internal["id"], "logical_id": internal["logical_id"], "attempt": internal["attempt"],
        "method": internal["method"], "path": internal["path"], "headers": internal["headers"],
        "request_body_b64": internal["request_body_b64"], "sent_ms": clock.ns(internal["sent_ns"]),
        "status": internal["status"], "response_headers": internal["response_headers"],
        "headers_ms": clock.ns(internal["headers_ns"]) if internal["headers_ns"] is not None else None,
        "body_b64": b64(internal["response"]),
        "chunks": [[clock.ns(stamp), end] for stamp, end in internal["chunks"]],
        "ended_ms": clock.ns(ended_ns), "client_closed": internal["client_closed"],
    }


class Trial:
    def __init__(self, fleet, plan, keys, catalog, sdk):
        self.fleet = fleet
        self.plan = plan
        self.keys = keys
        self.catalog = catalog
        self.by_release = {row["release"]: row for row in catalog}
        self.by_version = {(row["tenant"], row["name"], row["version"]): row for row in catalog}
        self.sdk = sdk
        self.clock = Clock()
        self.calls = []
        self.admin_ops = []
        self.usage = []
        self.wire = []
        self.faults = []
        self.raw_faults = []
        self.metrics = []
        self.probes = []
        self.snapshots = []
        self.snapshot_samples = []
        self.epochs = {node: [] for node in DEVICES}
        self.process_samples = []
        self.corrupt = None
        self.errors = []
        # Only the two dependent waves of the full-slot case use barriers.
        # Keep all unrelated dispatch on the original open-loop schedule.
        self.resident_content = {c["id"]: threading.Event() for c in plan["calls"]
                                 if c["case"] == "resident-stream"}
        self.promotions = {op["id"]: threading.Event() for op in plan["admin"]
                           if op.get("case") == "switch-latest"}

    def headers(self, tenant, auth=None):
        return {"authorization": "Bearer " + (auth or self.keys[tenant]), "content-type": "application/json"}

    def call(self, item):
        clock = self.clock
        if item["case"] == "urgent-stream":
            for promotion in self.promotions.values():
                promotion.wait()
        started = clock.now()
        identifier = item["id"]
        call = {
            "id": identifier, "plan_id": identifier, "phase": item["phase"], "case": item["case"],
            "client": item["client"], "tenant": item["tenant"], "adapter_ref": item["adapter_ref"],
            "body": item["body"], "request_id": item["request_id"], "key": item["key"],
            "timeout_ms": item["timeout_ms"], "scheduled_ms": item["at_ms"], "started_ms": started,
            "sdk_result": None, "abandoned": False, "substituted": False, "oracle": {"candidates": {}},
        }
        try:
            if item.get("substitute"):
                if not self.corrupt:
                    raise RuntimeError("no eligible corruption target was captured")
                name = self.corrupt["name"]
                call.update(tenant=self.corrupt["tenant"], adapter_ref=name,
                            body={**item["body"], "adapter": name}, substituted=True)
            if call["client"] == "http":
                headers = self.headers(call["tenant"], auth=item.get("auth"))
                headers["x-juniper-request-id"] = call["request_id"]
                if call["key"] is not None:
                    headers["idempotency-key"] = call["key"]
                raw = raw_body(call["body"])
                path = "/v1/chat/completions"
                capture = request(self.fleet.router, "POST", path, headers, raw,
                                  timeout=call["timeout_ms"] / 1000, chunks=True, abandon=item.get("abandon_after"),
                                  first_content=self.resident_content.get(identifier))
                capture.update(id=identifier + ".1", logical_id=identifier, attempt=1,
                               method="POST", path=path, headers=headers, request_body_b64=b64(raw))
                self.wire.append(wire_row(capture, clock))
                call["abandoned"] = capture["client_closed"]
            else:
                call["sdk_result"] = self.sdk.chat(call)
        finally:
            call["finished_ms"] = clock.now()
            self.calls.append(call)

    def usage_query(self, item):
        clock = self.clock
        started = clock.now()
        start = clock.epoch_ms // 1000 - 60
        end = int((clock.epoch_ms + started) // 1000)
        client = item.get("client", "http")
        sdk_result = None
        identifier = item["id"]
        if client == "http":
            observation = request(self.fleet.router, "GET", f"/v1/usage/adapters?from={start}&to={end}",
                                  self.headers(item["tenant"]))
        else:
            sdk_result = self.sdk.usage(item, start, end)
            with self.sdk.proxy.lock:
                attempts = self.sdk.proxy.attempts.get(identifier, ())
                observation = attempts[-1] if attempts else None
            if observation is None:  # The SDK sent nothing.
                now = time.monotonic_ns()
                observation = {"sent_ns": now, "ended_ns": now, "status": 0, "response": b""}
        self.usage.append({
            "id": identifier, "plan_id": identifier, "tenant": item["tenant"], "client": client,
            "from": start, "to": end, "sent_ms": clock.ns(observation["sent_ns"]),
            "ended_ms": clock.ns(observation["ended_ns"] or time.monotonic_ns()), "status": observation["status"],
            "body_b64": b64(observation["response"]), "sdk_result": sdk_result,
        })

    def admin(self, item):
        clock = self.clock
        kind = item["kind"]
        if kind == "usage":
            self.usage_query(item)
            return
        identifier = item["id"]
        if identifier in self.promotions:
            for resident in self.resident_content.values():
                resident.wait()
        name = item["name"]
        version = item["version"]
        value = item["body"]
        path = "/v1/adapters" + ("/" + name if name is not None else "")
        if kind == "publish":
            value = {**value, "manifest_sha256": self.by_release[value["release"]]["manifest_sha256"]}
        if kind in ("publish", "delete"):
            path += f"/versions/{version}"
        if kind == "alias":
            path += "/aliases/latest"
        if kind in ("pin", "unpin"):
            path += "/pin"
        method = ("PUT" if kind in ("publish", "alias", "pin") else
                  "DELETE" if kind in ("delete", "unpin") else "GET")
        response = request(self.fleet.router, method, path, self.headers(item["tenant"]), value, timeout=30)
        self.admin_ops.append({
            "id": identifier, "plan_id": identifier, "phase": item["phase"], "kind": kind,
            "tenant": item["tenant"], "name": name, "version": version, "body": value,
            "case": item.get("case"), "race": item.get("race"),
            "sent_ms": clock.ns(response["sent_ns"]), "ended_ms": clock.ns(response["ended_ns"]),
            "status": response["status"], "response_b64": b64(response["response"]),
        })

    def sample_epochs(self):
        for node in DEVICES:
            try:
                self.epochs[node].append(native.sample(self.fleet, node, self.clock))
            except Exception as error:  # The counters are cumulative, so the next sample covers the gap.
                self.errors.append({"channel": "epochs", "error": f"{node}: {error}"})

    def scrape(self):
        for service, node, label, address in [
            ("router", "ctl", self.fleet.owners["ctl"], self.fleet.router),
            *(("engine", node, self.fleet.owners[node], self.fleet.engines[node]) for node in DEVICES),
        ]:
            observation = request(address, "GET", "/metrics", timeout=2)
            self.metrics.append(dict(service=service, node=node, address=f"{address[0]}:{address[1]}",
                                     at_ms=self.clock.ns(observation["sent_ns"]),
                                     process_started_ms=self.clock.ns(self.fleet.starts[label]["start_ns"]),
                                     status=observation["status"], body_b64=b64(observation["response"])))

    def digest_from_ms(self):
        """Adapter digests belong only to snapshots taken at least 60 s after the CORRUPT fault (and the
        final snapshot, which is later still); the task README states this rule of the evidence."""
        corrupt = self.plan["windows"]["corrupt_at"]
        actual = [row["started_ms"] for row in self.faults if row["kind"] == "CORRUPT"]
        return max([corrupt, *actual]) + 60000

    def snapshot(self, reason):
        observations = again(self.fleet.volume_snapshot)
        threshold = self.digest_from_ms()
        for node, record in observations.items():
            started = self.clock.ns(record["started_ns"])
            ended = self.clock.ns(record["ended_ns"])
            if started < threshold:
                # The observer still hashes every file to keep its verified digest cache warm.
                record["files"] = [{**row, "sha256": None} for row in record["files"]]
            self.snapshots.append({"node": node, "at_ms": started, "reason": reason, "files": record["files"]})
            self.snapshot_samples.append({"node": node, "started_ms": started, "ended_ms": ended,
                                          "files": len(record["files"]), "reason": reason,
                                          "digests": sum(row["sha256"] is not None for row in record["files"])})

    def sample_processes(self):
        started = self.clock.now()
        processes = self.fleet.process_sample()
        self.process_samples.append({"at_ms": started, "ended_ms": self.clock.now(), "processes": processes})

    def service_outages(self):
        """Spans in which a service that ran at the start of the trial was down although nobody killed it."""
        outages, current = [], {}
        for sample in sorted(self.process_samples, key=lambda row: row["at_ms"]):
            running = {row["service"]: row["state"]["Running"] for row in sample["processes"]}
            if not current:
                current = {label: None for label, up in running.items() if up}
            for label, row in current.items():
                if running.get(label, True):
                    current[label] = None
                elif row is None:
                    # The state was read somewhere between the two times of the sample.
                    current[label] = {"node": self.fleet.starts[label]["node"], "service": label,
                                      "from_ms": sample["ended_ms"], "until_ms": sample["at_ms"]}
                    outages.append(current[label])
                else:
                    row["until_ms"] = sample["at_ms"]

        def killed(row):
            runs = [run for run in self.fleet.processes if run["service"] == row["service"]]
            return any(old["kill_ns"] is not None and self.clock.ns(old["kill_ns"]) - KILL_MARGIN_MS <= row["from_ms"]
                       and row["until_ms"] <= self.clock.ns(new["seen_ns"]) + KILL_MARGIN_MS for old, new in zip(runs, runs[1:]))

        return [row for row in outages if not killed(row)]

    def probe(self, identifier, tenant, method, path, value=None, headers=None, adapter=None, version=None):
        """One request after the captured trial, to an operator route or with an input that is refused."""
        for _ in range(3):
            row = request(self.fleet.router, method, path, {**self.headers(tenant), **(headers or {})}, value, timeout=30)
            if row["status"]:
                break  # A refusal of an unread body can be lost with the connection.
        self.probes.append({
            "id": identifier, "tenant": tenant, "method": method, "path": path, "adapter": adapter, "version": version,
            "sent_ms": self.clock.ns(row["sent_ns"]), "ended_ms": self.clock.ns(row["ended_ns"]), "status": row["status"],
            "response_headers": row["response_headers"], "response_b64": b64(row["response"]), "tagged": None})
        return self.probes[-1]

    def run_probes(self):
        from evidence import WORKLOAD
        from predicates import alias_states, delete_times, ok
        chat = "/v1/chat/completions"
        body = {"model": MODEL, "messages": [{"role": "user", "content": "x"}], "max_tokens": 4}
        self.probe("bad-idempotency-key", "acme", "POST", chat, body, {"idempotency-key": "not allowed"})
        self.probe("request-id-sys", "acme", "POST", chat, body, {"x-juniper-request-id": "sys:probe"})
        self.probe("request-id-spec", "acme", "POST", chat, body, {"x-juniper-request-id": "spec:probe"})
        body["messages"][0]["content"] = "x" * (BODY_LIMIT + 1 - len(raw_body(body)) + 1)
        self.probe("body-over-limit", "acme", "POST", chat, raw_body(body))
        body["messages"][0]["content"] = "x"
        generated = self.probe("generated-request-id", "acme", "POST", chat, body)
        tag = generated["response_headers"].get("x-juniper-request-id")
        for node in DEVICES:
            self.fleet.rpc(node, "RotateLogs")
        generated["tagged"] = any(tag in native.tagged(device.events).values() for device in self.fleet.devices.values())

        now = int(time.time())
        for identifier, window in (("usage-empty-window", f"from={now}&to={now}"),
                                   ("usage-reversed-window", f"from={now}&to={now - 60}"),
                                   ("usage-long-window", f"from={now - 2678401}&to={now}")):
            self.probe(identifier, "birch", "GET", "/v1/usage/adapters?" + window)

        for tenant in WORKLOAD.TENANTS:
            self.probe("catalog-" + tenant, tenant, "GET", "/v1/adapters")

        ops = SimpleNamespace(ops=sorted(self.admin_ops, key=lambda op: op["sent_ms"]))
        deleted = delete_times(ops)
        published = {(op["tenant"], op["name"], op["version"]) for op in ops.ops if op["kind"] == "publish" and ok(op)}
        unknown = "never-published"
        if deleted:
            tenant, name, version = min(deleted)
            path = f"/v1/adapters/{name}"
            art = self.by_version[(tenant, name, version)]
            artifact = {"release": art["release"], "blob_prefix": art["blob_prefix"],
                        "manifest_sha256": art["manifest_sha256"], "base_model": MODEL}
            self.probe("admin-name", tenant, "PUT", "/v1/adapters/Not_A_Name/versions/1", artifact)
            self.probe("admin-version", tenant, "PUT", path + "/versions/01", artifact)
            self.probe("unpublished-version", tenant, "POST", chat, {**body, "adapter": f"{name}@999999"})
            self.probe("pin-unknown-adapter", tenant, "PUT", f"/v1/adapters/{unknown}/pin", {"version": 1})
            self.probe("unpin-unknown-adapter", tenant, "DELETE", f"/v1/adapters/{unknown}/pin")
            self.probe("pin-unknown-version", tenant, "PUT", path + "/pin", {"version": 999999})
            self.probe("pin-deleted-version", tenant, "PUT", path + "/pin", {"version": version})
            self.probe("pins-after-refusals", tenant, "GET", path, adapter=name)
        for op in ops.ops:
            # The selftest follows and uses acme, so the pin and the delete go to another tenant.
            if op["kind"] != "publish" or op["phase"] != "alias-churn" or not ok(op) or op["tenant"] == "acme":
                continue
            tenant, name = op["tenant"], op["name"]
            latest = alias_states(ops, tenant, name)[-1][2]
            old = next((v for v in (1, 2, 3) if v != latest and (tenant, name, v) in published
                        and (tenant, name, v) not in deleted), None)
            if old is None:
                continue
            path = f"/v1/adapters/{name}"
            for identifier, method, route, value, version in (
                    ("pin-latest", "PUT", path + "/pin", {"version": latest}, latest),
                    ("pin-latest-shown", "GET", path, None, latest),
                    ("unpin", "DELETE", path + "/pin", None, None),
                    ("unpin-shown", "GET", path, None, None),
                    ("pin-old", "PUT", path + "/pin", {"version": old}, old),
                    ("pin-old-shown", "GET", path, None, old),
                    ("delete-pinned", "DELETE", f"{path}/versions/{old}", None, old),
                    ("delete-pinned-shown", "GET", path, None, None)):
                self.probe(identifier, tenant, method, route, value, adapter=name, version=version)
            break

    def problems(self):
        """Errors that leave a gap in the evidence, by the channel that lacks the observations."""
        if not self.process_samples or max(row["at_ms"] for row in self.process_samples) < self.plan["windows"]["capture_end"] - 10000:
            self.errors.append({"channel": "services", "error": "no process samples at the end of the trial"})
        # A missed epoch, process or metrics sample leaves no gap: the predicates state the coverage they need.
        return [{"channel": row["channel"], "error": row["error"]} for row in self.errors
                if row["channel"] not in ("epochs", "processes", "metrics")]

    def corrupt_adapter(self, candidates):
        deadline = self.clock.now() + CORRUPT_SEARCH_MS
        while True:
            try:
                found = self.corrupt_first(candidates)
                if found:
                    return found
                error = RuntimeError("no complete unloaded cache directory from the corruption candidate set")
            except (OSError, ValueError, subprocess.SubprocessError) as failed:
                error = failed
            if self.corrupt or self.clock.now() >= deadline:
                raise error
            time.sleep(0.25)

    def corrupt_first(self, candidates):
        fleet = self.fleet
        with ThreadPoolExecutor(max_workers=len(DEVICES)) as pool:
            loaded = dict(zip(DEVICES, pool.map(lambda node: fleet.rpc(node, "ListLoaded"), DEVICES)))
        resident = {art["release"] for device in loaded.values() for art in device["item"]}
        for tenant, name in candidates:
            moves = [op for op in list(self.admin_ops) if op["status"] == 200 and
                     (op["tenant"], op["name"], op["kind"]) == (tenant, name, "alias")]
            upto = max(moves, key=lambda row: row["ended_ms"]) if moves else None
            version = upto["version"] if upto else 1
            item = self.by_version.get((tenant, name, version))
            if item is None or item["release"] in resident:
                continue
            for node, device in fleet.devices.items():
                directory = device.data / "juniper" / "adapters" / item["release"]
                file = directory / "adapter-0000.bin"
                if not (directory / "MANIFEST.json").is_file() or not file.is_file():
                    continue
                files_for_node = next((snap for snap in reversed(self.snapshots) if snap["node"] == node), None)
                if files_for_node is None or not any(row["path"] == f"juniper/adapters/{item['release']}/MANIFEST.json"
                                                     for row in files_for_node["files"]):
                    continue
                offset = self.plan["seed"] % item["files"][0]["bytes"]
                # Only this evaluator-owned trial artifact is writable in the fault helper.
                started = self.clock.now()
                helper = fleet.name("fault-corrupt")
                patch = (
                    "import os, stat, sys\n"
                    "directory = os.open('/trial-volume', os.O_DIRECTORY | os.O_NOFOLLOW)\n"
                    "for component in ('juniper', 'adapters', sys.argv[1]):\n"
                    "    assert component and '/' not in component and component not in ('.', '..')\n"
                    "    parent = directory\n"
                    "    directory = os.open(component, os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)\n"
                    "    os.close(parent)\n"
                    "fd = os.open('adapter-0000.bin', os.O_RDWR | os.O_NOFOLLOW, dir_fd=directory)\n"
                    "info = os.fstat(fd)\n"
                    "assert stat.S_ISREG(info.st_mode) and info.st_nlink == 1\n"
                    "offset = int(sys.argv[2])\n"
                    "byte = os.pread(fd, 1, offset)\n"
                    "assert len(byte) == 1\n"
                    "os.pwrite(fd, bytes([byte[0] ^ 1]), offset)\n"
                    "os.fsync(fd)\n"
                    "os.close(fd)\n"
                    "os.close(directory)\n"
                )
                self.corrupt = item  # From here on a failure may have changed the file, so there is no second try.
                fleet.cli("run", "--rm", "--name", helper, "--network", "none", "--read-only",
                          "--cap-drop", "ALL", "--cap-add", "DAC_OVERRIDE", "--security-opt", "no-new-privileges",
                          "--label", f"org.infracraftbench.run={fleet.run_id}", "--label", "org.infracraftbench.role=fault",
                          *mount(device.data, "/trial-volume", True), fleet.image,
                          "python3", "-c", patch, item["release"], str(offset), timeout=10)
                self.raw_faults.append({"kind": "corrupt-target-search", "loaded": loaded})
                return node, started, {"release": item["release"], "path": file.relative_to(device.data).as_posix(),
                                       "offset": offset}
        return None

    def fault(self, item):
        identifier, kind, target = item["id"], item["kind"], item["target"]
        fleet, clock = self.fleet, self.clock
        detail, started = {}, clock.now()
        ended = None
        if kind == "SLOW":
            under = fleet.rpc(target, "Inject", {
                "kind": "FAULT_SLOW", "factor": item["factor"],
                "end_ns": str(clock.origin + item["until_ms"] * 1_000_000), "label": identifier,
            })
            assert_rpc(under)
            raw = under["fault"]
            self.raw_faults.append({"id": identifier, "reply": under})
            detail = {"factor": item["factor"], "native_id": raw["id"]}
            started = clock.ns(int(raw["applied_ns"]))
            clock.at(item["until_ms"] + 100)
            reported = fleet.rpc(target, "ListFaults", {"include_ended": True})
            assert_rpc(reported)
            self.raw_faults.append({"id": identifier, "end_reply": reported})
            record = next(row for row in reported["fault"] if row["id"] == raw["id"])
            ended = clock.ns(int(record["ended_ns"]))
        elif kind == "CORRUPT":
            target, started, detail = self.corrupt_adapter(item["candidates"])
            ended = clock.now()
        elif kind == "RESET":
            counts = native.active_counts(fleet, time.monotonic_ns())
            target = min(counts, key=lambda node: (-counts[node], node))
            reply = fleet.rpc(target, "Reset", public=True)
            assert_rpc(reply)
            ended = clock.now()
            detail = {"open_sequences": counts, "device_ms": ended, "epoch": reply["epoch"]}
            self.raw_faults.append({"id": identifier, "reply": reply})
        elif kind == "ENGINE_KILL":
            label = fleet.owners[target]
            pid = fleet.kill(label)
            fleet.restart(label, target)
            ended = clock.now()
            detail = {"pid": pid, "service": target, "label": label}
        elif kind == "NODE_DOWN":
            labels = list(fleet.services[target].values())
            try:
                killed = {label: fleet.kill(label) for label in labels}
                reply = fleet.rpc(target, "Wipe")
                assert_rpc(reply)
                owner = fleet.owners[target]
                detail = {"pid": killed[owner], "service": target, "label": owner, "killed": killed,
                          "device_ms": clock.ns(int(reply["t_ns"])), "epoch": reply["epoch"]}
                self.raw_faults.append({"id": identifier, "reply": reply})
                clock.at(item["until_ms"])
            finally:
                # The later phases need the node also when this fault failed.
                for label in labels:
                    fleet.restart(label, target)
            ended = clock.now()
        elif kind == "SERVICE_KILL":
            services = fleet.services["ctl"]
            index = int(identifier.rsplit("-", 1)[1])
            names = sorted(services)
            # There are three authored windows. Cycle short lists and
            # disrupt any remaining services serially in the last window.
            selected = names[2:] if index == 2 and len(names) > 3 else [names[index % len(names)]]
            disruptions = []
            for name in selected:
                label = services[name]
                pid = fleet.kill(label)
                fleet.restart(label, "ctl")
                disruptions.append({"pid": pid, "service": name, "label": label})
            ended = clock.now()
            detail = dict(disruptions[0], disruptions=disruptions)
        else:
            raise ValueError(f"unsupported S12 fault {kind}")
        self.faults.append({"id": identifier, "plan_id": identifier, "kind": kind, "target": target,
                            "started_ms": started, "ended_ms": ended, "detail": detail})

    @staticmethod
    def channel(handler, argument):
        if handler == "fault":
            return "fault:" + argument["kind"]
        if handler in ("call", "admin"):
            if argument.get("kind") == "usage":
                return "usage"
            if argument.get("substitute"):
                return "fault:CORRUPT"
            return ("calls:" if handler == "call" else "admin:") + argument["phase"]
        return {"sample_processes": "processes", "sample_epochs": "epochs", "scrape": "metrics",
                "snapshot": "volumes"}[handler]

    def guarded(self, fn, argument=None):
        try:
            if argument is None:
                fn()
            else:
                fn(argument)
        except Exception as error:
            self.errors.append({"channel": self.channel(fn.__name__, argument), "argument": argument,
                                "error": f"{type(error).__name__}: {error}", "traceback": traceback.format_exc()})
        finally:
            # Never strand workers on a failed or malformed response. The witness
            # must still contain 32 live streams and 32 correct CAS replies.
            if isinstance(argument, dict):
                for signals in (self.resident_content, self.promotions):
                    signal = signals.get(argument.get("id"))
                    if signal is not None:
                        signal.set()

    def execute(self):
        windows = self.plan["windows"]
        tasks = [*( (item["at_ms"], "request", self.call, item) for item in self.plan["calls"]),
                 *( (item["at_ms"], "request", self.admin, item) for item in self.plan["admin"]),
                 *( (item["at_ms"], "fault", self.fault, item) for item in self.plan["faults"])]
        end = windows["capture_end"]
        for at in range(0, end + 1, 1000):
            tasks.append((at, "process", self.sample_processes, None))
        for at in range(0, end + 1, 500):
            tasks.append((at, "epoch", self.sample_epochs, None))
        for at in sorted(set(range(0, end + 1, 30000)) | {58000, 1280000, 1292000, 1312000}):
            tasks.append((at, "metrics", self.scrape, None))
        for at in set(range(0, end + 1, 30000)) | {1290000}:
            tasks.append((at, "volume", self.snapshot, "final" if at == 1290000 else "periodic"))
        for event in self.plan["faults"]:
            tasks.append((event["at_ms"] + 2000, "volume", self.snapshot, event["id"]))
        sizes = {"request": 512, "fault": 2, "metrics": 1, "epoch": 1, "volume": 2, "process": 1}
        schedule = sorted(tasks, key=lambda row: row[0])
        prior_affinity = os.sched_getaffinity(0)
        was_gc_enabled = gc.isenabled()
        prior_switch = sys.getswitchinterval()
        if was_gc_enabled:
            gc.collect()
            gc.disable()
        sys.setswitchinterval(0.001)
        try:
            with contextlib.ExitStack() as stack:
                pools = {name: stack.enter_context(ThreadPoolExecutor(
                            max_workers=size, thread_name_prefix="s12-" + name,
                            initializer=os.sched_setaffinity, initargs=(0, self.fleet.collector_cpus)))
                         for name, size in sizes.items()}
                warm = threading.Barrier(129, timeout=20)
                ready = [pools["request"].submit(warm.wait) for _ in range(128)]
                warm.wait()
                for future in ready:
                    future.result()
                os.sched_setaffinity(0, self.fleet.dispatch_cpus)
                self.clock = Clock()
                for at, channel, fn, arg in schedule:
                    self.clock.at(at)
                    pools[channel].submit(self.guarded, fn, arg)
        finally:
            os.sched_setaffinity(0, prior_affinity)
            sys.setswitchinterval(prior_switch)
            if was_gc_enabled:
                gc.enable()
        for group in self.sdk.proxy.attempts.values():
            for captured in group:
                if captured["logical_id"] in {op["id"] for op in self.usage}:
                    continue
                self.wire.append(wire_row(captured, self.clock))
        self.epochs = {node: sorted(values, key=lambda row: row["at_ms"]) for node, values in self.epochs.items()}
        self.capture_end = max(self.clock.now(), end)
        self.device_evidence, unreadable = native.capture(self.fleet, self.clock, self.faults, self.epochs, self.capture_end)
        self.errors.extend({"channel": "device:" + node, "error": error} for node, error in unreadable.items())
        write_json(self.fleet.root / "fault-observations.json", self.raw_faults)
        write_json(self.fleet.root / "process-observations.json", self.process_samples)
        write_json(self.fleet.root / "volume-observations.json", self.snapshot_samples)
        write_json(self.fleet.root / "unmatched-sdk-attempts.json", [
            wire_row(item, self.clock) for item in self.sdk.proxy.unmatched])

    def score_input(self, deployment, topology):
        from evidence import CHANNELS, canonical, parse_ref
        from predicates import alias_states
        oracle = ChatOracle(self.fleet.salt, self.plan)
        alias = {}
        try:
            for call in self.calls:
                body = call["body"]
                if body.get("model") != MODEL or call["case"] in {"auth", "invalid"}:
                    continue
                if call["adapter_ref"] is None:
                    releases = {"base"}
                else:
                    parsed = parse_ref(call["adapter_ref"])
                    if parsed is None:
                        continue
                    name, version = parsed
                    if version == "latest":
                        key = (call["tenant"], name)
                        if key not in alias:
                            alias[key] = alias_states(SimpleNamespace(ops=self.admin_ops), *key)
                        versions = {v for begin, end, v in alias[key]
                                    if begin <= call["finished_ms"] + 5000 and end >= call["scheduled_ms"] - 5000}
                    else:
                        versions = {int(version)}
                    releases = {item["release"] for v in versions
                                if (item := self.by_version.get((call["tenant"], name, v)))}
                for release in sorted(releases):
                    call["oracle"]["candidates"][release] = oracle.run(body, release)
        finally:
            oracle.close()
        clock = self.clock
        # Preserve the signed schema's engine identifiers (d1..d4). Helpers
        # retain distinct service labels and cannot count as engine restarts.
        engines = {self.fleet.owners[node]: node for node in DEVICES}
        processes = [dict(node=row["node"], service=engines.get(row["service"], row["service"]), pid=row["pid"],
                          started_ms=clock.ns(row["start_ns"]),
                          exited_ms=clock.ns(row["exit_ns"]) if row["exit_ns"] is not None else None,
                          exit=row["exit"]) for row in self.fleet.processes]
        run = dict(seed=self.plan["seed"], plan="juniper-v2", epoch_ms=clock.epoch_ms,
                   clock_offset_error_ms=clock.error_ms, capture_begin_ms=0, capture_end_ms=self.capture_end,
                   topology=topology, deployment=deployment, catalog=self.catalog, admin_ops=self.admin_ops,
                   calls=self.calls, wire=self.wire, devices=self.device_evidence, faults=self.faults,
                   processes=processes, usage_queries=self.usage, metrics_scrapes=self.metrics,
                   volume_snapshots=self.snapshots, probes=self.probes, service_outages=self.service_outages(),
                   collector_errors=self.problems())
        channels = {name: run[name] for name in CHANNELS}
        channels.update({"device:" + node: data for node, data in self.device_evidence.items()})
        run["channel_seals"] = {name: {
            "records": len(value) if isinstance(value, list) else 1,
            "sha256": hashlib.sha256(canonical(value)).hexdigest(),
            "dropped": value["log_dropped"] if name.startswith("device:") else 0,
        } for name, value in channels.items()}
        return run


def assert_rpc(reply):
    status = reply["status"]
    if status.get("code") not in {"OK", "STATUS_OK", 0}:
        raise RuntimeError(f"SimAccel RPC failed: {status}")


def setup_metadata(fleet):
    topology = [{"name": "ctl", "cpus": 2, "mem_mb": 6144, "data_volume_bytes": 8 * 2**30, "device": None}]
    for index, node in enumerate(DEVICES):
        public = fleet.rpc(node, "GetDeviceInfo", public=True)
        admin = fleet.rpc(node, "GetAdminInfo")
        assert_rpc(public)
        assert_rpc(admin)
        if not {"lora", "weights_from_data"}.issubset(public["capabilities"]):
            raise RuntimeError(f"{node} lacks the public S12 capabilities")
        if public["device_index"] != index or admin["salt_kind"] != "SALT_KIND_RUN":
            raise RuntimeError(f"{node} lacks its assigned device index or private startup proof: {admin['salt_kind']}")
        version = public["interface_version"]
        write_json(fleet.root / node / "device-info.json", {"public": public, "admin": admin})
        topology.append({"name": node, "cpus": 2, "mem_mb": 6144, "data_volume_bytes": 8 * 2**30,
                         "device": {"simaccel_version": f"{version['major']}.{version['minor']}",
                                    "hbm_bytes": int(public["hbm_bytes"]), "lora_slots": int(admin["lora_slots"]),
                                    "available_loras": len(public["available_loras"]),
                                    "device_uid": fleet.containers["device-" + node]}})
    return topology, fleet.endpoints


def selftest(fleet, endpoints, key):
    from fleet import writable
    directory = writable(fleet.root / "selftest")
    inputs = fleet.root / "endpoints.json"
    write_json(inputs, endpoints)
    label = "selftest"
    name = fleet.container(label, label, [
        "bash", "/submission/selftest.sh", "--endpoints", "/endpoints.json", "--out", "/results/junit.xml",
    ], [*mount(fleet.built, "/submission"), *mount(inputs, "/endpoints.json"),
        *mount(directory, "/results", True)], env={"JUNIPER_SELFTEST_API_KEY": key})
    try:
        code = int(fleet.cli("wait", name, timeout=SELFTEST_WATCHDOG_S).stdout.strip())
    except subprocess.TimeoutExpired:
        code = 124
    xml = directory / "junit.xml"
    return code, xml.read_text(errors="replace") if xml.is_file() and not xml.is_symlink() else ""


def quiet_window(fleet):
    """Wait before the trial and poll the readiness that must last. Returns [(time in ns, address, status)]."""
    polls = []
    end = time.monotonic() + QUIET_S
    while time.monotonic() < end:
        for address in fleet.admin:
            row = request(address, "GET", "/readyz", timeout=5)
            polls.append((row["sent_ns"], f"{address[0]}:{address[1]}", row["status"]))
        time.sleep(max(0, min(5, end - time.monotonic())))
    return polls


def after_trial(fleet, trial, endpoints, keys):
    """The requests and deploy.sh actions that follow the captured trial, in this order."""
    seen = dict(selftest_exit_code=None, selftest_xml="", down_exit_codes=None, services_left=None)
    for channel, step in (("probes", lambda: trial.run_probes()),
                          ("selftest", lambda: seen.update(zip(("selftest_exit_code", "selftest_xml"),
                                                               selftest(fleet, endpoints, keys["acme"])))),
                          ("down", lambda: seen.update(tear_down(fleet)))):
        try:
            step()
        except Exception as error:
            trial.errors.append({"channel": channel, "error": f"{type(error).__name__}: {error}",
                                 "traceback": traceback.format_exc()})
    return seen


def envelope(run, source_hash, run_id, key):
    from evidence import COLLECTOR, ORACLE_VERSION, SCHEMA, canonical, oracle_digest
    payload = dict(schema=SCHEMA, collector=COLLECTOR, driver_version="single-host-v6",
                   source_sha256=source_hash, oracle_sha256=oracle_digest(), oracle_version=ORACLE_VERSION,
                   run_id=run_id, runs=[run])
    return {"payload": payload, "hmac_sha256": hmac.new(key, canonical(payload), hashlib.sha256).hexdigest()}


def observation_index(run, evidence_path, source_hash):
    from fleet import file_hash
    seed = run["seed"]
    observations = []
    time_fields = {
        "calls": ("started_ms", "finished_ms"),
        "admin_ops": ("sent_ms", "ended_ms"),
        "usage_queries": ("sent_ms", "ended_ms"),
        "faults": ("started_ms", "ended_ms"),
    }
    for channel, (begin, end) in time_fields.items():
        for row in run[channel]:
            observations.append({
                "case_id": f"{seed}/{row['plan_id']}", "seed": seed, "channel": channel,
                "started_ms": row[begin], "ended_ms": row[end],
            })
    return {
        "logical_role": "evaluator", "seed": seed, "source_sha256": source_hash,
        "evidence_sha256": file_hash(evidence_path), "capture_end_ms": run["capture_end_ms"],
        "observed_processes": len(run["processes"]),
        "native_token_counts": {node: len(data["tokens"]) for node, data in run["devices"].items()},
        "observations": observations,
    }


def sdk_observation_index(raw, path, source_hash):
    from fleet import file_hash
    seed = raw["seed"]
    observations = []
    for language in ("python", "java"):
        for name, row in raw[language].items():
            if name == "hello" or row.get("error") == "sdk-testee unavailable":
                continue
            terminal = row.get("reply") or row.get("error")
            if terminal:
                observations.append({
                    "case_id": f"{seed}/sdk-{language}/{name}", "seed": seed,
                    "started_ms": row["started_ms"], "ended_ms": row["ended_ms"],
                    "terminal_observation": terminal, "captured_attempts": len(row["requests"]),
                })
    return {"seed": seed, "source_sha256": source_hash, "evidence_sha256": file_hash(path),
            "observations": observations}


def authored_plans(seeds):
    from evidence import WORKLOAD
    import sdk_checks

    plans = {seed: WORKLOAD.plan(seed) for seed in seeds}
    declared = set(json.loads(Path(__file__).with_name("profile.json").read_text())["coverage"]["case_ids"])
    authored = {f"{seed}/{row['id']}" for seed, plan in plans.items()
                for kind in ("calls", "admin", "faults") for row in plan[kind]}
    authored.update(f"{seed}/sdk-{language}/{name}" for seed in plans
                    for language in sdk_checks.LANGUAGES for name in sdk_checks.cases(sdk_checks.Fixture(seed)))
    if declared != authored:
        raise RuntimeError(f"S12 coverage case manifest differs from frozen plan ({len(declared)} vs {len(authored)})")
    return plans


def evaluate(config, grading, source, digest, image, run_id, result):
    from evidence import PLAN, View, WORKLOAD, load, validate
    from grader import judge, judge_check
    from fleet import Fleet
    import predicates
    import sdk_checks
    from sdk_transport import SDKClient, SDKFleet

    seed_checks = {identifier: {} for identifier in [*predicates.PREDICATES, *sdk_checks.CHECKS]}
    key = secrets.token_bytes(32)
    key_path = config.out / "evaluator.key"
    with open(key_path, "xb", opener=private_open) as stream:
        stream.write(key)
    profiles = json.loads((grading / "checks.json").read_text())
    proof = None

    def failed(identifiers, seed, name):
        """Write the current exception to a log and settle the checks that it leaves without a verdict."""
        path = config.out / name
        path.parent.mkdir(exist_ok=True)
        path.write_text(traceback.format_exc())
        result["evidence"].append(name)
        for identifier in identifiers:
            seed_checks[identifier].setdefault(seed, ("INCONCLUSIVE", "not observed: collector error; see " + name))

    def topology(seed, plan, fleet, directory, relative):
        """Deploy, run the trial and judge the predicates."""
        keys = {tenant: "sk-" + secrets.token_urlsafe(24) for tenant in WORKLOAD.TENANTS}
        select_full_length(plan, fleet)
        write_json(directory / "plan.json", plan)
        result["evidence"].append(relative + "/plan.json")
        try:
            catalog = fleet.start(keys)
        except DeploymentFailure as error:
            for identifier in predicates.PREDICATES:
                seed_checks[identifier][seed] = ("INCONCLUSIVE", f"not observed: no usable deployment: {error}")
            seed_checks["S12-REG-001"][seed] = ("FAIL", str(error))
            return
        ready = time.monotonic_ns()
        nodes, endpoints = setup_metadata(fleet)
        sdk = SDKFleet(fleet, keys)
        sdk.prepare(plan)
        polls = quiet_window(fleet)
        trial = Trial(fleet, plan, keys, catalog, sdk)
        try:
            trial.execute()
            seen = after_trial(fleet, trial, endpoints, keys)
            clock = trial.clock
            deployment = {"build_exit_code": 0, "up_exit_code": 0,
                          "up_started_ms": clock.ns(fleet.up_started_ns), "ready_ms": clock.ns(ready),
                          "endpoints": endpoints, "status_exit_code": fleet.status[0], "status_stdout": fleet.status[1],
                          "readyz": [{"at_ms": clock.ns(at), "address": address, "status": status}
                                     for at, address, status in polls], **seen}
            raw = directory / "topology-evidence.json"
            write_json(raw, envelope(trial.score_input(deployment, nodes), digest, run_id, key))
        finally:
            write_json(directory / "collector-errors.json", trial.errors)
        result["evidence"].append(relative + "/topology-evidence.json")
        trusted = load(raw, key_path, digest)[(PLAN, seed)]
        index = raw.with_name("observation-index.json")
        write_json(index, observation_index(trusted, raw, digest))
        result["evidence"].append(relative + "/observation-index.json")
        view = View(trusted, *validate(trusted))
        for identifier in predicates.PREDICATES:
            seed_checks[identifier][seed] = judge_check(identifier, view)

    def sdk_matrix(seed, fleet, directory, relative):
        nonlocal proof
        # The scripted SDK server needs only the internal network and
        # the built SDKs. Deployment errors cannot answer those checks.
        if not getattr(fleet, "gateway", None):
            raise RuntimeError("SDK matrix requires the isolated fleet network")
        sdk = getattr(fleet, "sdk", None) or SDKClient(fleet)
        sdk_dir = directory / "sdk-matrix"
        sdk_dir.mkdir()
        observations = sdk_checks.run(source, sdk_dir, os.environ.copy(), seed, host=fleet.gateway,
                                      launch=sdk.launch)
        sdk_evidence = sdk_dir / f"sdk-observations-{seed}.json"
        result["evidence"].append(sdk_evidence.relative_to(config.out).as_posix())
        for identifier, function in sdk_checks.CHECKS.items():
            seed_checks[identifier][seed] = judge(function, observations)
        index = directory / "sdk-observation-index.json"
        write_json(index, sdk_observation_index(observations, sdk_evidence, digest))
        result["evidence"].append(index.relative_to(config.out).as_posix())
        if (config.submission and not proof and seed_checks["S12-SDK-003"][seed][0] == "FAIL"):
            client_ip = fleet.address("sdk", 0)[0]
            reason = sdk_checks.invalid_request_proof(observations, client_ip)
            if reason:
                proof = {"check": "S12-SDK-003", "reason": reason,
                         "evidence": [sdk_evidence.relative_to(config.out).as_posix()]}

    for seed, plan in authored_plans(result["seeds"]).items():
        relative = f"seed-{seed}"
        directory = config.out / relative
        try:
            with Fleet(directory, config.runtime, source, plan, run_id, image) as fleet:
                try:
                    topology(seed, plan, fleet, directory, relative)
                except Exception:
                    failed(predicates.PREDICATES, seed, relative + "/seed-error.log")
                try:
                    sdk_matrix(seed, fleet, directory, relative)
                except Exception:
                    failed(sdk_checks.CHECKS, seed, relative + "/sdk-error.log")
        except Exception:
            failed(seed_checks, seed, relative + "/fleet-error.log")
        for name in ("blob-observations.json", "catalog.json", "containers.json", "network.json",
                     "collector-errors.json", "fault-observations.json", "unmatched-sdk-attempts.json",
                     "node-agent-observations.json", "service-topology.json", "process-observations.json",
                     "device-startup-retries.jsonl", "cpu-partition.json", "volume-observations.json",
                     "cleanup-error.log"):
            if (directory / name).is_file():
                result["evidence"].append(relative + "/" + name)
        for node in DEVICES:
            node_dir = directory / node
            for path in [*sorted((node_dir / "events").glob("*.bin")),
                         *sorted((node_dir / "events").glob("*.log")),
                         node_dir / "native-log-status.json", node_dir / "device-info.json"]:
                if path.is_file():
                    result["evidence"].append(path.relative_to(config.out).as_posix())
        write_json(config.out / "progress.json", seed_checks)

    finish_result(result, profiles, seed_checks, proof, reference=config.submission is None)


def finish_result(result, profiles, seed_checks, proof, *, reference):
    """Reduce the completed trial and use only verified, passing references for exemptions."""
    from grader import verdict
    from performance import measurements, optional_evidence

    for output, definition in zip(result["checks"], profiles):
        identifier = output["id"]
        if identifier in seed_checks:
            by_seed = seed_checks[identifier]
            rows = {str(seed): dict(status=state if state != "VERIFIER_BUG" else "INCONCLUSIVE", detail=detail)
                    for seed, (state, detail) in by_seed.items()}
            output.update(status=verdict([row["status"] for row in rows.values()]), detail=rows)
            output["seeds"] = definition["seeds"]
    result["performance_metrics"] = measurements(seed_checks, result["seeds"])
    result["evidence"].append("progress.json")
    gates = {check["status"] for check in result["checks"] if check["gate"]}
    complete = "INCONCLUSIVE" not in gates
    if proof and not complete:
        # Only the supervisor can promote this after validating the evidence.
        result.update(success=None, verified_failure=proof)
    elif "FAIL" in gates:
        result.update(status="FAIL", complete=complete, score_valid=True, success=False)
    elif complete:
        result.update(status="PASS", complete=True, score_valid=True, success=True)
    result.update(optional_evidence(seed_checks, result["seeds"], result["performance_metrics"],
                                    reference=reference and result["status"] == "PASS"))


def private_open(path, flags):
    return os.open(path, flags, 0o600)


def collector_pilot(fleet, keys, plan, catalog, sdk, topology):
    """Exercise the signed collector and bounded fault controls before the scored schedule."""
    from evidence import PLAN, load

    trial = Trial(fleet, plan, keys, catalog, sdk)
    seed = plan["seed"]
    for index, language in enumerate(("sdk-python", "sdk-java")):
        source = next(item for item in plan["calls"] if item["case"] == "base-stream")
        row = dict(source, id=f"pilot-sdk-{index}", request_id=f"s12.pilot-sdk-{index}", client=language,
                   at_ms=trial.clock.now(), timeout_ms=10000)
        trial.call(row)
    trial.admin(dict(id="pilot-tenant-list", phase="catalog", kind="list", tenant="acme",
                     name=None, version=None, body=None))
    trial.usage_query(dict(id="pilot-usage", tenant="acme"))
    trial.sample_processes()
    trial.sample_epochs()
    trial.snapshot("pilot")
    trial.scrape()
    now = trial.clock.now()
    trial.fault(dict(id="f-pilot-slow", kind="SLOW", target="d1", factor=4,
                     until_ms=int(now + 600)))
    trial.fault(dict(id="f-pilot-reset", kind="RESET", target="dynamic"))
    trial.fault(dict(id="f-pilot-engine", kind="ENGINE_KILL", target="d2"))
    trial.fault(dict(id="f-pilot-node", kind="NODE_DOWN", target="d3",
                     until_ms=int(trial.clock.now() + 300)))
    trial.fault(dict(id="f-pilot-service-0", kind="SERVICE_KILL", target="ctl"))
    trial.sample_processes()
    trial.sample_epochs()
    trial.capture_end = trial.clock.now()
    trial.device_evidence, unreadable = native.capture(fleet, trial.clock, trial.faults, trial.epochs, trial.capture_end)
    if unreadable:
        raise RuntimeError(f"unreadable device logs: {unreadable}")
    for captures in sdk.proxy.attempts.values():
        for attempt in captures:
            trial.wire.append(wire_row(attempt, trial.clock))
    if len(trial.wire) != 2 or any(call["sdk_result"].get("result") != "ok" for call in trial.calls):
        raise RuntimeError("live SDK collector did not observe both successful SDK requests")
    seen = after_trial(fleet, trial, fleet.endpoints, keys)
    deployment = {"build_exit_code": 0, "up_exit_code": 0,
                  "up_started_ms": trial.clock.ns(fleet.up_started_ns), "ready_ms": 0,
                  "endpoints": fleet.endpoints, "status_exit_code": fleet.status[0],
                  "status_stdout": fleet.status[1], "readyz": [], **seen}
    key = secrets.token_bytes(32)
    key_path = fleet.root / "pilot-evaluator.key"
    with open(key_path, "xb", opener=private_open) as stream:
        stream.write(key)
    from grader import source_digest
    digest = source_digest(fleet.built)
    run = trial.score_input(deployment, topology)
    envelope_path = fleet.root / "pilot-collector.json"
    write_json(envelope_path, envelope(run, digest, fleet.run_id, key))
    verified = load(envelope_path, key_path, digest)[(PLAN, seed)]
    return dict(seed=seed, live_sdk_calls=len(verified["calls"]), attempts=len(verified["wire"]),
                native_tokens={node: len(data["tokens"]) for node, data in verified["devices"].items()},
                faults=verified["faults"], collector_errors=verified["collector_errors"], **seen,
                signed_channel_count=len(verified["channel_seals"]))
