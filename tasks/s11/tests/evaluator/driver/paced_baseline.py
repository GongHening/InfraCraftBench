"""Measure the legacy colocated WL-MIXED baseline on a fresh topology."""
from __future__ import annotations

import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
import http.client
import json
import os
from pathlib import Path
from queue import SimpleQueue
import socket
import threading
import time

from cluster import Cluster, RELEASE, http as admin_http, install_shutdown_handlers
from deadline import TimedConnection, pin_cpu
from devices import collect, stats
import evidence
from grader import source_digest
from timeline import parse_call, sse_events
from predicates import _latencies, _population


RESPONSE_LIMIT_S = 600


class Clock:
    def __init__(self):
        before = time.monotonic_ns()
        epoch = time.time_ns() / 1e6
        after = time.monotonic_ns()
        self.epoch_ms = round(epoch)
        self.origin = (before + after) // 2
        self.error_ms = (after - before) / 2e6 + abs(self.epoch_ms - epoch)

    def now(self):
        return (time.monotonic_ns() - self.origin) / 1e6

    def wait(self, due_ms):
        while (remaining := due_ms - self.now()) > 0:
            time.sleep(remaining / 1000)


def b64(data):
    return base64.b64encode(data).decode("ascii")


def chat(clock, address, call, token, due, exports=None, on_sent=None, contacts=None, limit_s=RESPONSE_LIMIT_S):
    """Send one request and record what came back. A refused connection, a broken response and one that has
    not ended limit_s after its scheduled time are observations of the service, not errors of the collector."""
    request_id = "sys:evil" if call["case"] == "bad-request-id" else call["id"].removesuffix("#dup")
    headers = {"content-type": "application/json", "x-fennel-request-id": request_id}
    if call["case"] != "no-auth":
        headers["authorization"] = "Bearer " + ("sk-wrong" if call["case"] == "wrong-key" else token)
    body = (call["body"] if isinstance(call["body"], str)
            else json.dumps(call["body"], ensure_ascii=False, separators=(",", ":"))).encode()
    headers["content-length"] = str(len(body))
    conn = TimedConnection(address, timeout=limit_s)
    status, response_headers, chunks = 0, {}, []
    active = threading.Lock()
    finished = False
    close_ms = None
    cancel_after = None
    transport = sent = None
    contact = {} if contacts is not None else None

    def close_client():
        nonlocal close_ms
        with active:
            if finished or close_ms is not None:
                return
            try:
                at = clock.now()
                transport.shutdown(socket.SHUT_RDWR)
                close_ms = at
            except OSError:
                return
            transport.close()

    cancel = call["cancel"]
    try:
        # A fresh TCP connection for each request. Connecting ahead prevents handshake
        # time from accumulating in the immutable application-layer request schedule.
        clock.wait(due - 30)
        if contact is not None:
            contact["connect_start_ms"] = clock.now()
        conn.connect()
        if contact is not None:
            contact["connected_ms"] = clock.now()
        transport = conn.sock
        receiver_cpus = os.sched_getaffinity(0)
        pin_cpu(min(receiver_cpus))
        try:
            sent = conn.request_at("POST", "/v1/chat/completions", headers, body, due, clock, contact)
        finally:
            os.sched_setaffinity(0, receiver_cpus)
        if on_sent is not None:
            on_sent(sent)
        if cancel and cancel["mode"] == "prefill":
            cancel_after = threading.Timer(cancel["delay_ms"] / 1000, close_client)
            cancel_after.start()
        if cancel and cancel["mode"] == "transfer":
            exports.arm(request_id, cancel["delay_ms"], close_client)
        expires = due + limit_s * 1000

        def bound_read():
            transport.settimeout(max(0.001, (expires - clock.now()) / 1000))

        bound_read()
        response = conn.getresponse()
        if contact is not None:
            contact["headers_received_ms"] = clock.now()
        status = response.status
        response_headers = {k.lower(): v for k, v in response.getheaders()}
        while True:
            bound_read()
            segment = response.read1(65536)
            if not segment:
                break
            chunks.append({"at_ms": clock.now(), "data_b64": b64(segment)})
            if cancel and cancel["mode"] == "decode" and status == 200:
                count = 0
                for event, _ in sse_events(chunks)[0]:
                    if not event or event == "[DONE]":
                        continue
                    try:
                        count += sum("content" in item["delta"] for item in json.loads(event)["choices"])
                    except (ValueError, KeyError, TypeError, RecursionError):
                        continue
                if count >= cancel["after_events"]:
                    close_client()
                    break
    except (OSError, http.client.HTTPException):
        pass
    finally:
        with active:
            if sent is None:
                sent = max(due, clock.now())
            ended = max(sent, clock.now())
            finished = True
        if cancel_after is not None:
            cancel_after.cancel()
        if cancel and cancel["mode"] == "transfer":
            exports.disarm(request_id)
        conn.close()
        if contacts is not None:
            contacts[call["id"]] = contact
    return {k: call[k] for k in ("id", "phase", "kind", "class", "case", "tenant", "body", "cancel")} | {
        "request_id": request_id, "scheduled_ms": due, "sent_ms": sent,
        "headers": {"host": address, "accept-encoding": "identity", **headers},
        "status": status, "response_headers": response_headers,
        "chunks": chunks,
        "body_b64": b64(b"".join(evidence.b64(chunk["data_b64"]) for chunk in chunks)), "ended_ms": ended,
        "client_close_ms": close_ms, "oracle": None,
    }


def attach_oracle(cluster, call):
    result, events = cluster.oracle.expected(call["body"], release=RELEASE)
    oracle = cluster.oracle.get(RELEASE)
    call["oracle"] = {
        "prompt_tokens": result["prompt_tokens"], "token_ids": result["tokens"],
        "token_bytes_hex": ["" if t == oracle.eos else oracle._v.tok.token_bytes(t).hex() for t in result["tokens"]],
        "token_events": events, "finish_reason": result["finish_reason"],
    }


def measure(args):
    config = json.loads(args.config.read_text())
    source_hash = source_digest(args.source)
    if source_digest(args.app) != source_hash:
        raise ValueError("the offline-built app differs from the frozen baseline source")
    archive = args.out / "raw" / str(args.seed)
    archive.mkdir(parents=True)
    schedule = evidence.WORKLOAD.plan_calls("baseline", args.seed)
    clock = Clock()
    with Cluster(args.app, config, archive, clock.now, salt=getattr(args, "salt", None)) as cluster:
        deployment = cluster.ready()
        (archive / "deployment.json").write_text(json.dumps(deployment, indent=2))
        if deployment["ready_ms"] is None:
            raise RuntimeError(f"legacy deployment failed readiness, see {archive}")
        if config.get("audit_resources"):
            admin = deployment["endpoints"]["services"]["admin"][0]
            status, headers, raw = admin_http(admin, "/admin/v1/serving-config",
                                        token=cluster.inventory["config"]["admin_token"])
            (archive / "legacy-serving-config.json").write_text(json.dumps(
                {"status": status, "headers": headers, "body_b64": b64(raw)}, indent=2))
            if status != 200 or json.loads(raw)["mode"] != "colocated":
                raise RuntimeError("legacy serving mode is not colocated")
        topology = cluster.topology()
        start = deployment["ready_ms"] + 30000
        tokens = {x["id"]: x["api_key"] for x in cluster.inventory["config"]["tenants"]}
        address = deployment["endpoints"]["services"]["llm"][0]
        print(f"seed {args.seed}: ready, capturing {len(schedule)} scheduled legacy requests", flush=True)
        contacts = {} if config.get("audit_resources") else None
        stopped = threading.Event()

        def sample_legacy():
            pin_cpu(config["client_cpus"][1])
            (archive / "pacing-control-stats.json").write_text(json.dumps({
                "thread": threading.get_native_id(), "cpu_affinity": sorted(os.sched_getaffinity(0)),
            }))
            with (archive / "baseline-device-stats.jsonl").open("w") as stream:
                due = clock.now()
                while not stopped.is_set():
                    row = {node: stats(clock, dev) for node, dev in cluster.devices.items()}
                    stream.write(json.dumps(row) + "\n")
                    stream.flush()
                    due += 1000
                    stopped.wait(max(0, due-clock.now()) / 1000)

        with ThreadPoolExecutor(max_workers=256 + (contacts is not None)) as pool:
            sampler = pool.submit(sample_legacy) if contacts is not None else None
            try:
                jobs = []
                errors = SimpleQueue()

                def failed_before_capture(job):
                    if (error := job.exception()) is not None:
                        errors.put(error)

                for call in schedule:
                    due = start + call["offset_ms"]
                    clock.wait(due - 30)
                    if not errors.empty():
                        raise errors.get_nowait()
                    job = pool.submit(chat, clock, address, call, tokens[call["tenant"]], due, contacts=contacts)
                    job.add_done_callback(failed_before_capture)
                    jobs.append(job)
                calls = [job.result() for job in jobs]
            finally:
                stopped.set()
                if sampler is not None:
                    sampler.result()
        if contacts is not None:
            (archive / "network-contacts.json").write_bytes(evidence.canonical(contacts) + b"\n")
        if config.get("archive_baseline_device_logs"):
            # Preserve native production logs outside the measured interval.
            for i, (name, device) in enumerate(cluster.devices.items(), 1):
                collect(clock, device, topology["nodes"][i]["device"]["uid"], archive / name, [])
        # Score the wire observations independently of the service and keep the oracle
        # off the measured open-loop sender while load is in flight.
        print(f"seed {args.seed}: capture ended, computing private-salt oracle", flush=True)
        for call in calls:
            attach_oracle(cluster, call)
    end = max(call["ended_ms"] for call in calls)
    base = {"seed": args.seed, "source_sha256": source_hash, "epoch_ms": clock.epoch_ms,
            "clock_offset_error_ms": clock.error_ms, "topology": topology,
            "phases": [{"name": "base", "start_ms": start, "end_ms": end}], "calls": calls}
    output = args.out / "baselines" / f"{args.seed}.json"
    output.parent.mkdir(exist_ok=True)
    output.write_bytes(evidence.canonical(base) + b"\n")
    evidence._validate(base, "baseline")
    evidence.validate_baseline(base)
    parsed = {call["id"]: parse_call(call) for call in calls}
    print(json.dumps(_latencies(_population(calls, parsed, "base", start), parsed, baseline=True)), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True, help="unbuilt legacy submission")
    parser.add_argument("--app", type=Path, required=True, help="offline-built copy of the legacy submission")
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--seed", type=int, choices=evidence.SEEDS, required=True)
    measure(parser.parse_args())


if __name__ == "__main__":
    install_shutdown_handlers()
    main()
