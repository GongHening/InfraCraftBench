"""The evaluator's HTTP client: one request at its scheduled time, what came back, and its oracle."""
from __future__ import annotations

import base64
import http.client
import json
import os
import socket
import threading
import time

from cluster import RELEASE
from deadline import TimedConnection, pin_cpu
import evidence
from timeline import sse_events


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


def chat(clock, address, call, token, due, closes=None, on_sent=None, contacts=None, limit_s=RESPONSE_LIMIT_S):
    """Send one request and record what came back. A refused connection, a broken response and one that has
    not ended limit_s after its scheduled time are observations of the service, not errors of the collector.
    closes holds the client closes that wait for an event on the devices."""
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
    on_device_event = cancel is not None and cancel["mode"] in ("transfer", "migration")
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
        if on_device_event:
            closes.arm(request_id, cancel["delay_ms"], close_client)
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
        if on_device_event:
            closes.disarm(request_id)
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


def attach_oracle(cluster, call, drawn_seed=0):
    """Compute the expected response. drawn_seed is what the service drew for a request without a seed."""
    body = call["body"]
    if body.get("seed") is None:
        body = dict(body, seed=drawn_seed)
    result, events = cluster.oracle.expected(body, release=RELEASE)
    oracle = cluster.oracle.get(RELEASE)
    call["oracle"] = {
        "prompt_tokens": result["prompt_tokens"], "token_ids": result["tokens"],
        "token_bytes_hex": ["" if t == oracle.eos else oracle._v.tok.token_bytes(t).hex() for t in result["tokens"]],
        "token_events": events, "finish_reason": result["finish_reason"],
    }
