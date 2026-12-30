# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Regional lease client. All mutation publishers share its commit interlock."""
from __future__ import annotations

import http.client
import json
import threading
import time
import urllib.parse


class APIError(Exception):
    def __init__(self, code, **detail):
        super().__init__(code)
        self.code, self.detail = code, detail


def exchange(url, token, body=None, timeout=1.0, extra_headers=None):
    target = urllib.parse.urlsplit(url)
    connection_type = http.client.HTTPSConnection if target.scheme == "https" else http.client.HTTPConnection
    conn = connection_type(target.hostname, target.port, timeout=timeout)
    headers = {"Authorization": "Bearer " + token, "Accept": "application/json", **(extra_headers or {})}
    data = None
    if body is not None:
        data = json.dumps(body, separators=(",", ":"), allow_nan=False).encode()
        headers["Content-Type"] = "application/json"
    try:
        conn.request("GET" if data is None else "POST", target.path + ("?" + target.query if target.query else ""),
                     data, headers)
        reply = conn.getresponse()
        return reply.status, json.loads(reply.read())
    finally:
        conn.close()


class Lease:
    ttl_ms = 3500
    detection_ms = 3000

    def __init__(self, region, initial_primary, witness_url, key, lock, last, on_epoch):
        self.region = region
        self.initial_primary = initial_primary
        self.url = witness_url.rstrip("/") + "/v1/leases/twinlake-primary"
        self.key = key
        self.lock = lock
        self.on_epoch = on_epoch
        # A restarted region goes on from the newest epoch it has learned. If it held the lease then, it
        # stays fenced until a renewal succeeds.
        self.epoch, holder = last
        self.holder = holder or initial_primary
        self.valid_until = 0.
        self.draining = False
        self.vacant = None    # (epoch, when the witness was first seen to report its lease as over)
        self.may_succeed = lambda epoch, vacant_since: False
        self.stop = threading.Event()
        self.wake = threading.Event()
        self.rpc_lock = threading.Lock()
        # Epoch changes take the journal lock and then this short lock. Same-epoch
        # renewal must not queue behind a burst of synchronous WAL commits.
        self.deadline_lock = threading.Lock()

    def snapshot(self):
        with self.deadline_lock:
            if self.holder != self.region:
                return "secondary", 0
            remaining = self.valid_until - time.monotonic()
            if remaining <= 0:
                return "fenced", 0
            return ("draining" if self.draining else "primary"), int(remaining * 1000)

    @property
    def role(self):
        return self.snapshot()[0]

    def guard(self, epoch=None):
        """Called inside the same lock as the durable publication and lease transfer."""
        role = self.role
        if role == "fenced" or epoch is not None and epoch != self.epoch:
            raise APIError("REGION_FENCED", primary=self.holder)
        if role == "draining":
            raise APIError("SWITCHOVER_IN_PROGRESS")
        if role != "primary":
            raise APIError("REGION_NOT_PRIMARY", primary=self.holder)
        return self.epoch

    def observe(self, epoch, holder):
        epoch = int(epoch)
        with self.deadline_lock:
            if epoch <= self.epoch:
                return
        # Never wait for the journal while holding deadline_lock.
        with self.lock:
            if epoch > self.epoch:
                self.on_epoch(epoch, holder)
                with self.deadline_lock:
                    self.epoch, self.holder = epoch, holder
                    self.valid_until, self.draining = 0, False

    def call(self, action="", body=None):
        start = time.monotonic()
        status, reply = exchange(self.url + (":" + action if action else ""), self.key, body, timeout=0.45)
        return start, status, reply

    def confirmed(self, start, epoch):
        with self.deadline_lock:
            if self.holder == self.region and self.epoch == int(epoch):
                # Anchor safety to the send time, allowing 1% drift and 250 ms scheduling uncertainty.
                self.valid_until = start + self.ttl_ms / 1000 * 0.99 - 0.250

    def fence(self, epoch):
        with self.deadline_lock:
            if self.epoch == epoch:
                self.valid_until = 0

    def update(self, forced=False):
        with self.rpc_lock:
            _, status, report = self.call()
            if status == 404:
                if self.region != self.initial_primary:
                    return
                current = 0
            elif status == 200:
                current = int(report["epoch"])
                self.observe(current, report["holder"])
                if report["state"] == "held":
                    if report["holder"] == self.region:
                        self.renew(current)
                    elif forced:
                        raise APIError("PRIMARY_ALIVE")
                    return
                if self.vacant is None or self.vacant[0] != current:
                    self.vacant = current, time.monotonic()
                if (not forced and report["holder"] != self.region
                        and not self.may_succeed(current, self.vacant[1])):
                    return
            else:
                raise OSError("witness GET failed with HTTP %s" % status)
            start, code, granted = self.call("acquire", {"holder": self.region, "expected_epoch": str(current),
                                                        "ttl_ms": self.ttl_ms})
            if code == 200:
                with self.lock:
                    self.observe(granted["epoch"], self.region)
                    self.confirmed(start, granted["epoch"])
            elif forced:
                raise APIError("PRIMARY_ALIVE")

    def renew(self, epoch):
        start, status, reply = self.call("renew", {"holder": self.region, "epoch": str(epoch), "ttl_ms": self.ttl_ms})
        if status == 200:
            self.confirmed(start, reply["epoch"])
        else:
            self.fence(epoch)

    def hand_over(self, target=None):
        """End the epoch of this region: transfer it to `target`, or let it run out if there is none.

        A transfer whose reply is lost may still take effect later. This region therefore never commits
        under the epoch again once it has asked. It also stops renewing, so that the lease settles an
        unanswered request at the latest when it ends: the witness transfers no lease that is over.
        """
        with self.rpc_lock:
            with self.lock:
                if self.role != "draining":
                    raise APIError("REGION_FENCED")
                epoch = self.epoch
                self.fence(epoch)
            while self.epoch == epoch and not self.stop.is_set():
                try:
                    if target is not None:
                        _, status, reply = self.call("transfer", {"holder": self.region, "epoch": str(epoch),
                                                                 "to": target, "ttl_ms": self.ttl_ms})
                        if status == 200:
                            self.observe(reply["epoch"], reply["holder"])
                            return
                    _, status, report = self.call()
                    if status == 200:
                        self.observe(report["epoch"], report["holder"])
                        if report["state"] != "held":
                            return
                except (OSError, ValueError, http.client.HTTPException):
                    pass
                self.stop.wait(0.25)

    def run(self):
        while not self.stop.is_set():
            try:
                self.update()
            except (OSError, ValueError, http.client.HTTPException):
                pass
            self.wake.wait(0.35)
            self.wake.clear()
