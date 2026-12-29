#!/usr/bin/env python3
"""Exercise the documented regional object and atomic-group HTTP interfaces."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
from pathlib import Path
import threading
import time

from capture import Artifacts
from case_clients import Client, ObservationUnavailable


def sha(data):
    return hashlib.sha256(data).hexdigest()


class ObjectProbes:
    def __init__(self, client, primary, tenant, seed):
        self.client, self.tenant = client, tenant
        self.sink = client.sink
        self.primary = primary
        self.secondary = "west" if primary == "east" else "east"
        self.namespace = f"contract-{seed}"
        self.payload = hashlib.shake_256(f"object-probe/{seed}".encode()).digest(8192)
        self.scope = client.tenants[tenant]
        self.objects = "/api/v1/objects/" + self.namespace

    def request(self, region, method, path, *, payload=None, key=None, checksum=None):
        headers = {}
        if key is not None:
            headers["Idempotency-Key"] = self.namespace + "-" + key
        if checksum is not None:
            headers["X-Content-SHA256"] = checksum
        return self.client.call(region, "api", self.scope, method, path, payload=payload, headers=headers,
                                name="object-probe", timeout_s=5)

    def note(self, label, http, payload=None):
        row = {"name": label, "http_id": http["id"]}
        if payload is not None:
            row["payload"] = self.sink.put(payload)
        self.sink.append("object_probes.jsonl", row)

    def upload(self, key, payload, tag, parts=1):
        http, body = self.request(self.primary, "POST", "/api/v1/uploads", key=tag+"-create",
                                  payload={"namespace": self.namespace, "key": key})
        if http["status"] != 201:
            raise ObservationUnavailable(f"could not create fixture upload: {http['id']}")
        upload = json.loads(body)["upload_id"]
        manifest = []
        size = len(payload)//parts
        for n in range(1, parts+1):
            block = payload[(n-1)*size:] if n == parts else payload[(n-1)*size:n*size]
            checksum = sha(block)
            http, _ = self.request(self.primary, "PUT", f"/api/v1/uploads/{upload}/parts/{n}", payload=block,
                                   key=f"{tag}-part-{n}", checksum=checksum)
            if http["status"] != 200:
                raise ObservationUnavailable(f"could not stage fixture upload part: {http['id']}")
            manifest.append({"n": n, "sha256": checksum})
        return upload, manifest

    def group(self):
        members = []
        for i in range(3):
            key = f"batch/item-{i}"
            upload, _ = self.upload(key, self.payload * (i+1), f"group-{i}")
            members.append({"key": key, "upload_id": upload})
        keys = [row["key"] for row in members]
        started = threading.Event()
        wrote = threading.Event()

        def scan():
            deadline = time.monotonic() + 30
            polls = 0
            while time.monotonic() < deadline:
                http, raw = self.request(self.secondary, "GET", self.objects+"?prefix=batch/")
                self.sink.append("group_observations.jsonl", {"region": self.secondary, "members": keys,
                                                               "list_http_id": http["id"]})
                polls += 1
                started.set()
                if http["status"] == 200 and wrote.is_set() and polls >= 5:
                    if set(keys) <= {row["key"] for row in json.loads(raw)["objects"]}:
                        return
                time.sleep(.2)
            raise ObservationUnavailable("fixture group never became visible as a whole")

        with ThreadPoolExecutor(1) as pool:
            active = pool.submit(scan)
            if not started.wait(timeout=6):
                raise ObservationUnavailable("secondary group poll did not start")
            http, _ = self.request(self.primary, "POST", "/api/v1/commit-groups", key="group-commit",
                                   payload={"namespace": self.namespace, "members": members})
            self.note("group-commit", http)
            wrote.set()
            active.result()
        key = "rejected/staged"
        good, _ = self.upload(key, self.payload, "rejected")
        bad_members = [{"key": key, "upload_id": good}, {"key": "rejected/missing", "upload_id": "0"*32}]
        result, _ = self.request(self.primary, "POST", "/api/v1/commit-groups", key="bad-group",
                                 payload={"namespace": self.namespace, "members": bad_members})
        self.note("group-bad-member", result)
        self.note("list-after-bad-group", self.request(
            self.primary, "GET", self.objects+"?prefix=rejected/")[0])

    def run(self):
        document = self.objects + "/z"
        checksum = sha(self.payload)
        for key in ("z", "a"):
            _, http, _ = self.client.write(self.primary, self.tenant, "probe", self.namespace, key,
                                           self.payload, "initial", idem=self.namespace+"-put-"+key)
            if key == "z":
                self.note("put-ok", http)
        bad = self.objects + "/bad"
        self.note("put-bad-sha", self.request(self.primary, "PUT", bad, payload=self.payload,
                                             key="bad-sha", checksum="0"*64)[0])
        self.note("get-after-bad-sha", self.request(self.primary, "GET", bad)[0])
        self.note("get-ok", self.request(self.primary, "GET", document)[0], self.payload)
        self.note("head-ok", self.request(self.primary, "HEAD", document)[0])
        self.note("get-missing", self.request(self.primary, "GET", self.objects+"/missing")[0])
        self.note("list-ok", self.request(self.primary, "GET", self.objects)[0])
        _, http, _ = self.client.write(self.secondary, self.tenant, "probe", self.namespace, "secondary-new",
                                       self.payload, "initial", idem=self.namespace+"-secondary-put")
        self.note("secondary-put", http)
        deadline = time.monotonic() + 30
        while True:
            http, _ = self.request(self.secondary, "GET", document)
            if http["status"] == 200 or time.monotonic() >= deadline:
                self.note("secondary-get", http, self.payload)
                break
            time.sleep(.2)
        self.note("delete-ok", self.request(self.primary, "DELETE", document, key="delete")[0])
        self.note("get-deleted", self.request(self.primary, "GET", document)[0])
        upload, manifest = self.upload("multipart", self.payload, "multipart", parts=2)
        result, _ = self.request(self.primary, "POST", f"/api/v1/uploads/{upload}/complete", key="complete",
                                 payload={"parts": manifest, "sha256": checksum})
        self.note("multipart-complete", result)
        self.group()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inventory", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--primary", required=True, choices=("east", "west"))
    parser.add_argument("--tenant", default="alpha")
    parser.add_argument("--seed", required=True, type=int)
    args = parser.parse_args()
    args.out.mkdir(mode=0o700)
    client = Client(Artifacts(args.out), json.loads(args.inventory.read_text()))
    ObjectProbes(client, args.primary, args.tenant, args.seed).run()


if __name__ == "__main__":
    main()
