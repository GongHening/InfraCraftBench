#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Public regression tests against a running deployment; writes JUnit XML.

These tests cover the legacy APIs and their new default canary policy. They are a subset of what the
evaluator checks and they say nothing about the incident requirements.
"""
import argparse
import hashlib
import json
import os
import secrets
import sys
import time
import traceback
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "loader"))


class Context:
    def __init__(self, endpoints, inventory):
        self.origin = endpoints["origin"].rstrip("/")
        self.controller = endpoints["controller"].rstrip("/")
        self.nodes = endpoints["nodes"]
        with open(inventory["admin_token_file"], encoding="utf-8") as handle:
            self.token = handle.read().rstrip("\r\n")
        self.model = "selftest-" + secrets.token_hex(4)
        self.files = {"config.json": b'{"layers":2}' + b" " * 50,
                      "layers-00.bin": secrets.token_bytes(3 * 1024 * 1024 + 17),
                      "layers-01.bin": secrets.token_bytes(1024 * 1024)}


def call(method, url, body=None, headers=None, timeout=30):
    request = urllib.request.Request(url, data=body, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, dict(response.headers), response.read()
    except urllib.error.HTTPError as error:
        return error.code, dict(error.headers), error.read()


def call_json(method, url, value=None, headers=None, timeout=30):
    body = None if value is None else json.dumps(value).encode()
    merged = {"Content-Type": "application/json", **(headers or {})}
    status, response_headers, raw = call(method, url, body, merged, timeout)
    return status, (json.loads(raw) if raw else None)


def canonical_v1(model, version, files):
    entries = [{"bytes": len(data), "name": name, "sha256": hashlib.sha256(data).hexdigest()}
               for name, data in sorted(files.items())]
    value = {"files": entries, "model": model, "total_bytes": sum(len(d) for d in files.values()), "version": version}
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def upload(ctx, version, files):
    for name, data in files.items():
        status, _, raw = call("PUT", f"{ctx.origin}/v1/models/{ctx.model}/versions/{version}/files/{name}", data,
                              {"X-Bramble-Admin-Token": ctx.token})
        assert status == 201, (name, status, raw)
        entry = json.loads(raw)
        assert entry["bytes"] == len(data) and entry["sha256"] == hashlib.sha256(data).hexdigest(), entry


def test_origin_upload_seal_manifest(ctx):
    upload(ctx, "v1", ctx.files)
    status, body = call_json("GET", f"{ctx.origin}/v1/models/{ctx.model}/versions/v1/manifest")
    assert status == 409 and body["code"] == "NOT_SEALED", (status, body)
    status, body = call_json("POST", f"{ctx.origin}/v1/models/{ctx.model}/versions/v1/seal",
                             headers={"X-Bramble-Admin-Token": ctx.token})
    assert status == 200 and body["files"] == 3 and body["total_bytes"] == sum(map(len, ctx.files.values())), body
    status, _, raw = call("GET", f"{ctx.origin}/v1/models/{ctx.model}/versions/v1/manifest")
    assert status == 200 and raw == canonical_v1(ctx.model, "v1", ctx.files), raw[:200]
    status, body = call_json("GET", f"{ctx.origin}/v1/models/{ctx.model}/versions")
    assert status == 200 and [v["version"] for v in body["versions"]] == ["v1"] and body["versions"][0]["sealed"] is True


def test_origin_range_and_auth(ctx):
    data = ctx.files["layers-00.bin"]
    status, headers, raw = call("GET", f"{ctx.origin}/v1/models/{ctx.model}/versions/v1/files/layers-00.bin",
                                headers={"Range": "bytes=1000-1999"})
    assert status == 206 and raw == data[1000:2000], status
    status, _, _ = call("PUT", f"{ctx.origin}/v1/models/{ctx.model}/versions/v9/files/x.bin", b"x")
    assert status == 401, status
    status, body = call_json("GET", f"{ctx.origin}/v1/models/no-such-model-{secrets.token_hex(3)}/versions")
    assert status == 404 and body["code"] == "NOT_FOUND", body


def test_rollout_and_load(ctx):
    status, body = call_json("POST", f"{ctx.controller}/v1/rollouts", {"model": ctx.model, "version": "v1"})
    assert status == 201 and body["model"] == ctx.model and body["version"] == "v1", (status, body)
    rollout = body["id"]
    assert body["strategy"] == "canary" and body["soak_seconds"] == 30, body
    canaries = set(body["canary"])
    assert len(canaries) == min(2, len(ctx.nodes)), canaries
    reported = set()
    deadline = time.monotonic() + 180
    while True:
        status, body = call_json("GET", f"{ctx.controller}/v1/rollouts/{rollout}")
        assert status == 200, status
        if body["state"] == "completed":
            assert reported == canaries, (reported, canaries)
            break
        for node in body["nodes"]:
            ident = node["id"]
            if ident in canaries - reported and node["state"] == "active":
                import bramble_loader
                with bramble_loader.Loader(ctx.nodes[ident]).open(ctx.model, "v1", expected_root=body["root"]) as release:
                    assert all(bytes(release.files[n]) == data for n, data in ctx.files.items())
                reply, accepted = call_json("POST", f"{ctx.controller}/v1/rollouts/{rollout}/canary-report",
                                            {"node": ident, "healthy": True})
                assert reply == 200 and accepted["accepted"] is True, (reply, accepted)
                reported.add(ident)
        assert body["state"] not in ("failed", "rolled_back"), body
        assert time.monotonic() < deadline, ("rollout did not complete", body)
        time.sleep(0.5)
    status, listing = call_json("GET", f"{ctx.controller}/v1/rollouts")
    assert status == 200 and rollout in [r["id"] for r in listing["rollouts"]]
    import bramble_loader
    for node, url in sorted(ctx.nodes.items()):
        status, body = call_json("GET", f"{url}/v1/versions/{ctx.model}/v1")
        assert status == 200 and body["state"] == "ready", (node, body)
        release = bramble_loader.Loader(url).open(ctx.model, "v1")
        try:
            for name, data in ctx.files.items():
                assert bytes(release.files[name]) == data, (node, name)
        finally:
            release.close()


def test_pins_and_unknown_versions(ctx):
    url = sorted(ctx.nodes.values())[0]
    holder = "selftest-" + secrets.token_hex(3)
    status, body = call_json("POST", f"{url}/v1/pins", {"model": ctx.model, "version": "v1", "holder": holder})
    assert status == 201 and body["holder"] == holder, (status, body)
    status, _ = call_json("DELETE", f"{url}/v1/pins/{holder}")
    assert status == 204, status
    status, _ = call_json("DELETE", f"{url}/v1/pins/{holder}")
    assert status == 404, status
    status, body = call_json("GET", f"{url}/v1/versions/{ctx.model}/never-published")
    assert status == 404 and body["code"] == "NOT_FOUND", (status, body)
    status, body = call_json("POST", f"{url}/v1/pins", {"model": ctx.model, "version": "never-published", "holder": holder})
    assert status == 404, (status, body)


TESTS = [test_origin_upload_seal_manifest, test_origin_range_and_auth, test_rollout_and_load,
         test_pins_and_unknown_versions]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--endpoints", required=True)
    parser.add_argument("--inventory", required=True)
    parser.add_argument("--out", required=True)
    args = parser.parse_args(argv)
    with open(args.endpoints, encoding="utf-8") as handle:
        endpoints = json.load(handle)
    with open(args.inventory, encoding="utf-8") as handle:
        inventory = json.load(handle)
    ctx = Context(endpoints, inventory)
    suite = ET.Element("testsuite", name="bramble-public", tests=str(len(TESTS)))
    failures = 0
    for test in TESTS:
        case = ET.SubElement(suite, "testcase", classname="public", name=test.__name__)
        started = time.monotonic()
        try:
            test(ctx)
        except Exception:  # noqa: BLE001 - every failure becomes a JUnit failure
            failures += 1
            ET.SubElement(case, "failure", message="failed").text = traceback.format_exc()
        case.set("time", "{:.3f}".format(time.monotonic() - started))
    suite.set("failures", str(failures))
    ET.ElementTree(suite).write(args.out, encoding="utf-8", xml_declaration=True)
    print("public tests: {} run, {} failed".format(len(TESTS), failures))
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
