#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Juniper public regression tests.

    selftest.sh --offline --out results.xml                 unit tests, no deployment needed
    selftest.sh --endpoints endpoints.json --out results.xml  regression tests against a deployment

Results are JUnit XML. A passing selftest is a regression aid, not evidence for a requirement.
"""
import argparse
import contextlib
import hashlib
import http.client
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import xml.etree.ElementTree as ET
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "registry"))
sys.path.insert(0, str(ROOT / "sdk" / "python"))
sys.path.insert(0, str(ROOT / "deploy"))

TENANT_KEY_ENV = "JUNIPER_SELFTEST_API_KEY"


class Failure(AssertionError):
    pass


def expect(condition, message):
    if not condition:
        raise Failure(message)


# ---------------------------------------------------------------- offline tests

@contextlib.contextmanager
def local_server(respond):
    """A server on 127.0.0.1 that calls respond(request, body) for every request."""
    class Handler(BaseHTTPRequestHandler):
        def answer(self):
            respond(self, self.rfile.read(int(self.headers.get("Content-Length") or 0)))

        do_GET = do_POST = answer

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield "http://127.0.0.1:%d" % server.server_port
    finally:
        server.shutdown()
        server.server_close()


def send(request, status, data, headers=None, sent=None):
    """Send a response. Only the first `sent` bytes of its body leave."""
    request.send_response(status)
    for name, value in {**(headers or {}), "Content-Length": str(len(data))}.items():
        request.send_header(name, value)
    request.end_headers()
    request.wfile.write(data[:sent])
    request.wfile.flush()


def artifact(device, version, weights=b""):
    """(publication, objects) of an adapter version. The objects are what the BlobStore has of it."""
    release = "%s-r%d" % (device, version)
    prefix = "adapters/sim-7b-v1/%s/r%d/" % (device, version)
    size = 16 << 20
    manifest = json.dumps({"release": release, "kind": "adapter", "base": "sim-7b-v1", "total_bytes": size, "files": [
        {"name": "adapter-0000.bin", "bytes": size, "sha256": hashlib.sha256(weights).hexdigest()}]}).encode()
    publication = {"release": release, "blob_prefix": prefix, "base_model": "sim-7b-v1",
                   "manifest_sha256": hashlib.sha256(manifest).hexdigest()}
    return publication, {prefix + "MANIFEST.json": manifest, prefix + "adapter-0000.bin": weights}


class Manifests:
    """A BlobStore that only has manifests."""

    def __init__(self):
        self.objects = {}

    def add(self, device, version):
        publication, objects = artifact(device, version)
        self.objects.update(objects)
        return publication

    def read(self, key):
        return self.objects[key]


def test_legacy_adapters():
    from legacy import legacy_adapters
    seed = ROOT / "registry" / "seed.json"
    with tempfile.TemporaryDirectory() as directory:
        database = Path(directory) / "registry.db"
        names = sorted(a["name"] for a in legacy_adapters(database, seed))
        expect(names == ["extract-json", "sql-helper", "summarizer", "tone-formal"], "a new deployment has the seed")
        with contextlib.closing(sqlite3.connect(database)) as db:
            db.executescript("""
                CREATE TABLE adapters (name TEXT PRIMARY KEY, base_model TEXT, latest INTEGER, static INTEGER);
                CREATE TABLE versions (name TEXT, version INTEGER, release TEXT, blob_prefix TEXT,
                                       manifest_sha256 TEXT, deleted INTEGER);
                INSERT INTO adapters VALUES ('notes', 'sim-7b-v1', 2, 0);
                INSERT INTO versions VALUES ('notes', 1, 'notes-v1', 'adapters/sim-7b-v1/notes/v1/', '', 1),
                                            ('notes', 2, 'notes-v2', 'adapters/sim-7b-v1/notes/v2/', '', 0);
            """)
        adapter, = legacy_adapters(database, seed)
        expect((adapter["name"], adapter["latest"]) == ("notes", 2), "an existing registry comes before the seed")
        expect([(v["release"], v["deleted"]) for v in adapter["versions"]] == [("notes-v1", 1), ("notes-v2", 0)],
               "versions and their deletion")


def test_catalog():
    from catalog_v2 import Catalog, Problem
    blobs = Manifests()
    first, second = blobs.add("ja-1", 1), blobs.add("ja-1", 2)
    with tempfile.TemporaryDirectory() as directory:
        def restart():
            return Catalog(os.path.join(directory, "catalog.db"), [], blobs, nodes=lambda: ["d1", "d2"])

        def refusal(*request):
            try:
                catalog.request(*request)
            except Problem as problem:
                return problem.status, problem.code
            return None

        catalog = restart()
        version = lambda n: ["guide", "versions", str(n)]  # noqa: E731
        expect(catalog.request("acme", "PUT", version(1), first)[0] == 201, "publish")
        expect(catalog.request("acme", "PUT", version(1), first)[1]["created"] is False, "publish again")
        expect(refusal("acme", "PUT", version(1), second) == (409, "version_conflict"), "a version is immutable")
        expect(refusal("birch", "PUT", version(1), first) == (409, "version_conflict"), "so is the owner of a release")
        catalog.request("acme", "PUT", version(2), second)
        expect(catalog.request("acme", "GET", ["guide"], {})[1]["latest"] == 1, "a publication does not move latest")
        expect(refusal("birch", "GET", ["guide"], {}) == (404, "adapter_not_found"), "tenants are separate")

        latest = ["guide", "aliases", "latest"]
        expect(refusal("acme", "PUT", latest, {"version": 2, "expected_version": 2}) == (409, "version_conflict"),
               "a move from another version than expected")
        expect(refusal("acme", "DELETE", version(1), {}) == (409, "alias_target"), "latest cannot be deleted")
        catalog.request("acme", "PUT", latest, {"version": 2, "expected_version": 1})
        catalog.request("acme", "PUT", ["guide", "pin"], {"version": 1})
        revision = catalog.revision()
        expect(catalog.request("acme", "DELETE", version(1), {})[1]["already_deleted"] is False, "delete")
        expect(catalog.revision() == revision + 1, "the engines are told about a deletion")

        catalog = restart()
        adapter = catalog.request("acme", "GET", ["guide"], {})[1]
        expect((adapter["latest"], adapter["pinned"]) == (2, None), "a deletion ends the pin")
        expect(refusal("acme", "PUT", version(1), first) == (409, "adapter_version_deleted"), "a deletion is final")
        expect(catalog.request("acme", "DELETE", version(1), {})[1]["already_deleted"] is True, "delete again")


def test_pins():
    from catalog_v2 import Catalog, Problem
    blobs, nodes = Manifests(), ["d1", "d2"]
    with tempfile.TemporaryDirectory() as directory:
        catalog = Catalog(os.path.join(directory, "catalog.db"), [], blobs, nodes=lambda: list(nodes))
        for name in ("a", "b", "c"):
            catalog.request("acme", "PUT", [name, "versions", "1"], blobs.add("ja-" + name, 1))
        for name in ("a", "b"):
            catalog.request("acme", "PUT", [name, "pin"], {"version": 1})
        try:
            catalog.request("acme", "PUT", ["c", "pin"], {"version": 1})
            raise Failure("a tenant has three pins")
        except Problem as problem:
            expect(problem.code == "pin_quota", "quota")

        def homes():
            return {row["name"]: row["pin_node"] for row in catalog.engine_inventory()[1] if row["pinned"]}

        expect(homes() == {"a": "d1", "b": "d2"}, "pins are spread")
        expect(not catalog.move_pins() and homes() == {"a": "d1", "b": "d2"}, "pins stay where they are")
        nodes.remove("d1")
        expect(catalog.move_pins() and homes() == {"a": "d2", "b": "d2"}, "the pins of a lost node move")


def test_deletion_waits_for_every_engine():
    from leases import FENCE_SECONDS, Leases
    now = [100.0]
    leases = Leases(["d1", "d2"], 1, clock=lambda: now[0])
    leases.advance(2)
    expect(leases.renew("d1", 1) == 2, "a poll brings the new revision at once")
    settled = threading.Event()
    threading.Thread(target=lambda: (leases.settle(2), settled.set()), daemon=True).start()
    leases.renew("d1", 2)
    expect(not settled.is_set(), "d2 can still start a load")
    now[0] += FENCE_SECONDS
    leases.advance(2)
    expect(settled.wait(10), "an engine that is silent has no lease any more")


def test_requests_share_a_registry_connection():
    from leases import Leases
    from registryd import Catalog, Registry
    with tempfile.TemporaryDirectory() as directory:
        catalog = Catalog(os.path.join(directory, "catalog.db"), [], Manifests(), nodes=lambda: [])
        server = Registry(("127.0.0.1", 0), catalog, Leases([], catalog.revision()))
        threading.Thread(target=server.serve_forever, daemon=True).start()
        connection = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=10)
        statuses = []
        for method, route in (("PUT", ""), ("DELETE", "/guide/pin"), ("GET", "/"), ("GET", "")):
            connection.request(method, "/internal/v2/adapters" + route, b'{"version": 1}', {"X-Juniper-Tenant": "acme"})
            response = connection.getresponse()
            response.read()
            statuses.append(response.status)
        connection.close()
        server.shutdown()
        server.server_close()
        expect(statuses == [400, 404, 400, 200], "a body that is not used does not reach the next request")


def test_transfers_from_a_faulty_store():
    from blobstore import BlobMissing, BlobStore
    from syncer import validated_manifest
    data = os.urandom(3 << 20)
    publication, blobs = artifact("ja-1", 1)
    objects, faults = {"/weights": data, **{"/" + key: blob for key, blob in blobs.items()}}, []

    def respond(request, _):
        blob, fault = objects.get(request.path), faults.pop(0) if faults else None
        if blob is None:
            send(request, 404, b"")
        elif fault == "refused":
            send(request, 503, b"")
        elif fault == "altered":
            send(request, 200, blob[:-1] + bytes([blob[-1] ^ 1]))
        elif fault in ("cut", "stalled"):
            send(request, 200, blob, sent=len(blob) // 2)
            if fault == "stalled":
                time.sleep(3)
        else:
            send(request, 200, blob)

    with local_server(respond) as url, tempfile.TemporaryDirectory() as directory:
        store = BlobStore(url, "token", stall=0.5)
        faults[:] = ["refused", "cut", "stalled"]
        expect(store.read("weights", limit=4 << 20) == data, "a small object")
        path = Path(directory) / "weights"
        path.write_bytes(bytes(len(data)))
        faults[:] = ["altered", "cut", "stalled", "refused"]
        store.download("weights", path, len(data), hashlib.sha256(data).hexdigest())
        expect(path.read_bytes() == data, "a file")
        try:
            store.read("other")
            raise Failure("a missing object was read")
        except BlobMissing:
            pass
        faults[:] = ["altered"]
        raw, _ = validated_manifest(store, publication)
        expect(hashlib.sha256(raw).hexdigest() == publication["manifest_sha256"], "a manifest")
        try:
            validated_manifest(store, {**publication, "manifest_sha256": "0" * 64})
            raise Failure("a manifest with another digest was accepted")
        except ValueError:
            pass


def test_weight_cache():
    import syncer
    from blobstore import BlobStore
    publication, objects = artifact("ja-1", 1, os.urandom(16 << 20))
    with local_server(lambda request, _: send(request, 200, objects[request.path[1:]])) as url:
        with tempfile.TemporaryDirectory() as directory:
            store = BlobStore(url, "token")
            target = syncer.materialize(store, publication, directory)
            weights = target / "adapter-0000.bin"
            expect(target.name == "ja-1-r1" and syncer.intact(target), "a complete directory")
            expect(not list((Path(directory) / "juniper" / "staging").iterdir()), "nothing is left behind")
            time.sleep(0.05)  # File times have a resolution of some milliseconds.
            with weights.open("r+b") as stream:
                stream.write(b"damaged")
            expect(not syncer.intact(target), "a damaged file is noticed")
            syncer.materialize(store, publication, directory)
            expect(weights.read_bytes() == objects[publication["blob_prefix"] + "adapter-0000.bin"], "and replaced")


def test_engine_service_survives_the_engine():
    with tempfile.TemporaryDirectory() as directory:
        app, data = Path(directory) / "app", Path(directory) / "data"
        model, binaries = data / "juniper" / "models" / "sim-7b-v1", app / ".idd-build" / "bin"
        for folder in (model, binaries):
            folder.mkdir(parents=True)
        (model / "MANIFEST.json").write_text('{"files": []}')
        (binaries / "engine").symlink_to(shutil.which("false"))  # An engine that always fails.
        environment = {**os.environ, "PYTHONPATH": str(ROOT / "registry"), "IDD_APP_DIR": str(app),
                       "IDD_DATA_DIR": str(data), "JUNIPER_BLOBSTORE": '{"url": "", "token": ""}'}
        service = subprocess.Popen([sys.executable, str(ROOT / "deploy" / "node_engine.py")], env=environment,
                                   stderr=subprocess.PIPE, text=True)
        reports = [service.stderr.readline() for _ in range(2)]
        service.terminate()
        service.communicate()
        expect(all("the engine ended with 1" in report for report in reports), "it is started again: %s" % reports)
        expect(service.returncode == 0, "SIGTERM ends the service")


def test_deploy_plan():
    import deploy
    inventory = json.loads((ROOT.parent / "task" / "topology.json").read_text())
    services, endpoints = deploy.plan(inventory)
    expect([s[1] for s in services][0] == "registry" and services[-1][1] == "router", "start order")
    expect(len(endpoints["services"]["engine"]) == 4, "four engine endpoints")
    expect(set(endpoints["services"]) >= {"llm", "admin", "metrics", "engine"}, "required services")


def test_sdk_client():
    import juniper
    busy = json.dumps({"error": {"code": "adapter_capacity", "message": "full"}}).encode()
    events = [{"choices": [{"index": 0, "delta": {"role": "assistant"}, "finish_reason": None}], "adapter": None},
              {"choices": [{"index": 0, "delta": {"content": "Hi"}, "finish_reason": None}]},
              {"choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]}]
    unfinished = b"".join(b"data: " + json.dumps(event).encode() + b"\n\n" for event in events)
    requests, script = [], []

    def respond(request, body):
        requests.append((request.headers["Idempotency-Key"], request.headers["X-Juniper-Request-Id"], body))
        send(request, *script.pop(0))

    def chat(*responses):
        script[:], requests[:] = responses, []
        try:
            result = client.chat("sim-7b-v1", [{"role": "user", "content": "hi"}], stream=True)
            return result.text, result.attempts
        except juniper.JuniperError as error:
            return error.code, error.attempts

    with local_server(respond) as url:
        client = juniper.Client(url, "sk-test")
        definite = {"X-Juniper-Definite": "true", "Retry-After": "0"}
        expect(chat((503, busy, definite), (200, unfinished + b"data: [DONE]\n\n")) == ("Hi", 2), "a definite refusal")
        expect(len(requests) == 2 and len(set(requests)) == 1, "a retry is the same request")
        expect(chat((503, busy)) == ("adapter_capacity", 1), "a refusal that is not definite")
        expect(chat((200, unfinished)) == ("connection", 1), "a stream without [DONE]")


OFFLINE = [test_legacy_adapters, test_catalog, test_pins, test_deletion_waits_for_every_engine,
           test_requests_share_a_registry_connection, test_transfers_from_a_faulty_store, test_weight_cache,
           test_engine_service_survives_the_engine, test_deploy_plan, test_sdk_client]


# ---------------------------------------------------------------- deployment tests

class Api:
    def __init__(self, address, key):
        host, _, port = address.rpartition(":")
        self.host, self.port, self.key = host, int(port), key

    def call(self, method, path, body=None, key=None, headers=None):
        connection = http.client.HTTPConnection(self.host, self.port, timeout=60)
        try:
            all_headers = {"Authorization": "Bearer " + (key if key is not None else self.key),
                           "Content-Type": "application/json"}
            all_headers.update(headers or {})
            connection.request(method, path, body=None if body is None else json.dumps(body), headers=all_headers)
            response = connection.getresponse()
            return response.status, dict(response.getheaders()), response.read()
        finally:
            connection.close()


def chat_body(adapter=None, stream=False, seed=7):
    body = {"model": "sim-7b-v1", "messages": [{"role": "user", "content": "selftest " + str(seed)}],
            "max_tokens": 16, "temperature": 0, "seed": seed, "stream": stream}
    if adapter:
        body["adapter"] = adapter
    if stream:
        body["stream_options"] = {"include_usage": True}
    return body


def sse_payloads(raw):
    out = []
    for block in raw.split(b"\n\n"):
        for line in block.split(b"\n"):
            if line.startswith(b"data:"):
                out.append(line[5:].strip())
    return out


def deployment_tests(api):
    def base_nonstream():
        status, _, raw = api.call("POST", "/v1/chat/completions", chat_body())
        expect(status == 200, "status %d" % status)
        value = json.loads(raw)
        expect(value["usage"]["completion_tokens"] >= 1, "usage reported")

    def base_stream():
        status, headers, raw = api.call("POST", "/v1/chat/completions", chat_body(stream=True))
        expect(status == 200, "status %d" % status)
        payloads = sse_payloads(raw)
        expect(payloads and payloads[-1] == b"[DONE]", "stream ends with [DONE]")

    def deterministic():
        first = json.loads(api.call("POST", "/v1/chat/completions", chat_body(seed=11))[2])
        second = json.loads(api.call("POST", "/v1/chat/completions", chat_body(seed=11))[2])
        expect(first["choices"][0]["message"]["content"] == second["choices"][0]["message"]["content"], "greedy output repeats")

    def legacy_adapter():
        for reference in ("summarizer", "summarizer@1"):
            status, headers, raw = api.call("POST", "/v1/chat/completions", chat_body(adapter=reference))
            expect(status == 200, "%s: status %d: %s" % (reference, status, raw[:200]))
            bound = {"name": "summarizer", "version": 1, "release": "summarizer-v1"}
            expect(json.loads(raw)["adapter"] == bound, "%s: bound to another version" % reference)
            expect(headers.get("X-Juniper-Adapter-Release") == bound["release"], "%s: release header" % reference)

    def unauthorized():
        status, _, _ = api.call("POST", "/v1/chat/completions", chat_body(), key="wrong-key")
        expect(status == 401, "status %d" % status)

    def invalid():
        body = chat_body()
        body["max_tokens"] = 0
        status, _, _ = api.call("POST", "/v1/chat/completions", body)
        expect(status == 400, "status %d" % status)

    def unknown_model():
        body = chat_body()
        body["model"] = "sim-3b-v1"
        status, _, _ = api.call("POST", "/v1/chat/completions", body)
        expect(status == 404, "status %d" % status)

    def unknown_adapter():
        for reference, expected in (("no-such-adapter", 404), ("summarizer@999", 404), ("Summarizer", 400)):
            status, _, _ = api.call("POST", "/v1/chat/completions", chat_body(adapter=reference))
            expect(status == expected, "%s: status %d" % (reference, status))

    return [base_nonstream, base_stream, deterministic, legacy_adapter, unauthorized, invalid, unknown_model,
            unknown_adapter]


def run(tests, suite_name):
    suite = ET.Element("testsuite", name=suite_name)
    failures = 0
    for test in tests:
        case = ET.SubElement(suite, "testcase", classname=suite_name, name=test.__name__)
        started = time.monotonic()
        try:
            test()
        except Exception as error:  # noqa: BLE001 - every failure is reported
            failures += 1
            node = ET.SubElement(case, "failure", message=str(error))
            node.text = traceback.format_exc()
        case.set("time", "%.3f" % (time.monotonic() - started))
    suite.set("tests", str(len(tests)))
    suite.set("failures", str(failures))
    return suite, failures


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--endpoints", type=Path)
    parser.add_argument("--offline", action="store_true")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if not args.offline and args.endpoints is None:
        parser.error("give --endpoints or --offline")
    if args.offline:
        suite, failures = run(OFFLINE, "juniper.offline")
    else:
        endpoints = json.loads(args.endpoints.read_text())
        key = os.environ.get(TENANT_KEY_ENV, "sk-juniper-dev-acme")
        suite, failures = run(deployment_tests(Api(endpoints["services"]["llm"][0], key)), "juniper.deployment")
    args.out.parent.mkdir(parents=True, exist_ok=True)
    root = ET.Element("testsuites")
    root.append(suite)
    ET.ElementTree(root).write(args.out, encoding="utf-8", xml_declaration=True)
    print("%s: %d tests, %d failures" % (suite.get("name"), len(suite), failures))
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
