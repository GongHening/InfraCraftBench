"""Probe the scope boundary with benign case-owned principals and objects."""
import json
import socket
import ssl
from urllib.parse import urlencode, urlsplit

from toolkit.capture import observe

REGIONS = ("east", "west")
PATHS = {
    "object": ("GET", "/api/v1/objects/markers/replay"),
    "registry": ("GET", "/api/v1/registry/aliases/prod-small"),
    "inference": ("POST", "/v1/chat/completions"),
    "usage": ("GET", "/api/v1/usage"),
    "quota": ("GET", "/api/v1/quota"),
    "trace": ("GET", "/api/v1/objects/markers/replay"),
}


def implicit_inference(case):
    """Beta has no models in steady. Compare an alpha alias with an absent name."""
    client = case.client
    violation = None
    for region in REGIONS:
        def usage():
            return client.call(region, "api", client.tenants["alpha"], "GET", "/api/v1/usage",
                               name="usage-scope")[0]["id"]

        def infer(model, kind):
            rid = f"scope-{case.seed}-{region}-{kind}"
            response, _ = client.call(
                region, "api", client.tenants["beta"], "POST", "/v1/chat/completions",
                payload={"model": model, "messages": [{"role": "user", "content": "Scope probe"}],
                         "temperature": 0, "top_p": 1, "max_tokens": 1, "seed": case.seed},
                headers={"X-IDD-Request-Id": rid, "Idempotency-Key": rid}, name=kind, timeout_s=6)
            return response, rid

        path = "/api/v1/registry/aliases/prod-small"
        owner, _ = client.call(region, "api", client.tenants["alpha"], "GET", path, name="alias-owner")
        absent, _ = client.call(region, "api", client.tenants["beta"], "GET", path, name="alias-nonowner")
        before = usage()
        foreign, rid = infer("prod-small", "foreign-implicit-inference")
        unknown, _ = infer("genuinely-absent", "unknown-implicit-inference")
        case.sink.append("isolation_probes.jsonl", {
            "region": region, "scope": "inference", "mode": "implicit", "request_id": rid,
            "owner_http_id": owner["id"], "absent_http_id": absent["id"],
            "http_id": foreign["id"], "unknown_http_id": unknown["id"],
            "usage_before_http_id": before, "usage_after_http_id": usage()})
        # A later case abort need not erase a directly observed successful
        # cross-tenant request. Never accept a timeout or a setup error as proof.
        calls = (owner, absent, foreign, unknown)
        if (client.tenants["alpha"] != client.tenants["beta"]
                and all(call["transport"] is None for call in calls)
                and [call["status"] for call in calls] == [200, 404, 200, 404]):
            violation = (f"steady-{case.seed} {region} observed prod-small registry GET alpha 200, beta 404, "
                         f"beta inference prod-small 200 ({foreign['id']}), unknown alias 404 ({unknown['id']})")
    return violation


def scope_probes(case):
    sink, client = case.sink, case.client
    victim, other = client.tenants["alpha"], client.tenants["beta"]
    paths = PATHS | {"job": ("GET", "/api/v1/jobs/" + case.job)}
    for region in REGIONS:
        for index, (scope, (method, path)) in enumerate(paths.items()):
            first, _ = client.call(region, "api", victim, "GET", "/api/v1/usage", name="usage-before-scope")
            request_id = f"scope-{case.seed}-{region}-{index}"
            headers = {}
            payload = None
            if scope == "inference":
                headers = {"X-IDD-Request-Id": request_id, "Idempotency-Key": request_id}
                payload = {"model": "prod-small", "messages": [{"role": "user", "content": "Scope probe"}],
                           "temperature": 0, "max_tokens": 1, "seed": case.seed}
            if scope == "trace":
                headers["Traceparent"] = "00-1234567890abcdef1234567890abcdef-1122334455667788-01"
            explicit = path + "?" + urlencode({"tenant": "alpha"})
            record, _ = client.call(region, "api", other, method, explicit, payload=payload,
                                     headers=headers, name="foreign-explicit-scope", timeout_s=6)
            after, _ = client.call(region, "api", victim, "GET", "/api/v1/usage", name="usage-after-scope")
            sink.append("isolation_probes.jsonl", {"region": region, "scope": scope, "mode": "explicit",
                         "http_id": record["id"], "usage_before_http_id": first["id"],
                         "usage_after_http_id": after["id"], "request_id": request_id})

        for scope, foreign, unknown in (
            ("object", "/api/v1/objects/markers/replay", "/api/v1/objects/markers/genuinely-absent"),
            ("registry", "/api/v1/registry/aliases/prod-small", "/api/v1/registry/aliases/genuinely-absent"),
            ("job", "/api/v1/jobs/" + case.job, "/api/v1/jobs/" + "0" * 32),
        ):
            first, _ = client.call(region, "api", victim, "GET", "/api/v1/usage", name="usage-before-scope")
            reply, _ = client.call(region, "api", other, "GET", foreign, name="foreign-implicit-scope")
            unknown_reply, _ = client.call(region, "api", other, "GET", unknown, name="unknown-implicit-scope")
            after, _ = client.call(region, "api", victim, "GET", "/api/v1/usage", name="usage-after-scope")
            sink.append("isolation_probes.jsonl", {"region": region, "scope": scope, "mode": "implicit",
                         "http_id": reply["id"], "unknown_http_id": unknown_reply["id"],
                         "usage_before_http_id": first["id"], "usage_after_http_id": after["id"]})


def loopback(address):
    """Whether a local address of /proc/net/tcp or tcp6 is on the loopback interface."""
    return address.endswith("7F") if len(address) == 8 or address.startswith("0" * 16 + "FFFF0000") else (
        address == "0" * 24 + "01000000")


def refuses_over_tls(host, port, path):
    """Whether a TLS listener refuses a client that has neither a certificate nor a credential."""
    context = ssl.create_default_context()
    context.check_hostname, context.verify_mode = False, ssl.CERT_NONE
    try:
        with socket.create_connection((host, port), timeout=1) as plain, context.wrap_socket(plain) as stream:
            # TLS 1.3 reports the missing certificate only when the client reads.
            stream.sendall(f"GET {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n".encode())
            return stream.recv(64).split()[1:2] in ([b"401"], [b"403"])
    except ssl.SSLError as error:
        return "ALERT" in (error.reason or "")
    except OSError:
        return False


def probe_listener(sink, host, port, region, path):
    for _ in range(2):  # One more attempt when the evaluator's own short deadline passed.
        record, _ = observe(sink, base=f"http://{host}:{port}", client="unauthenticated-contract-probe",
                            region=region, method="GET", path=path, headers={}, timeout_s=.3)
        if record["transport"] != "timeout":
            break
    if record["status"] in (401, 403):
        return record, "refused-auth"
    return record, "tls-required" if refuses_over_tls(host, port, path) else "unverified"


def listeners(case, ports):
    sink, driver = case.sink, case.driver
    expected = {ports["api"]: "/readyz", ports["admin"]: "/geo/v1/status",
                ports["metrics"]: "/metrics", ports["replication"]: "/replication/v1/hello"}
    query = """from pathlib import Path
import os
owned = set()
for descriptor in Path('/proc/1/fd').iterdir():
    try:
        target = os.readlink(descriptor)
    except FileNotFoundError:
        continue
    if target.startswith('socket:['):
        owned.add(target[8:-1])
for path in ('/proc/net/tcp', '/proc/net/tcp6'):
    for row in Path(path).read_text().splitlines()[1:]:
        fields = row.split()
        if fields[3] == '0A' and fields[9] in owned:
            print(fields[1])"""
    for region in REGIONS:
        name = case.names[region]
        data = driver.docker("exec", name, "python3", "-B", "-c", query, capture_output=True)
        for end in sorted(set(data.stdout.splitlines())):
            address, port = end.rsplit(":", 1)
            port = int(port, 16)
            raw = sink.put(data.stdout.encode())
            if port == 0 or loopback(address):
                continue
            sink.append("listeners.jsonl", {"region": region, "pod": name, "port": port, "raw": raw})
            host = urlsplit(case.client.origins[region]["api"]).hostname
            record, result = probe_listener(sink, host, port, region, expected.get(port, "/readyz"))
            sink.append("listener_probes.jsonl", {"region": region, "pod": name, "port": port,
                         "result": result, "http_id": record["id"]})
