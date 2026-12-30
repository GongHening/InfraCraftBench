# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The whole evaluation against a small service in memory: a conforming one passes, each defect fails its check."""
from collections import Counter, OrderedDict, defaultdict
import copy
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import importlib.util
import json
from pathlib import Path
import struct
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit
import zlib

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE / "grading"), str(HERE.parents[2] / "infrastructure/simaccel/oracle")]

import deployment
import driver
import evaluator
import relay
import sdk_matrix
import snapshot
from driver import ADMIN, DEVICES, GATEWAYS, MODEL, TENANTS

BLOCK = 16
POOL = evaluator.DEVICE_BLOCKS


def route(prefix, content):
    """The engine that the shipped rendezvous router picks, with the tenant as an optional key prefix."""
    def fnv(data, value, prime, bits):
        for byte in data:
            value = (value ^ byte) * prime % 2**bits
        return value
    key = prefix + format(fnv(content.encode(), 0x811c9dc5, 0x01000193, 32), "x")
    return max(DEVICES, key=lambda node: fnv(f"{key}\0{node}".encode(), 0xcbf29ce484222325, 0x100000001b3, 64))


class Clock:
    """A clock that sleeping advances, so that the waits of the protocol cost no time."""
    def __init__(self):
        self.now = 1_000_000_000_000
        self.lock = threading.Lock()

    def advance(self, ns):
        with self.lock:
            self.now += int(ns)
            return self.now

    def sleep(self, seconds):
        self.advance(max(0, seconds) * 1e9)
        time.sleep(.0002)

    def monotonic_ns(self):
        return self.advance(1000)

    def monotonic(self):
        return self.monotonic_ns() / 1e9

    def time_ns(self):
        return self.monotonic_ns() + 1_767_225_600_000_000_000

    def time(self):
        return self.time_ns() / 1e9


class WordOracle:
    """One token per word."""
    vocabulary = {}

    def encode_chat(self, messages):
        tokens = [1]
        for message in messages:
            words = [self.vocabulary.setdefault(word, 100 + len(self.vocabulary)) for word in message["content"].split()]
            tokens += [4 if message["role"] == "system" else 5, *words, 7]
        return tokens + [6]

    def run(self, *, prompt_tokens, max_tokens, seed):
        token = zlib.crc32(json.dumps(prompt_tokens).encode()) % 30000
        return dict(prompt_tokens=len(prompt_tokens), completion_tokens=1, tokens=[token], text=f"w{token}",
                    finish_reason="length")


class Service:
    """The HTTP interfaces and the device records of a deployment. `defects` names the rules it breaks."""
    def __init__(self, evaluation, root, clock, defects):
        self.ev, self.root, self.clock, self.defects = evaluation, root, clock, defects
        self.lock = threading.RLock()
        self.tenants = {t["tenant_id"]: copy.deepcopy(t) for t in evaluation.tenants}
        self.keys = {k["key"]: dict(k, tenant=t["tenant_id"], revoked=False) for t in evaluation.tenants for k in t["keys"]}
        self.prompts, self.versions = {}, Counter()
        self.caches = {node: defaultdict(OrderedDict) for node in DEVICES}
        self.shared = {node: {} for node in DEVICES}
        self.hits = {node: Counter() for node in DEVICES}
        self.ledger, self.audit = [], []
        self.partitioned, self.sequences, self.burst = False, Counter(), 0
        self.records = {node: dict(tags=[], seq=[], tok=[], step=[], ent=[]) for node in DEVICES}
        self.collided = {}
        for pair in evaluator.COLLISIONS:
            first, second = (tuple(evaluation.oracle.encode_chat(
                [dict(role="user", content=text + evaluator.COLLISION_TAIL)])[:BLOCK]) for text in pair)
            self.collided[second] = first

    # Device ------------------------------------------------------------------------------------------

    def execute(self, node, tag, prompt, start, seed, tokens):
        record = self.records[node]
        self.sequences[node] += 1
        seq = step = self.sequences[node]
        now = self.clock.monotonic_ns()
        record["tags"].append(f"{seq}\t{tag}\n")
        record["seq"].append((now, seq, 0, seed % 2**64, 1, 0, seq, 0, 0, 1, 0))
        record["step"].append((step, 0, now, 0, now + 1000, *[0] * 11, *[0] * 4, 0))
        record["ent"].append((step, seq, start, len(prompt) - start, 0))
        record["tok"] += [(step, now, seq, 0, 0, 0, token, seq, 0, 1, 0) for token in tokens]
        return now

    def cache(self, node, tenant):
        return self.caches[node][0 if self.defects & {"global-namespace", "global-lru"} else tenant]

    def key(self, tenant, prefix):
        if "truncated-key" in self.defects and prefix[:BLOCK] in self.collided:
            prefix = self.collided[prefix[:BLOCK]] + prefix[BLOCK:]
        return (tenant, prefix) if "global-lru" in self.defects else prefix

    def store(self, node, tenant, prompt, start):
        cache = self.cache(node, tenant)
        for end in range(len(prompt) // BLOCK * BLOCK, 0, -BLOCK):
            key = self.key(tenant, tuple(prompt[:end]))
            if end > start or key in cache:
                cache[key] = True
                cache.move_to_end(key)
        while len(cache) > (POOL if self.defects & {"global-lru", "no-quota"} else 32):
            cache.popitem(last=False)

    def generate(self, node, tag, tenant, prompt, item, seed, tokens):
        cache, shared, p0 = self.cache(node, tenant), 0, 0
        for end in range(BLOCK, len(prompt), BLOCK):
            prefix = tuple(prompt[:end])
            if self.key(tenant, prefix) in cache:
                p0 = end
            elif item and end <= item["full"] and self.shared[node].get(item["name"]) == item["version"]:
                p0 = shared = end
            else:
                break
        self.execute(node, tag, prompt, p0, seed, tokens)
        self.store(node, tenant, prompt, shared)
        self.hits[node][tenant, "tenant"] += p0 - shared
        self.hits[node][tenant, "shared"] += shared
        return p0, shared

    def write_records(self):
        formats = dict(seq=(b"SIMASEQ1", "<QQQQQQIIIHH"), tok=(b"SIMATOK1", "<QQQQQIIIIQQ"),
                       step=(b"SIMASTP1", "<" + "Q" * 16 + "IIIIQ"), ent=(b"SIMAENT1", "<QQIII"))
        for node, record in self.records.items():
            folder = self.root / "events" / node / "events"
            folder.mkdir(parents=True)
            (folder / "tags.log").write_text("".join(record["tags"]))
            for kind, (magic, fields) in formats.items():
                (folder / f"{kind}-1.bin").write_bytes(
                    magic.ljust(32, b"\0") + b"".join(struct.pack(fields, *row) for row in record[kind]))

    # HTTP --------------------------------------------------------------------------------------------

    def request(self, role, path, *, key=None, method="GET", body=None, rid=None, timeout=60):
        row = dict(role=role, path=path, method=method, request_id=rid, body=body, chunks=[], headers={}, raw="",
                   tenant_key=key is not None and key != ADMIN, tenant=self.ev.owner_by_key.get(key),
                   started_ns=self.clock.monotonic_ns(), unix_ms=self.clock.time_ns() // 1_000_000)
        route = urlsplit(path)
        query = {name: values[0] for name, values in parse_qs(route.query).items()}
        try:
            status, value, headers = self.answer(role, method, route.path, query, key, body, rid)
        except PermissionError as exc:
            status, name = exc.args
            headers = {"x-lf-definite": "true"} if "no-definite" not in self.defects else {}
            if status == 503:
                headers["retry-after"] = "1"
            value = dict(error=dict(type="error", code=name, message="refused"))
        row.update(status=status, headers=headers, raw=value if isinstance(value, str) else json.dumps(value))
        for line in row["raw"].splitlines() if status == 200 else ():
            if line.startswith("data: "):
                row["chunks"].append([self.clock.monotonic_ns(), line])
        row["ended_ns"] = self.clock.monotonic_ns()
        self.ev.calls.append(row)
        return row

    def answer(self, role, method, path, query, key, body, rid):
        if path in ("/readyz", "/healthz"):
            return 200, {}, {}
        if path == "/metrics":
            lines = [f'lf_cache_hit_tokens_total{{tenant="{t}",namespace="{n}"}} {v}'
                     for (t, n), v in self.hits.get(role, {}).items()]
            return 200, "\n".join(lines) + "\n", {}
        if path.startswith("/admin/"):
            if role in DEVICES and "engine-admin-open" in self.defects:
                return 200, dict(blocks=[]), {}
            if role in DEVICES + GATEWAYS:
                raise PermissionError(404, "not_found")
            if key != ADMIN:
                raise PermissionError(401, "permission_denied")
            with self.lock:
                return self.admin(method, path, query, body)
        with self.lock:
            record = self.keys.get(key)
            if not record:
                raise PermissionError(401, "invalid_api_key")
            if role == "c3" and self.partitioned:
                raise PermissionError(503, "auth_unavailable")
            if record["revoked"] and not (role == "c2" and record["revoked"] == "restored"):
                raise PermissionError(401, "key_revoked")
            tenant = self.tenants[record["tenant"]]
            policy = copy.deepcopy(tenant)
        if path == "/v1/whoami":
            return 200, {k: tenant[k] for k in ("tenant_id", "name", "shared_opt_in")} | dict(key_id="k"), {}
        if path in ("/v1/usage", "/v1/audit/shared-hits"):
            if query.get("tenant_id", str(tenant["tenant_id"])) != str(tenant["tenant_id"]):
                raise PermissionError(403, "permission_denied")
            if path == "/v1/usage":
                return 200, self.usage(tenant["tenant_id"], query), {}
            return 200, dict(data=[r for r in self.audit if r["tenant_id"] == tenant["tenant_id"]]), {}
        return self.chat(role, policy, body, rid)

    def usage(self, tenant, query):
        start, end = ((0, 2**60) if "usage-window" in self.defects else
                      (int(query["from"]) * 1000, int(query["to"]) * 1000))
        rows = [r for r in self.ledger if r["tenant_id"] == tenant and start <= r["admitted_ms"] < end]
        return dict(tenant_id=tenant, requests=len(rows), **{f: sum(r[f] for r in rows) for f in evaluator.FIELDS})

    def admin(self, method, path, query, body):
        name = path.split("/")[-1]
        if path == "/admin/v1/prompts" and method == "POST":
            text, name = body["text"], body["prompt_id"]
            tokens = self.ev.oracle.encode_chat([dict(role="system", content=text)])[:-1]
            full = len(tokens) // BLOCK * BLOCK
            if full + sum(p["full"] for n, p in self.prompts.items() if n != name) > 32 * BLOCK:
                if "rejected-publish-clears" in self.defects:
                    self.prompts.clear()
                raise PermissionError(409, "shared_capacity_exceeded")
            self.versions[name] += 1
            item = dict(name=name, version=self.versions[name], text=text, full=full)
            self.prompts[name] = item
            for node in DEVICES:
                if "missing-warm-up" not in self.defects or node != "d3":
                    self.execute(node, f"sys:lfs:{name}:{item['version']}", tokens, 0, 0, [])
                    self.shared[node][name] = item["version"]
            return 201, self.listed(item), {}
        if path == "/admin/v1/prompts":
            return 200, dict(data=[self.listed(item) for item in self.prompts.values()]), {}
        if path.startswith("/admin/v1/prompts/"):
            del self.prompts[name]
            return 200, {}, {}
        if method == "PATCH":
            self.tenants[int(name)].update(copy.deepcopy(body))
            return 200, self.tenants[int(name)], {}
        if name == "revoke":
            wanted = path.split("/")[-2]
            for key in self.keys.values():
                if key["key_id"] == wanted:
                    key["revoked"] = key["revoked"] or True
            return 200, {}, {}
        if path == "/admin/v1/usage":
            return 200, self.usage(int(query["tenant_id"]), query), {}
        return 200, dict(data=list(self.audit) if "audit" in path else []), {}

    @staticmethod
    def listed(item):
        return dict(prompt_id=item["name"], version=item["version"], full_blocks=item["full"] // BLOCK)

    def chat(self, role, tenant, body, rid):
        if "model" not in body:
            raise PermissionError(400, "invalid_request")
        if body["model"] != MODEL:
            raise PermissionError(404, "model_not_found")
        item, messages = None, body["messages"]
        if name := body.get("lf_prompt_ref"):
            if name not in self.prompts:
                raise PermissionError(404, "prompt_not_found")
            item = self.prompts[name]
            messages = [dict(role="system", content=item["text"]), *messages]
        admitted = self.clock.time_ns() // 1_000_000
        prompt = self.ev.oracle.encode_chat(messages)
        node = route("" if "global-namespace" in self.defects else f"{tenant['tenant_id']}/", messages[0]["content"])
        event = dict(request_id=rid, tag="tag-" + rid, submitted_tag=rid, device=node, start_ns=self.clock.monotonic_ns(),
                     start_ms=self.clock.time_ns() // 1_000_000, hold=self.hold(node, rid), status=200)
        event["forwarded_ns"] = self.clock.monotonic_ns()
        with self.lock:
            refused = False
            if body["messages"][0]["content"].startswith("Sample "):
                self.burst += 1
                refused = self.burst % 6 == 0
            seed = 0 if "float-seed" in self.defects else body["seed"]
            answer = self.ev.oracle.run(prompt_tokens=prompt, max_tokens=3, seed=seed)
            if not refused or "work-for-refused" in self.defects:
                p0, shared = self.generate(node, event["tag"], tenant["tenant_id"], prompt,
                                           item if tenant["shared_opt_in"] else None, seed, answer["tokens"])
            with (self.root / "dispatch" / node / "requests.jsonl").open("a") as log:
                log.write(json.dumps(dict(event, status=503 if refused else 200)) + "\n")
            if refused:
                raise PermissionError(503, "overloaded")
            if "truncated-key" in self.defects and tuple(prompt[:BLOCK]) in self.collided:
                answer["text"] = "wrong"
            rates, m, n = tenant["prices_nano"], len(prompt), answer["completion_tokens"]
            self.ledger.append(dict(
                request_id=rid, tenant_id=tenant["tenant_id"], model=MODEL, admitted_ms=admitted, prompt_tokens=m,
                cached_tokens=p0 - shared, shared_cached_tokens=shared, completion_tokens=n,
                charge_nano=(m - p0) * rates["input"] + (p0 - shared) * rates["cached"]
                + shared * rates["shared_cached"] + n * rates["output"]))
            if shared:
                self.audit.append(dict(ts_ms=admitted, tenant_id=tenant["tenant_id"], request_id=rid,
                                       prompt_id=item["name"], prompt_version=item["version"], hit_tokens=shared))
        usage = dict(prompt_tokens=m, completion_tokens=n, total_tokens=m + n,
                     prompt_tokens_details=dict(cached_tokens=p0, shared_cached_tokens=shared))
        headers = {"x-lf-request-id": rid}
        if "cache-owner-header" in self.defects:
            headers["x-lf-cache"] = f"blocks={p0 // BLOCK}; owner={tenant['tenant_id']}"
        if not body["stream"]:
            return 200, dict(choices=[dict(message=dict(role="assistant", content=answer["text"]),
                                           finish_reason=answer["finish_reason"])], usage=usage), headers
        events = [dict(choices=[dict(delta=dict(content=answer["text"]))]),
                  dict(choices=[dict(delta={}, finish_reason=answer["finish_reason"])]), dict(choices=[], usage=usage)]
        return 200, "".join(f"data: {json.dumps(e)}\n\n" for e in events) + "data: [DONE]\n\n", headers

    def hold(self, node, rid):
        for slot in ("X", "Y"):
            barrier = self.root / "holds" / slot
            if barrier.exists() and barrier.read_text() == rid:
                held = self.clock.monotonic_ns()
                (self.root / "dispatch" / node / (slot + ".arrived")).touch()
                while barrier.exists():
                    time.sleep(.0005)
                return dict(slot=slot, held_ns=held, expired=False)
        return None

    # Evaluator hooks ---------------------------------------------------------------------------------

    def operation(self, action):
        if action == "partition-c3":
            self.partitioned = True
        elif action == "heal-c3":
            self.partitioned = False
        elif action == "restart-c2" and "saved-keys" in self.defects:
            for key in self.keys.values():
                key["revoked"] = key["revoked"] and "restored"
        elif action == "export-ledger":
            (self.root / "ledger.jsonl").write_text("".join(json.dumps(row) + "\n" for row in self.ledger))
        return dict(ok=True, exit_code=0, finish_ns=self.clock.monotonic_ns())

    def stats(self, stage, methods=()):
        used = {node: sum(map(len, caches.values())) + sum(p["full"] // BLOCK for p in self.prompts.values())
                for node, caches in self.caches.items()}
        if stage == "replay":
            self.write_records()
        return {node: dict(RotateLogs={}, GetAdminStats=dict(device=dict(kv_blocks_allocated=used[node])))
                for node in DEVICES}

    def sdk_calls(self):
        results = {}
        for language in sdk_matrix.LANGUAGES:
            value = dict(tenant_id=str(TENANTS[0]))
            results[language] = [dict(result="ok", attempts=1, value=value) for _ in range(2)]
            for stream in (False, True):
                row = self.ev.submit(0, f"{language} fixture {stream}.", phase="sdk-e2e", stream=stream)
                oracle = row["oracle"]
                results[language].append(dict(result="ok", attempts=1, value=dict(
                    request_id=row["request_id"], text=oracle["text"], finish_reason=oracle["finish_reason"],
                    usage={k: str(oracle[k]) for k in ("prompt_tokens", "completion_tokens")})))
        return results


def run_evaluation(defects=(), **replaced):
    """The checks of one seed. `replaced` overrides methods of the evaluation."""
    clock = Clock()
    with tempfile.TemporaryDirectory() as folder, \
            patch.object(evaluator, "Oracle", return_value=WordOracle()), \
            patch.object(evaluator, "OUT", Path(folder)), patch.object(evaluator, "EVENTS", Path(folder) / "events"), \
            patch.object(evaluator, "DISPATCH", Path(folder) / "dispatch"), \
            patch.object(evaluator, "time", clock), patch.object(snapshot, "time", clock), \
            patch.dict("os.environ", S14_LAUNCH_NS="0"), patch.object(evaluator.traceback, "print_exc"):
        root = Path(folder)
        (root / "holds").mkdir()
        for node in DEVICES:
            (root / "dispatch" / node).mkdir(parents=True)
        ev = evaluator.Evaluation(140011)
        service = Service(ev, root, clock, set(defects))
        ev.request, ev.operation, ev.administrator_stats = service.request, service.operation, service.stats
        ev.sdk_e2e = service.sdk_calls
        ev.deploy_commands = lambda: dict(problems=[])
        ev.sdk_matrix = lambda: {}
        for name, method in replaced.items():
            setattr(ev, name, method)
        run = snapshot.run
        with patch.object(snapshot, "run", lambda *args, traces: run(*args, holds=root / "holds", traces=traces)), \
                patch("xml.etree.ElementTree.parse") as parse:
            parse.return_value.getroot.return_value = evaluator_unit_report()
            ev.workload()
            ev.evaluate()
        return json.loads((root / "checks.json").read_text()), ev


def evaluator_unit_report():
    from xml.etree import ElementTree
    return ElementTree.fromstring("<testsuite><testcase/></testsuite>")


SERVICE_CHECKS = {check["id"].removeprefix("S14-") for check in driver.PROFILE["checks"]
                  if not check["id"].startswith(("S14-BLD", "S14-SDK"))}


def outcome(checks, wanted):
    return {name for name in SERVICE_CHECKS if checks["S14-" + name]["ok"] is wanted}


class EvaluationTests(unittest.TestCase):
    def test_conforming_service_passes_every_check(self):
        checks, ev = run_evaluation()
        self.assertEqual(ev.failures, {})
        for name in SERVICE_CHECKS:
            self.assertIs(checks["S14-" + name]["ok"], True, (name, checks["S14-" + name]))

    def test_each_defect_fails_its_checks(self):
        for defect, expected in {
            "engine-admin-open": {"OBS-003"}, "cache-owner-header": {"OBS-003"}, "truncated-key": {"CACHE-002", "OUT-001"},
            "saved-keys": {"REV-002"}, "global-lru": {"TIM-002", "EVC-002"}, "no-quota": {"EVC-001"},
            "global-namespace": {"CACHE-001", "TIM-001"}, "float-seed": {"REG-001"}, "no-definite": {"REG-001", "EVC-002"},
            "work-for-refused": {"EVC-002"}, "usage-window": {"BIL-002"}, "missing-warm-up": {"SHR-003"},
            "rejected-publish-clears": {"SHR-003"},
        }.items():
            with self.subTest(defect=defect):
                checks, _ = run_evaluation({defect})
                self.assertLessEqual(expected, outcome(checks, False))

    def test_one_failed_phase_costs_only_its_checks(self):
        def broken():
            raise RuntimeError("the fault could not be injected")
        checks, ev = run_evaluation(layout=broken)
        self.assertEqual(set(ev.failures), {"layout"})
        # The replay still covers every completion, but no completion of the phase was seen.
        self.assertEqual(outcome(checks, None) | outcome(checks, False), {"CACHE-001", "CACHE-002", "OUT-001", "BIL-001"})
        checks, _ = run_evaluation(revocation=lambda phase: broken())
        self.assertEqual(outcome(checks, None), {"REV-001", "REV-002", "REV-003", "REV-004"})
        self.assertEqual(outcome(checks, False), set())

    def test_dead_service_fails_checks_without_an_exception(self):
        ev = None

        def request(role, path, *, key=None, method="GET", body=None, rid=None, timeout=60):
            return dict(role=role, path=path, method=method, request_id=rid, body=body, chunks=[], headers={}, raw="",
                        tenant_key=key is not None, tenant=None, status=0, started_ns=1, ended_ns=2, unix_ms=1)
        checks, ev = run_evaluation(request=request, sdk_e2e=lambda: {"python": [], "typescript": []})
        self.assertEqual(ev.failures, {})
        self.assertEqual(outcome(checks, False), SERVICE_CHECKS)

    def test_malformed_answers_fail_instead_of_raising(self):
        row = dict(oracle=dict(text="a"), body=dict(stream=True), chunks=[[1, "data: 7"]], started_ns=0, headers={},
                   raw='data: {"choices": 3}\n\ndata: [DONE]\n\n')
        self.assertEqual(evaluator.mismatches(row, {})[0]["field"], "response structure")
        self.assertEqual(evaluator.mismatches(dict(row, raw="data: 7\n\ndata: [DONE]\n\n"), {})[0]["field"], "stream framing")
        self.assertIsNone(evaluator.ttft(row))
        self.assertIsNone(evaluator.code(dict(raw='{"error": "text"}')))
        self.assertEqual(evaluator.ledger_rows('{"request_id": "a"}\nlog line\n[1]\n'),
                         dict(rows=[dict(request_id="a")], malformed=2))

    def test_request_always_returns_a_row(self):
        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                try:
                    for _ in range(1 if self.path == "/complete" else 200):
                        self.wfile.write(b'data: {"n": "\xff"}\n\n')
                        self.wfile.flush()
                        time.sleep(.05)
                except OSError:
                    pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        host = "127.0.0.1"
        with patch.object(evaluator, "Oracle"), patch.dict(evaluator.PORTS, {host: server.server_port}):
            ev = evaluator.Evaluation(140011)
            row = ev.request(host, "/complete")
            self.assertEqual((row["status"], len(row["chunks"])), (200, 1))
            self.assertNotIn("error", row)
            # Every line arrives in time, the whole answer does not.
            row = ev.request(host, "/endless", timeout=.4)
            self.assertIn("no complete answer", row["error"])
            self.assertLess(row["ended_ns"] - row["started_ns"], 5e9)
            server.shutdown()
            server.server_close()
            self.assertEqual(ev.request(host, "/", timeout=1)["status"], 0)
            ev.limit = 0
            self.assertIn("used up", ev.request(host, "/")["error"])
        self.assertEqual(len(ev.calls), 4)

    def test_foreign_tenant_ids(self):
        row = dict(tenant=TENANTS[0], path="/v1/whoami", chunks=[], headers={}, raw="{}")
        self.assertEqual(evaluator.foreign_data(row), [])
        other = f"tenant {TENANTS[1]}"
        self.assertTrue(evaluator.foreign_data(dict(row, headers={"x-debug": other})))
        self.assertTrue(evaluator.foreign_data(dict(row, raw=json.dumps(dict(error=dict(message=other))))))
        self.assertFalse(evaluator.foreign_data(dict(row, raw=json.dumps(dict(content=other)))))
        self.assertFalse(evaluator.foreign_data(dict(row, path=f"/v1/usage?tenant_id={TENANTS[1]}",
                                                     raw=json.dumps(dict(error=dict(message=other))))))

    def test_collision_pairs(self):
        """The first blocks of a pair differ and share the key of block_key(0, tokens) in the starting engine."""
        words = dict(zip(WORDS, WORD_TOKENS))

        def legacy_key(tokens):
            value = 0xcbf29ce484222325
            for token in (0, *tokens):
                for byte in token.to_bytes(4, "little"):
                    value = (value ^ byte) * 0x100000001b3 % 2**64
            return (value >> 32 ^ value) & 0xffffffff
        for pair in evaluator.COLLISIONS:
            blocks = [[1, 5, 26527, 512, *(words[word] for word in text.split()[1:])] for text in pair]
            self.assertEqual([len(block) for block in blocks], [BLOCK, BLOCK])
            self.assertNotEqual(*blocks)
            self.assertEqual(*map(legacy_key, blocks))
            # Both prompts must reach one device, with and without the tenant in the routing key.
            for prefixes in (("", ""), [f"{tenant}/" for tenant in TENANTS[:2]], [f"{TENANTS[0]}/"] * 2):
                self.assertEqual(*(route(prefix, text + evaluator.COLLISION_TAIL) for prefix, text in zip(prefixes, pair)))


# The simtok token of every word of COLLISIONS with a space before it. The four tokens before the words are fixed.
WORDS = """
    basket bottle bridge castle chair doctor early eight evening farmer forest garden green heavy island
    kitchen later letter library market meadow morning mountain narrow north number painter paper purple
    quiet record report river sailor second seven signal silver simple south station stone student table
    teacher third travel village window winter yellow
""".split()
WORD_TOKENS = [
    18127, 11239, 10442, 11017, 4622, 3956, 5248, 4827, 2862, 11190, 8180, 4832, 6565, 6009, 5061, 9371,
    5128, 2350, 13716, 4394, 27898, 2324, 14339, 8391, 14786, 2931, 21519, 4237, 19326, 4029, 8441, 5934,
    5897, 13467, 2108, 5774, 11924, 3596, 3478, 14955, 8586, 6776, 16661, 2521, 15967, 4312, 11598, 5663,
    3752, 9826, 9685,
]


class DeployCommandTests(unittest.TestCase):
    def plan(self, root):
        spec = importlib.util.spec_from_file_location("s14_deploy", root / "lanternfish/deploy/deploy.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        inventory = deployment.inventory(driver.fixture(140011))
        services, endpoints = module.plan(inventory)
        started = [dict(node=node["name"], name=name, command=command, env=env) for node, name, command, env, _ in services]
        return inventory, started, json.dumps(endpoints)

    def test_configuration(self):
        inventory, started, endpoints = self.plan(driver.TASK / "solution/app")
        self.assertEqual(deployment.configuration_problems(inventory, started), [])
        self.assertEqual(deployment.endpoint_problems(endpoints), [])
        self.assertTrue(deployment.endpoint_problems(endpoints.replace("127.0.1.3:8080", "127.0.1.2:8080")))
        self.assertTrue(deployment.endpoint_problems(None))
        self.assertTrue(deployment.configuration_problems(inventory, started[1:]))
        inventory, started, _ = self.plan(driver.TASK / "environment/app")
        fields = {problem.get("field") for problem in deployment.configuration_problems(inventory, started)}
        self.assertIn("bootstrap.tenants", fields)

    def test_agent_and_status(self):
        agents = deployment.Agents(deployment.inventory([])["nodes"])
        body = dict(name="engine", command=["bin/lf-engine"], env={}, restart="on-failure")
        self.assertEqual(agents.answer("n1", "POST", "/v1/services", body)[0], 201)
        self.assertEqual(agents.answer("n1", "POST", "/v1/services", body)[0], 409)
        self.assertTrue(agents.serving("n1", 8100))
        self.assertTrue(agents.fail_engine())
        self.assertFalse(agents.serving("n1", 8100))
        self.assertEqual(agents.answer("n1", "DELETE", "/v1/services/engine", {})[0], 200)
        self.assertEqual(agents.answer("n1", "GET", "/v1/services/engine", {})[0], 404)
        good = dict(exit_code=0, stdout='{"ready": true, "services": []}\n')
        self.assertEqual(deployment.readiness_problem("", good, True), [])
        self.assertTrue(deployment.readiness_problem("", good, False))
        self.assertTrue(deployment.readiness_problem("", dict(good, exit_code=1), True))

    def test_command_runner(self):
        with tempfile.TemporaryDirectory() as folder:
            (Path(folder) / "deploy.sh").write_text('echo "$1"; [ "$1" != up ] || echo "{}" > "$5"; [ "$1" != down ] || sleep 60\n')
            reply = relay.run_deploy(Path(folder), "up", {}, 20)
            self.assertEqual((reply["exit_code"], reply["stdout"], reply["endpoints"]), (0, "up\n", "{}\n"))
            self.assertIsNone(relay.run_deploy(Path(folder), "down", {}, .5)["exit_code"])


class DriverTests(unittest.TestCase):
    def test_result_is_decided_by_the_gates(self):
        def results(**changes):
            rows = {check["id"]: [dict(ok=True)] * (1 if "BLD" in check["id"] else 3) for check in driver.PROFILE["checks"]}
            return {**rows, **{"S14-" + name.replace("_", "-"): value for name, value in changes.items()}}
        self.assertEqual(driver.decide(results())[1:], (True, "PASS"))
        # Diagnostics never change the result.
        self.assertEqual(driver.decide(results(AUD_002=[], REV_004=[dict(ok=False)] * 3))[1:], (True, "PASS"))
        self.assertEqual(driver.decide(results(HIT_001=[dict(ok=True)] * 2))[1:], (False, "INCONCLUSIVE"))
        self.assertEqual(driver.decide(results(HIT_001=[dict(ok=True), dict(ok=None), dict(ok=True)]))[2], "INCONCLUSIVE")
        rows, complete, status = driver.decide(results(HIT_001=[dict(ok=False)], OUT_001=[]))
        self.assertEqual((complete, status), (False, "FAIL"))
        self.assertEqual({row["id"]: row["status"] for row in rows if row["status"] != "PASS"},
                         {"S14-HIT-001": "FAIL", "S14-OUT-001": "INCONCLUSIVE"})

    def test_submission_tree(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder) / "tree"
            root.mkdir()
            (root / "file").write_text("x")
            (root / "inside").symlink_to("file")
            self.assertIsNone(driver.tree_problem(root))
            for target in ("../outside", "missing"):
                (root / "link").symlink_to(target)
                self.assertIn("link", driver.tree_problem(root))
                (root / "link").unlink()

    def grade(self, folder, build_status=0, **docker):
        """main() with a container runtime that starts nothing."""
        out = Path(folder) / "out"
        source = Path(folder) / "source"
        source.mkdir()

        def preflight(docker, repo, work, path):
            docker.public_runtime = work

        def start(self, role, network, command, *, mounts=(), **kwargs):
            if role == "build":
                for name in driver.ARTIFACTS:
                    file = mounts[1][0] / name
                    file.parent.mkdir(parents=True, exist_ok=True)
                    file.write_text("#!/bin/sh\n")
                    file.chmod(0o755)
                return build_status
            raise RuntimeError(f"{role} did not start")
        with patch.object(driver, "preflight", docker.get("preflight", preflight)), \
                patch.object(driver.Docker, "start", start), patch.object(driver.Docker, "network", return_value="net"), \
                patch.object(sys, "argv", ["run", "--repo", folder, "--out", str(out), "--submission", str(source)]), \
                patch("builtins.print") as printed, patch.object(driver.traceback, "print_exc"):
            code = driver.main()
        return code, out / "result.json", printed.call_args.args[0]

    def test_failed_deployment_still_has_a_result(self):
        with tempfile.TemporaryDirectory() as folder:
            code, result, _ = self.grade(folder)
            data = json.loads(result.read_text())
            self.assertEqual((code, data["status"], data["score_valid"], data["success"]), (2, "INCONCLUSIVE", False, None))
            states = {row["id"]: row["status"] for row in data["checks"]}
            self.assertEqual(states.pop("S14-BLD-001"), "PASS")
            self.assertEqual(set(states.values()), {"INCONCLUSIVE"})
            self.assertEqual(len(data["errors"]), 3)
        with tempfile.TemporaryDirectory() as folder:
            code, result, _ = self.grade(folder, build_status=1)
            data = json.loads(result.read_text())
            self.assertEqual((code, data["status"], data["score_valid"], data["success"]), (1, "FAIL", True, False))

    def test_unfit_host_has_no_result(self):
        def unfit(*args):
            raise RuntimeError("no such image")
        with tempfile.TemporaryDirectory() as folder:
            code, result, line = self.grade(folder, preflight=unfit)
            self.assertEqual(code, 3)
            self.assertFalse(result.exists())
            self.assertIn("no such image", line)


class SDKMatrixTests(unittest.TestCase):
    @staticmethod
    def send(content, **changes):
        body = dict(model=MODEL, messages=[dict(role="user", content=content)], seed=0, **changes)
        return dict(headers={"x-lf-request-id": content}, path="/v1/chat/completions", body=json.dumps(body))

    def test_body_fields_do_not_depend_on_messages(self):
        reference = dict(a=[dict(self.send("r", lf_prompt_ref="support-faq")), self.send("r")])

        def status(**changes):
            cases = {"headers-pair": dict(a=[self.send("one"), self.send("two", **changes)]), "prompt-ref": reference}
            return sdk_matrix.no_prompt_headers({"python": cases})[0]
        self.assertEqual(status(), "PASS")
        self.assertEqual(status(user="f00d"), "FAIL")

    def test_languages_with_the_same_error_do_not_agree(self):
        good = dict(error=None, results=[dict(result="ok", value={})], ops=[["chat", {}]], a=[], b=[])
        self.assertEqual(sdk_matrix.cross_language(dict(python=dict(x=good), typescript=dict(x=good)))[0], "PASS")
        for bad in (dict(good, error="EOFError"), dict(good, results=[])):
            self.assertEqual(sdk_matrix.cross_language(dict(python=dict(x=bad), typescript=dict(x=bad)))[0], "FAIL")

    def test_time_limit_leaves_failed_cases(self):
        with tempfile.TemporaryDirectory() as folder:
            observations = sdk_matrix.run(Path(folder), Path(folder), {}, 1, deadline=0)
        self.assertEqual({len(cases) for cases in observations.values()}, {19})
        for check in (sdk_matrix.auth_terminal, sdk_matrix.retry_rules, sdk_matrix.int64_exact,
                      sdk_matrix.no_prompt_headers, sdk_matrix.cross_language):
            self.assertEqual(check(observations)[0], "FAIL")


if __name__ == "__main__":
    unittest.main()
