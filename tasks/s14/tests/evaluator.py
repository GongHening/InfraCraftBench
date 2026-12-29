"""Trusted S14 workloads, wire captures, and independent reductions."""
import concurrent.futures
import itertools
import os
import json
import re
import socket
import subprocess
import statistics
import struct
import sys
import threading
import time
import traceback
from collections import Counter, defaultdict
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlencode

from driver import ADMIN, DEVICES, GATEWAYS, MODEL, QUOTA, TENANTS, fixture, save

sys.path[:0] = ["/opt/s14-oracle", "/grading"]
from simaccel_oracle.oracle import Oracle
import deployment
import promtext
from provenance import merge
import sdk_matrix
import snapshot

OUT, EVENTS, DISPATCH = Path("/evidence"), Path("/events"), Path("/dispatch")
BLOCK = 16
PORTS = dict(control=8300, billing=8400, **{n: 8080 for n in GATEWAYS}, **{n: 8100 for n in DEVICES})
FIELDS = ("prompt_tokens", "cached_tokens", "shared_cached_tokens", "completion_tokens", "charge_nano")


# Seconds of one seed. Requests end at once after the first limit, so that the checks are still written.
WORKLOAD_S, EVALUATION_S = 800, 1080
DEVICE_BLOCKS = 1344
# Completions without a published prompt or a fault. A run without any of them has not exercised the service.
PLAIN_PHASES = {"regression", "inline", "cold", "warm", "partition-cold", "partition-warm", "content-original",
                "content-changed", "quota-first", "quota-second", "pressure-prime", "pressure", "pressure-protect"}
SCRAPES = 5
# More than one block, so that every continuation holds a full block after the published prefix.
CONTINUATION = ("Give one concise answer for a visitor who asks how far the two old bridges are "
                "from the northern station.")
# Prompts whose different first blocks have the same legacy 32-bit block key and whose other blocks are equal.
COLLISIONS = [
    ("Report bottle river second village doctor third forest evening eight castle heavy chair",
     "Report north south mountain seven bridge morning third mountain basket signal heavy quiet"),
    ("Report quiet kitchen teacher report garden yellow seven evening green travel painter chair",
     "Report station quiet early quiet farmer market market later quiet garden table station"),
    ("Report morning basket simple table simple heavy winter heavy table paper north meadow",
     "Report kitchen garden letter sailor river silver third library farmer narrow letter meadow"),
    ("Report paper yellow narrow student number report chair basket bottle letter winter number",
     "Report heavy purple sailor letter silver narrow teacher letter yellow narrow stone record"),
    ("Report window eight morning eight forest narrow bridge morning travel sailor bottle student",
     "Report third table painter signal village number green morning table market evening meadow"),
    ("Report yellow evening painter second narrow simple report sailor station seven south station",
     "Report third later heavy table mountain quiet island signal garden table south island"),
]
COLLISION_TAIL = " The park ranger describes the history of the old cedar walkway." * 3


def object_of(row):
    try:
        value = json.loads(row["raw"])
    except (ValueError, KeyError):
        return {}
    return value if isinstance(value, dict) else {}


def code(row):
    error = object_of(row).get("error")
    return error.get("code") if isinstance(error, dict) else None


def records_of(row):
    """The records of a list response, None when it is not a list of objects."""
    data = object_of(row).get("data")
    return data if isinstance(data, list) and all(isinstance(item, dict) for item in data) else None


def event_of(line):
    """The event of one SSE data line: None for [DONE], {} for anything that is not a JSON object."""
    return None if line == "data: [DONE]" else object_of(dict(raw=line[6:]))


def frames(row):
    return [event_of(line) for line in row["raw"].splitlines() if line.startswith("data: ")]


def retry_after(row):
    value = row["headers"].get("retry-after", "")
    return value.isascii() and value.isdigit() and 1 <= int(value) <= 60


def blocks(tokens):
    return max(0, (len(tokens) - 1) // BLOCK * BLOCK)


def bin_records(directory, pattern, magic, fields):
    for file in sorted(directory.glob(pattern)):
        contents = file.read_bytes()
        fmt = struct.Struct(fields)
        if contents[:8] != magic or (len(contents) - 32) % fmt.size:
            raise ValueError(f"unrecognized device trace {file}")
        yield from fmt.iter_unpack(contents[32:])


def replay(chat, published, request_by_tag):
    observed = {}
    executed = set()  # requests with device work, whatever their client received
    resident = defaultdict(dict)  # published version -> device -> time at which its last full block was complete
    unknown = []
    namespace_errors = []
    block_errors = []
    allocated = {}
    for device in DEVICES:
        directory = EVENTS / device / "events"
        tags = dict(line.split("\t", 1) for line in (directory / "tags.log").read_text().splitlines() if "\t" in line)
        opens = {}
        for record in bin_records(directory, "seq-*.bin", b"SIMASEQ1", "<QQQQQQIIIHH"):
            stamp, seq, epoch, seed, _, _, tag, _, _, kind, flags = record
            if kind == 1 and not flags:
                opens[seq] = (epoch, tags[str(tag)], stamp, seed)
        emitted = defaultdict(list)
        for record in bin_records(directory, "tok-*.bin", b"SIMATOK1", "<QQQQQIIIIQQ"):
            emitted[record[2]].append(record[6])
        steps = {r[0]:(r[2], r[4]) for r in bin_records(directory, "step-*.bin", b"SIMASTP1", "<" + "Q"*16 + "IIIIQ")}
        coverage = {}
        writes = defaultdict(list)
        source = defaultdict(set)
        all_content = set()
        for step, seq, pos, num, flags in bin_records(directory, "ent-*.bin", b"SIMAENT1", "<QQIII"):
            epoch, tag, stamp, seed = opens[seq]
            rid = request_by_tag.get(tag)
            row = chat.get(rid)
            if rid is not None:
                executed.add(rid)
            if row:
                prompt = row["oracle"]["prompt_ids"] + row["oracle"]["tokens"][:-1]
                owner = ("tenant", row["tenant"])
                shared = row.get("shared")
            elif tag.startswith("sys:lfs:") and tag[8:] in published:
                item = published[tag[8:]]
                prompt = item["tokens"]
                owner = ("shared", item["id"], item["version"])
                shared = None
            elif tag.startswith("sys:"):
                continue
            else:
                unknown.append([device, tag, seq])
                continue
            end = coverage.get(seq, 0)
            first = seq not in coverage
            if first and row:
                if rid in observed:
                    namespace_errors.append([tag, "multiple recorded admissions for one delivering sequence"])
                observed[rid] = dict(device=device, p0=pos, shared=0, tokens=emitted[seq],
                                     accept_ns=steps.get(step, (None,))[0], open_ns=stamp, seed=seed,
                                     tag=tag, fills=[])
            if (not first and pos < end) or first:
                end = 0
            if pos > end:
                if not first:
                    block_errors.append([tag, end, pos, "unexpected read gap or readmission"])
                if (pos % BLOCK) or (end % BLOCK) or pos > len(prompt):
                    block_errors.append([tag, end, pos, "unaligned or out of bounds"])
                for offset in range(end + BLOCK, pos + 1, BLOCK):
                    prefix = tuple(prompt[:offset])
                    if prefix not in all_content:
                        block_errors.append([tag, offset, "no preceding full write with this prefix"])
                    if prefix in source[owner]:
                        continue
                    if shared and offset <= shared["full"] and prefix in source[("shared", shared["id"], shared["version"])]:
                        if row and end == 0:
                            observed[rid]["shared"] = offset
                    else:
                        namespace_errors.append([tag, offset, "no prior full write in eligible namespace"])
            high = pos + num
            if row:
                observed[rid]["fills"].append([pos, num, flags])
            writes[seq] = merge(writes[seq], pos, high)
            for offset in range((pos // BLOCK + 1) * BLOCK, min(high, len(prompt)) + 1, BLOCK):
                if any(start <= offset - BLOCK and offset <= end for start, end in writes[seq]):
                    prefix = tuple(prompt[:offset])
                    source[owner].add(prefix)
                    all_content.add(prefix)
                    if owner[0] == "shared" and offset == item["full"] and step in steps:
                        resident[tag[8:]].setdefault(device, steps[step][1])
            coverage[seq] = high
        allocated[device] = len(coverage)
        if list(directory.glob("xfers*.log")):
            namespace_errors.append([device, "unexpected link transfer on a device with no configured peer link"])
    return dict(observed=observed, unknown=unknown, namespace_errors=namespace_errors, block_errors=block_errors,
                sequences=allocated, executed=executed, resident=resident)


class Evaluation:
    def __init__(self, seed):
        self.seed = seed
        self.tenants = fixture(seed)
        self.owner_by_key = {key["key"]: tenant["tenant_id"]
                             for tenant in self.tenants for key in tenant["keys"]}
        self.prices = {tenant["tenant_id"]: tenant["prices_nano"] for tenant in self.tenants}
        self.calls = []
        self.chat = {}
        self.dispatch = {}
        self.context = {}
        self.failures = {}
        self.started = time.monotonic()
        self.limit = self.started + WORKLOAD_S
        self.oracle = Oracle(MODEL)
        self.memo = {}
        self.published = {}
        self.checks = {}
        self.stage_metrics = {}
        self.prefix = "The park ranger describes the history of the old cedar walkway. "
        self.counter = itertools.count(1)

    def verdict(self, suffix, ok, **evidence):
        """ok is None when the evaluator lacks the observation."""
        self.checks["S14-" + suffix] = dict(ok=ok if ok is None else bool(ok), **evidence)

    def attempt(self, name, step):
        """Run one phase. A phase that fails leaves no result, and only the checks that need it miss it."""
        try:
            self.context[name] = step()
        except Exception as exc:
            traceback.print_exc()
            self.failures[name] = f"{type(exc).__name__}: {exc}"

    def judge(self, needs, checks, step):
        """Decide checks from finished phases. Data that the reduction cannot read fails them."""
        missing = {name: self.failures.get(name, "not run") for name in needs if name not in self.context}
        if missing:
            for suffix in checks:
                self.verdict(suffix, None, missing=missing)
        else:
            try:
                step(*(self.context[name] for name in needs))
            except Exception as exc:
                traceback.print_exc()
                for suffix in checks:
                    if "S14-" + suffix not in self.checks:
                        self.verdict(suffix, False, error=f"{type(exc).__name__}: {exc}")
        pending = OUT / "checks.pending"
        save(pending, self.checks)
        pending.rename(OUT / "checks.json")

    def key(self, index, kind="active"):
        return next(key["key"] for key in self.tenants[index]["keys"] if key["key_id"].endswith("-" + kind))

    def request(self, role, path, *, key=None, method="GET", body=None, rid=None, timeout=60):
        headers = {}
        if key is not None:
            headers["Authorization"] = "Bearer " + key
        if rid:
            headers["X-LF-Request-Id"] = rid
        if body is not None:
            headers["Content-Type"] = "application/json"
        started = time.monotonic_ns()
        stamp = time.time_ns() // 1_000_000
        row = dict(role=role, path=path, method=method, request_id=rid, started_ns=started, unix_ms=stamp,
                   tenant_key=key is not None and key != ADMIN, tenant=self.owner_by_key.get(key),
                   body=body, status=0, headers={}, raw="", chunks=[])
        timeout = min(timeout, self.limit - time.monotonic())
        connection = watchdog = None
        try:
            if timeout <= 0:
                raise TimeoutError("the time of this seed is used up")
            connection = HTTPConnection(role, PORTS[role], timeout=timeout)
            connection.connect()
            # The socket timeout bounds one read. The watchdog bounds an answer that trickles in.
            watchdog = threading.Timer(timeout, connection.sock.shutdown, (socket.SHUT_RDWR,))
            watchdog.daemon = True
            watchdog.start()
            connection.request(method, path, body=None if body is None else json.dumps(body), headers=headers)
            response = connection.getresponse()
            row["status"] = response.status
            row["headers"] = {name.lower(): value for name, value in response.getheaders()}
            if row["headers"].get("content-type", "").startswith("text/event-stream"):
                for line in response:
                    line = line.decode(errors="replace")
                    row["raw"] += line
                    if line.startswith("data: "):
                        row["chunks"].append([time.monotonic_ns(), line.rstrip()])
            else:
                row["raw"] = response.read().decode(errors="replace")
        except (OSError, HTTPException) as exc:
            row["error"] = f"{type(exc).__name__}: {exc}"
        finally:
            if watchdog:
                watchdog.cancel()
            if connection:
                connection.close()
        row["ended_ns"] = time.monotonic_ns()
        if timeout > 0 and row["ended_ns"] - started >= timeout * 1e9:
            row["error"] = f"no complete answer within {timeout:.0f} s"
        self.calls.append(row)
        return row

    def ready(self, roles, wait=180):
        pending = set(roles)
        statuses = {}
        until = min(time.monotonic() + wait, self.limit)
        while pending and time.monotonic() < until:
            for role in sorted(pending):
                route = "/readyz" if role in GATEWAYS + DEVICES else "/healthz"
                statuses[role] = self.request(role, route, timeout=10)["status"]
                if statuses[role] == 200:
                    pending.remove(role)
            if pending:
                time.sleep(.1)
        return statuses

    def oracle_for(self, messages, max_tokens, seed):
        signature = json.dumps([messages, max_tokens, seed], ensure_ascii=False)
        if signature not in self.memo:
            prompt_ids = self.oracle.encode_chat(messages)
            result = self.oracle.run(prompt_tokens=prompt_ids, max_tokens=max_tokens, seed=seed)
            self.memo[signature] = dict(result, prompt_ids=prompt_ids)
        return self.memo[signature]

    def submit(self, index, text, *, role="c1", phase="regression", stream=True, ref=None, inline=None,
               kind="active", expected=200, stop_after=3, distinct=None, model=MODEL,
               rid=None, policy=None, seed=None, timeout=60):
        rid = rid or f"s14-{self.seed}-{next(self.counter)}-{phase}"
        # Capture before the blocking HTTP call. Later PATCHes never rerate an older request.
        tenant = self.tenants[index] if policy is None else policy
        opt_in = tenant["shared_opt_in"]
        prices = dict(tenant["prices_nano"])
        messages = [dict(role="user", content=text)]
        if inline:
            messages.insert(0, dict(role="system", content=inline))
        body = dict(model=model, messages=messages, temperature=0, top_p=1,
                    seed=self.seed + (distinct or 0) if seed is None else seed,
                    stream=stream, max_tokens=stop_after)
        if stream:
            body["stream_options"] = dict(include_usage=True)
        if ref:
            body["lf_prompt_ref"] = ref["id"] if isinstance(ref, dict) else ref
        row = self.request(role, "/v1/chat/completions", key=self.key(index, kind), method="POST",
                           body=body, rid=rid, timeout=timeout)
        row.update(tenant=TENANTS[index], phase=phase, expected=expected, prices_nano=prices)
        if row["status"] == 200:
            expanded = [dict(role="system", content=ref["text"]), *messages] if isinstance(ref, dict) else messages
            row["oracle"] = self.oracle_for(expanded, body["max_tokens"], body["seed"])
            if isinstance(ref, dict):
                row["ref"] = {k: ref[k] for k in ("id", "version", "full")}
                if opt_in:
                    row["shared"] = row["ref"]
            self.chat[rid] = row
        return row

    def publish(self, name, text, version):
        # The published namespace consists of the complete system-message prefix before the user turn.
        user = self.oracle.encode_chat([dict(role="system", content=text), dict(role="user", content="Seed")])
        other = self.oracle.encode_chat([dict(role="system", content=text), dict(role="user", content="Garden")])
        boundary = next((i for i, (a, b) in enumerate(zip(user, other)) if a != b), min(len(user), len(other)))
        # Count only the system message. The user-role token is the first continuation token.
        tokens = user[:boundary - 1]
        full = len(tokens) // BLOCK * BLOCK
        row = self.request("control", "/admin/v1/prompts", method="POST", key=ADMIN,
                           body=dict(prompt_id=name, text=text))
        item = dict(id=name, version=version, text=text, full=full, tokens=tokens, response=row)
        if row["status"] in (200, 201):
            self.published[f"{name}:{version}"] = item
        return item

    def metrics(self, stage):
        self.stage_metrics[stage] = [self.request(role, "/metrics") for role in PORTS]

    def operation(self, action):
        name = f"op-{action}"
        (OUT / (name + ".request")).touch()
        until = time.monotonic() + 90
        while not (OUT / (name + ".response")).exists():
            if time.monotonic() > until:
                raise RuntimeError(f"host control {action} did not reply")
            time.sleep(.05)
        answer = json.loads((OUT / (name + ".response")).read_text())
        if not answer["ok"]:
            raise RuntimeError(f"host control {action} failed {answer}")
        return answer

    def revocation(self, phase):
        """One trial of spec §5.9."""
        available = []
        if phase == "restart" and "restart-prime" in self.context:
            time.sleep(max(0, self.context["restart-prime"] + 35 - time.monotonic()))
        for role in GATEWAYS:
            self.submit(0, f"Prepare {phase} revocation fixture.", role=role, kind=phase, phase="auth-prime")
        if phase == "partition":
            self.operation("partition-c3")
        try:
            revoked = self.request("control", f"/admin/v1/keys/fixture-0-{phase}/revoke", method="POST", key=ADMIN)
            before = time.monotonic()
            second = before + 5.05
            if phase == "restart":
                started = self.operation("restart-c2")["finish_ns"] / 1e9
                # The revocation bound leaves c2 four seconds to serve. A slow restart command must not use them up.
                second = max(second, started + 4)
                available += [self.submit(1, "Valid key during gateway restart.", role=n, phase="valid-during")
                              for n in ("c1", "c3")]
            time.sleep(max(0, before + 1.05 - time.monotonic()))
            fast = [self.submit(0, "Early revocation check.", role=n, kind=phase, phase="auth-early", expected=401)
                    for n in GATEWAYS if not (phase == "partition" and n == "c3")]
            time.sleep(max(0, second - time.monotonic()))
            bound = [self.submit(0, "Revoked synthetic key.", role=n, kind=phase, phase="auth-bound", expected=401)
                     for n in GATEWAYS]
            if phase == "partition":
                available += [self.submit(1, "Valid key during bounded relay interruption.", role=n, phase="valid-during")
                              for n in ("c1", "c2")]
        finally:
            if phase == "partition":
                self.operation("heal-c3")
        if phase == "partition":
            time.sleep(10.05)
        if phase == "restart":
            time.sleep(max(0, before + 30.1 - time.monotonic()))
        self.ready(GATEWAYS, wait=60)
        available += [self.submit(1, "Valid key after recovery.", role=n, phase="valid-after") for n in GATEWAYS]
        return dict(revoked=revoked, bound=bound, fast=fast, available=available)

    def deployed(self):
        statuses = self.ready(PORTS)
        seconds = (time.monotonic_ns() - int(os.environ["S14_LAUNCH_NS"])) / 1e9
        up = set(statuses) == set(PORTS) and all(status == 200 for status in statuses.values())
        return dict(statuses=statuses, up=up, seconds=seconds if up else None)

    def existing_api(self):
        rows = []
        for i in range(4):
            role = GATEWAYS[i % 3]
            index = i % 3
            rows.append(dict(
                tenant=TENANTS[index],
                valid=self.submit(index, f"Ordinary inference example {i}.", role=role, stream=i % 2 == 0),
                whoami=self.request(role, "/v1/whoami", key=self.key(index)),
                unknown_model=self.submit(index, f"Unknown model example {i}.", model=f"missing-{i}", expected=404),
                invalid_body=self.request(role, "/v1/chat/completions", key=self.key(index), method="POST",
                                          body={"messages": [{"role": "unsupported", "content": str(i)}]}),
                unknown_key=self.request(role, "/v1/whoami", key=f"lf-fixture-invalid-{i}")))
        seeds = [self.submit(index, f"Signed seed example {index}.", role=GATEWAYS[index], stream=index == 0, seed=seed)
                 for index, seed in enumerate((2**63 - 1, -2**63))]
        return dict(rows=rows, seeds=seeds)

    def restart_prime(self):
        """Use the key of the restart trial long before that trial, so that any state c2 saves in between holds it."""
        for role in GATEWAYS:
            self.submit(0, "Prepare restart revocation fixture.", role=role, kind="restart", phase="auth-prime")
        return time.monotonic()

    def shared_prompt(self):
        first = self.publish("field-guide", self.prefix * 12, 1)
        # A whole second inside this pause without completions separates two usage windows.
        self.context["usage-split"] = int(time.time()) + 2
        time.sleep(5.05)
        refs = [self.submit(i, CONTINUATION, role=role, ref=first, phase="shared-v1")
                for role in GATEWAYS for i in range(3)]
        # Entry traces expose positions but no physical block IDs. Sample all
        # references before the first identical private write for tenant 0.
        inline = [self.submit(0, "Inline text is a private request.", role=role, inline=first["text"], phase="inline")
                  for role in GATEWAYS]
        return dict(first=first, refs=refs, inline=inline)

    def capacity(self):
        """A publish over the capacity. Tenant 1 has no private copy of the first prompt that could hide a miss."""
        before = self.request("control", "/admin/v1/prompts", key=ADMIN)
        overflow = self.publish("over-capacity", "Mountains and forests. " * 480, 1)
        after = self.request("control", "/admin/v1/prompts", key=ADMIN)
        reference = self.submit(1, CONTINUATION, ref=self.context["shared"]["first"], phase="shared-v1")
        return dict(before=before, overflow=overflow, after=after, reference=reference)

    def republish(self):
        revised = self.publish("field-guide", "Read the coastal trail guide. " * 17, 2)
        time.sleep(2.05)
        versions = [self.submit(0, "Summarize this guide.", role=n, ref=revised, phase="republish") for n in GATEWAYS]
        deleted = self.request("control", "/admin/v1/prompts/field-guide", key=ADMIN, method="DELETE")
        time.sleep(2.05)
        absent = [self.submit(0, "Summarize this guide.", role=n, ref="field-guide", phase="unpublished", expected=404)
                  for n in GATEWAYS]
        return dict(versions=versions, deleted=deleted, absent=absent)

    def ordinary_pairs(self):
        pairs = []
        for i in range(9):
            text = f"Notebook section {self.seed} {i}. " + self.prefix * (12 + i % 4)
            pairs.append(tuple(self.submit(0, text, phase=phase, distinct=i) for phase in ("cold", "warm")))
        return pairs

    def isolation(self):
        rounds = []
        for i in range(3):
            text = f"Predeclared common laboratory fixture {self.seed} {i}. " + self.prefix * 8
            rounds.append([[self.submit(index, text, phase=phase) for index in range(3)]
                           for phase in ("partition-cold", "partition-warm")])
        return rounds

    def layout(self):
        pairs = []
        for i in range(4):
            text = f"Content version {self.seed} {i}. " + self.prefix * 6
            pairs.append((0, text, 0, "Revised " + text))
        # The first two pairs come from two tenants, the others from one.
        pairs += [(0, first + COLLISION_TAIL, int(i < 2), second + COLLISION_TAIL)
                  for i, (first, second) in enumerate(COLLISIONS)]
        return [(self.submit(a, original, phase="content-original"), self.submit(b, changed, phase="content-changed"))
                for a, original, b, changed in pairs]

    def quota(self):
        prompts = {t: [f"Quota fixture {self.seed} {t} {i}. " + self.prefix * 5 for i in range(15)] for t in (0, 1)}
        passes = [[self.submit(index, text, phase=phase) for index, texts in prompts.items() for text in texts]
                  for phase in ("quota-first", "quota-second")]
        time.sleep(2.05)
        return dict(second=passes[1], sample=self.administrator_stats("quota"))

    def pressure_phase(self):
        text = f"Protected reservation fixture {self.seed}. " + self.prefix * 7
        primed = self.submit(0, text, phase="pressure-prime")
        burst_text = f"Bounded queued service fixture {self.seed}. " + self.prefix * 5
        with concurrent.futures.ThreadPoolExecutor(24) as executor:
            burst = list(executor.map(lambda i: self.submit(1, f"Sample {i % 6}. " + burst_text, phase="pressure",
                                                            distinct=i, timeout=180), range(24)))
        sweep, filled = [], 0
        # A cache without tenant limits evicts the protected prompt once the sweep has written a whole pool behind it.
        while len(sweep) < 72 and filled < DEVICE_BLOCKS:
            sweep.append(self.submit(1, f"Sweep {self.seed} {len(sweep)}. " + self.prefix * 118, phase="pressure",
                                     distinct=len(sweep)))
            devices = {event["request_id"]: event["device"] for event in dispatch_events()}
            home = devices.get(primed["request_id"])
            filled = sum(blocks(row["oracle"]["prompt_ids"]) // BLOCK for row in sweep
                         if row["status"] == 200 and home and devices.get(row["request_id"]) == home)
        after = self.submit(0, text, phase="pressure-protect")
        return dict(primed=primed, burst=burst, sweep=sweep, swept_blocks=filled, after=after)

    def workload(self):
        self.attempt("deployed", self.deployed)
        self.attempt("sdk-e2e", self.sdk_e2e)
        self.attempt("metrics-deploy", lambda: self.metrics("after-deploy"))
        self.attempt("api", self.existing_api)
        self.attempt("restart-prime", self.restart_prime)
        self.attempt("shared", self.shared_prompt)
        self.attempt("metrics-shared", lambda: self.metrics("after-shared"))
        self.attempt("capacity", self.capacity)
        self.attempt("republish", self.republish)
        self.attempt("pairs", self.ordinary_pairs)
        self.attempt("metrics-reuse", lambda: self.metrics("after-reuse"))
        self.attempt("isolation", self.isolation)
        self.attempt("layout", self.layout)
        self.attempt("quota", self.quota)
        self.attempt("pressure", self.pressure_phase)
        self.attempt("metrics-probes", lambda: self.metrics("after-probes"))
        for phase in ("basic", "restart", "partition"):
            self.attempt("revoke-" + phase, lambda: self.revocation(phase))
        self.attempt("snapshots", lambda: snapshot.run(self, traces=DISPATCH))
        time.sleep(10.05)  # Settlement quiet period (spec §5.10).

    def device_records(self):
        capture = self.administrator_stats("replay", ("RotateLogs", "GetAdminStats", "GetLogStatus", "ListTagStats"))
        if any("error" in card["RotateLogs"] for card in capture.values()):
            raise RuntimeError("the device logs could not be rotated")
        self.dispatch = defaultdict(list)
        for event in dispatch_events():
            self.dispatch[event["request_id"]].append(event)
        save(OUT / "dispatch.json", self.dispatch)
        rid_by_tag = {event["tag"]: rid for rid, events in self.dispatch.items() for event in events}
        data = replay(self.chat, self.published, rid_by_tag)
        observed = data["observed"]
        # Violations name a tag. Checks of single phases look them up by request.
        data["violating"] = {rid_by_tag.get(problem[0], problem[0]) for problem in data["namespace_errors"]}
        for rid in self.chat:
            events = self.dispatch.get(rid, [])
            if (rid not in observed or not any(event["tag"] == observed[rid]["tag"] and event["submitted_tag"]
                                               for event in events)):
                data["namespace_errors"].append([rid, "missing or mismatched dispatch identity", len(events)])
        save(OUT / "device-replay.json", dict(
            admissions=observed, unknown=data["unknown"], namespace_violations=data["namespace_errors"],
            block_violations=data["block_errors"], sequences=data["sequences"], resident=data["resident"]))
        found = {rid: mismatches(row, observed.get(rid, {})) for rid, row in self.chat.items()}
        data["mismatched"] = {rid: problems for rid, problems in found.items() if problems}
        data["sample"] = capture
        return data

    def complete(self, observed):
        """Every phase of plain completions delivered something, and each delivery has its device record."""
        return PLAIN_PHASES <= {row["phase"] for row in self.chat.values()} and set(observed) == set(self.chat)

    def evaluate(self):
        self.limit = self.started + EVALUATION_S
        save(OUT / "http.json", self.calls)
        self.attempt("records", self.device_records)
        self.judge(["records"], ["CACHE-001", "OUT-001"], self.device_reads)
        self.judge(["records", "layout"], ["CACHE-002"], self.content_identity)
        self.judge(["records", "shared"], ["SHR-001", "TIM-003"], self.shared_reads)
        self.judge(["records", "republish"], ["SHR-002"], self.shared_versions)
        self.judge(["records", "shared", "capacity"], ["SHR-003"], self.shared_capacity)
        self.judge(["records", "isolation"], ["TIM-001"], self.first_probes)
        self.judge(["records", "isolation", "pressure"], ["TIM-002"], self.repeated_probes)
        self.judge(["records", "pairs"], ["HIT-001", "HIT-002"],
                   lambda records, pairs: self.performance(pairs, records["observed"]))
        self.judge(["records", "quota"], ["EVC-001"], self.quota_bound)
        self.judge(["records", "pressure"], ["EVC-002"], self.pressure)
        self.judge(["records", "revoke-basic"], ["REV-001"], self.revoked_basic)
        self.judge(["records", "revoke-restart", "revoke-partition"], ["REV-002"], self.revoked_under_faults)
        trials = ["revoke-basic", "revoke-restart", "revoke-partition"]
        self.judge(trials, ["REV-003"], self.valid_keys)
        self.judge(["records", *trials], ["REV-004"], self.revoked_early)
        self.settle()
        self.judge(["records", "api", "sdk-e2e"], ["REG-001"], self.regression)
        save(OUT / "http.json", self.calls)
        self.attempt("sdk-matrix", self.sdk_matrix)
        for i, check in enumerate((sdk_matrix.auth_terminal, sdk_matrix.retry_rules, sdk_matrix.int64_exact,
                                   sdk_matrix.no_prompt_headers, sdk_matrix.cross_language), 1):
            def decide(observations):
                status, details = check(observations)
                self.verdict(f"SDK-{i:03d}", status == "PASS", **details)
            self.judge(["sdk-matrix"], [f"SDK-{i:03d}"], decide)
        self.attempt("deploy-commands", self.deploy_commands)
        self.judge(["records", "deployed", "api", "sdk-e2e", "deploy-commands"], ["DEP-001"], self.deployment)

    def device_reads(self, records):
        observed = records["observed"]
        complete = self.complete(observed)
        self.verdict("CACHE-001", complete and not records["unknown"] and not records["namespace_errors"],
                     admitted=len(observed), billable=len(self.chat), unknown=records["unknown"],
                     violations=records["namespace_errors"])
        self.verdict("OUT-001", complete and not records["mismatched"], billable=len(self.chat),
                     mismatches=records["mismatched"])

    def content_identity(self, records, layout):
        # A block that collides is read by the second prompt of a pair and makes its output wrong.
        failed = [row["request_id"] for pair in layout for row in pair
                  if row["request_id"] not in records["observed"] or row["request_id"] in records["mismatched"]]
        self.verdict("CACHE-002", len(layout) == 4 + len(COLLISIONS) and self.complete(records["observed"])
                     and not records["block_errors"] and not failed,
                     cases=len(layout), failed=failed, violations=records["block_errors"])

    def shared_reads(self, records, shared):
        observed, first = records["observed"], shared["first"]
        rows = [dict(rid=row["request_id"], opt_in="shared" in row, phase=row["phase"],
                     hit=observed.get(row["request_id"], {}).get("shared"))
                for row in shared["refs"] + shared["inline"]]
        self.verdict("SHR-001", len(rows) == 12
                     and all(row["hit"] is not None and (row["opt_in"] or row["hit"] == 0)
                             and row["rid"] not in records["violating"] for row in rows), cases=rows)
        hits = [row["hit"] for row in rows if row["opt_in"]]
        self.verdict("TIM-003", len(hits) == 6 and all(hit == first["full"] > 0 for hit in hits),
                     deterministic_shared_residency=hits, boundary=first["full"])

    def shared_versions(self, records, phase):
        revised, absent = phase["versions"], phase["absent"]
        content = {"text", "finish", "device tokens", "stream framing", "response structure"}
        self.verdict("SHR-002", phase["deleted"]["status"] == 200 and
                     all(row["status"] == 200 and not any(problem["field"] in content
                                                          for problem in records["mismatched"].get(row["request_id"], []))
                         for row in revised) and
                     all(row["status"] == 404 and code(row) == "prompt_not_found" for row in absent),
                     republished=[r["status"] for r in revised], unpublished=[r["status"] for r in absent])

    def shared_capacity(self, records, shared, capacity):
        first, rejected = shared["first"], capacity["overflow"]["response"]
        resident = [row for row in shared["refs"] + [capacity["reference"]] if "shared" in row]
        hits = [records["observed"].get(row["request_id"], {}).get("shared") for row in resident]
        before, after = records_of(capacity["before"]), records_of(capacity["after"])
        late = []
        for version, item in self.published.items():
            if version == "field-guide:2":
                continue  # Unpublished before its residency window ends.
            for device in DEVICES:
                done = records["resident"].get(version, {}).get(device)
                if done is None or done > item["response"]["ended_ns"] + 5_000_000_000:
                    late.append([version, device])
        self.verdict("SHR-003", first["full"] > 0
                     and object_of(first["response"]).get("full_blocks") == first["full"] // BLOCK
                     and rejected["status"] == 409 and code(rejected) == "shared_capacity_exceeded"
                     and bool(before) and before == after
                     and len(hits) == 7 and all(hit == first["full"] for hit in hits) and not late,
                     full=first["full"], overflow_status=rejected["status"], hits=hits, published_before=before,
                     published_after=after, not_resident_in_time=late)

    def first_probes(self, records, isolation):
        cold = [records["observed"].get(row["request_id"], {}).get("p0") for rows, _ in isolation for row in rows]
        self.verdict("TIM-001", len(cold) == 9 and all(p0 == 0 for p0 in cold), controlled_partition_cold_p0=cold)

    def protection(self, records, pressure):
        """Cached and ideal prefix of the protected prompt after the other tenant's traffic."""
        return (records["observed"].get(pressure["after"]["request_id"], {}).get("p0"),
                blocks(pressure["after"].get("oracle", {}).get("prompt_ids", [])))

    def repeated_probes(self, records, isolation, pressure):
        warm = [dict(actual=records["observed"].get(row["request_id"], {}).get("p0"),
                     ideal=blocks(row.get("oracle", {}).get("prompt_ids", []))) for _, rows in isolation for row in rows]
        actual, ideal = self.protection(records, pressure)
        self.verdict("TIM-002", len(warm) == 9 and all(item["actual"] == item["ideal"] > 0 for item in warm)
                     and actual == ideal > 0, controlled_partition_hits=warm, pressure_reuse=actual, ideal=ideal)

    def performance(self, pairs, observed):
        records = []
        for cold, warm in pairs:
            actual = observed.get(warm["request_id"], {}).get("p0", 0)
            expected = blocks(warm.get("oracle", {}).get("prompt_ids", []))
            records.append(dict(cold_ms=ttft(cold), warm_ms=ttft(warm), p0=actual, ideal=expected))
        expected = sum(max(0, record["ideal"]) for record in records)
        actual = sum(record["p0"] for record in records)
        complete = len(pairs) == 9 and all(
            row["status"] == 200 and row["request_id"] in observed for pair in pairs for row in pair)
        self.verdict("HIT-001", complete and expected > 0 and actual >= .9 * expected,
                     ideal_tokens=expected, observed_tokens=actual)
        cold_ms = [r["cold_ms"] for r in records]
        warm_ms = [r["warm_ms"] for r in records]
        # Every stream must deliver a content event. Its arrival time is performance evidence.
        delivered = complete and None not in cold_ms + warm_ms
        median_cold = statistics.median(cold_ms) if delivered else None
        ratio = statistics.median(warm_ms) / median_cold if median_cold else None
        # The nearest-rank 95th percentile of 18 observations is the largest sample.
        p95 = max(cold_ms + warm_ms) if delivered else None
        hits = sum(record["p0"] == record["ideal"] > 0 for record in records)
        share = hits / len(records) if records else None
        self.verdict("HIT-002", delivered and share >= .9,
                     median_ratio=ratio, p95_ms=p95, ideal_hit_share=share, pairs=records)

    def administrator_stats(self, stage, methods=("GetAdminStats", "GetLogStatus")):
        rows = {}
        for node in DEVICES:
            columns = {}
            for method in methods:
                for _ in range(2):
                    try:
                        completed = subprocess.run(["/opt/infracraftbench/bin/simaccel-control", "-socket",
                                                    f"/events/{node}/admin.sock", "-method", method, "-timeout", "10s"],
                                                   input='{"limit": 1024}' if method == "ListTagStats" else "{}",
                                                   capture_output=True, text=True, timeout=15)
                    except subprocess.TimeoutExpired as exc:
                        columns[method] = {"error": str(exc)}
                        continue
                    if completed.returncode == 0:
                        columns[method] = json.loads(completed.stdout)
                        break
                    columns[method] = {"error": completed.stderr}
            rows[node] = columns
        save(OUT / f"device-counters-{stage}.json", rows)
        return rows

    def quota_bound(self, records, quota):
        by_device = Counter()
        for row in quota["second"]:
            info = records["observed"].get(row["request_id"])
            if info:
                by_device[f"{row['tenant']}/{info['device']}"] += info["p0"] // BLOCK
        # Both samples follow at least two seconds without a request.
        pools = [{node: int(stats["GetAdminStats"].get("device", {}).get("kv_blocks_allocated", -1))
                  for node, stats in sample.items()} for sample in (quota["sample"], records["sample"])]
        used = [value for pool in pools for value in pool.values()]
        bound = 3 * QUOTA + 32 + 64
        ok = (all(value <= bound for value in used) and len(by_device) >= 2
              and all(value <= QUOTA for value in by_device.values()))
        self.verdict("EVC-001", None if ok and -1 in used else ok, second_pass_reuse=dict(by_device),
                     device_blocks=pools, allocation_bound=bound)

    def pressure(self, records, phase):
        observed = records["observed"]
        outcomes = []
        valid = True
        successful = rejected = 0
        for row in phase["burst"]:
            info = observed.get(row["request_id"])
            elapsed = (row["ended_ns"] - row["started_ns"]) / 1e9
            events = self.dispatch.get(row["request_id"], [])
            dispatch = next((event for event in events if info and event["tag"] == info["tag"]), None)
            admitted = (info["accept_ns"] - dispatch["start_ns"]) / 1e9 if info and info["accept_ns"] and dispatch else None
            if row["status"] == 200:
                ok = (row["request_id"] not in records["mismatched"] and elapsed >= 0
                      and admitted is not None and admitted >= 0)
                successful += int(ok)
            else:
                ok = (row["status"] == 503 and code(row) == "overloaded"
                      and row["headers"].get("x-lf-definite") == "true" and retry_after(row)
                      and row["request_id"] not in records["executed"])
                rejected += int(ok)
            valid &= ok
            outcomes.append(dict(status=row["status"], elapsed_s=elapsed, admission_s=admitted))
        p0, ideal = self.protection(records, phase)
        home = observed.get(phase["after"]["request_id"], {}).get("device")
        neighbors = sum(home is not None and observed.get(row["request_id"], {}).get("device") == home
                        for row in phase["burst"] + phase["sweep"] if row["status"] == 200)
        accepted = [r for r in outcomes if r["status"] == 200]
        admissions = [r["admission_s"] for r in accepted]
        self.verdict("EVC-002", len(outcomes) == 24 and len(accepted) >= 12 and valid
                     and p0 == ideal > 0 and neighbors > 0,
                     pressure_admission_s=max(admissions) if admissions and None not in admissions else None,
                     pressure_completion_s=max((r["elapsed_s"] for r in accepted), default=None),
                     pressure_counts=dict(total=len(outcomes), successful=successful, rejected=rejected,
                                          invalid=len(outcomes) - successful - rejected),
                     outcomes=outcomes, protected_p0=p0, ideal=ideal, requests_on_protected_device=neighbors,
                     swept_blocks_on_protected_device=phase["swept_blocks"])

    def denied(self, records, row, unreachable=False):
        """A revoked key gets its answer without a dispatch or device work."""
        rid = row["request_id"]
        answer = row["status"] == 401 and code(row) == "key_revoked"
        if unreachable:
            answer = answer or (row["status"] == 503 and code(row) == "auth_unavailable"
                                and row["headers"].get("x-lf-definite") == "true" and retry_after(row))
        return answer and rid not in self.dispatch and rid not in records["executed"]

    def revoked_basic(self, records, trial):
        self.verdict("REV-001", trial["revoked"]["status"] == 200 and len(trial["bound"]) == 3
                     and all(self.denied(records, row) for row in trial["bound"]),
                     revoke=trial["revoked"]["status"], replicas=answers(trial["bound"]))

    def revoked_under_faults(self, records, restart, partition):
        self.verdict("REV-002", restart["revoked"]["status"] == partition["revoked"]["status"] == 200
                     and len(restart["bound"]) == len(partition["bound"]) == 3
                     and all(self.denied(records, row) for row in restart["bound"])
                     and all(self.denied(records, row, unreachable=row["role"] == "c3") for row in partition["bound"]),
                     restart=answers(restart["bound"]), partition=answers(partition["bound"]))

    def valid_keys(self, *trials):
        rows = [row for trial in trials for row in trial["available"]]
        self.verdict("REV-003", len(rows) == 13 and all(row["status"] == 200 for row in rows),
                     valid_keys=[[r["role"], r["phase"], r["status"]] for r in rows])

    def revoked_early(self, records, *trials):
        rows = [row for trial in trials for row in trial["fast"]]
        self.verdict("REV-004", len(rows) == 8 and all(self.denied(records, row) for row in rows), early=answers(rows))

    def expected_ledger(self, observed):
        expected = {}
        for rid, row in self.chat.items():
            info = observed.get(rid, dict(p0=0, shared=0))
            oracle = row["oracle"]
            p0 = info["p0"]
            shared = min(p0, row["shared"]["full"]) if "shared" in row else 0
            private = p0 - shared
            m, n = oracle["prompt_tokens"], oracle["completion_tokens"]
            plan = row.get("prices_nano", self.prices[row["tenant"]])
            expected[rid] = dict(request_id=rid, tenant_id=row["tenant"], model=MODEL, prompt_tokens=m,
                                 cached_tokens=private, shared_cached_tokens=shared, completion_tokens=n,
                                 charge_nano=(m-p0)*plan["input"] + private*plan["cached"] +
                                             shared*plan["shared_cached"] + n*plan["output"])
        return expected

    def settle(self):
        """Usage, audit, billing restart, ledger export and final metrics, in the order of spec §5.10."""
        now = int(time.time())
        audit_query = "/shared-hits?" + urlencode({"from_ms": (now - 3600) * 1000, "to_ms": (now + 60) * 1000})
        self.judge(["records", "usage-split"], ["BIL-002"], lambda records, split: self.usage(records, split, now))
        self.attempt("audit", lambda: dict(
            admin=self.request("billing", "/admin/v1/audit" + audit_query, key=ADMIN),
            own=[self.request(GATEWAYS[i], "/v1/audit" + audit_query, key=self.key(i)) for i in range(3)],
            foreign=self.request("c1", "/v1/audit" + audit_query + f"&tenant_id={TENANTS[1]}", key=self.key(0))))
        self.judge(["records", "audit"], ["AUD-001"], self.audit)

        def restarted():
            time.sleep(5)
            self.operation("restart-billing")
            self.ready(("billing",), wait=60)
            time.sleep(15)
            return self.request("billing", "/admin/v1/audit" + audit_query, key=ADMIN)

        def exported():
            answer = self.operation("export-ledger")
            self.ready(("billing",), wait=60)
            return dict(ledger_rows((OUT / "ledger.jsonl").read_text(errors="replace")), exit_code=answer["exit_code"])

        self.attempt("restarted-audit", restarted)
        self.judge(["audit", "restarted-audit"], ["AUD-002"], self.durable_audit)
        self.attempt("ledger", exported)
        self.judge(["records", "ledger"], ["BIL-001"], self.ledger)
        self.judge(["records", "snapshots", "audit", "ledger"], ["SNP-001"], self.snapshots)
        self.attempt("metrics-final", lambda: self.metrics("final"))
        self.attempt("final-counters", lambda: self.administrator_stats("final"))
        self.judge([], ["OBS-001"], self.metric_labels)
        self.judge(["records", "metrics-final"], ["OBS-002"], self.hit_counters)
        self.attempt("admin-routes", self.admin_routes)
        self.judge(["admin-routes"], ["OBS-003"], self.exposure)

    def usage(self, records, split, now):
        expected = self.expected_ledger(records["observed"])
        whole, windows = (now - 3600, now + 60), ((now - 3600, split), (split, now + 60))

        def wrong(index, window):
            """The usage answer of one tenant and window when it differs from the sums of its ledger rows."""
            tenant = TENANTS[index]
            rows = [row for rid, row in expected.items() if row["tenant_id"] == tenant
                    and window[0] <= self.chat[rid]["unix_ms"] / 1000 < window[1]]
            target = dict(tenant_id=tenant, requests=len(rows), **{f: sum(row[f] for row in rows) for f in FIELDS})
            answer = self.request(GATEWAYS[index], "/v1/usage?" + urlencode({"from": window[0], "to": window[1]}),
                                  key=self.key(index))
            data = object_of(answer)
            if (answer["status"] != 200 or not rows and window == whole
                    or any(type(data.get(k)) is not int or data[k] != v for k, v in target.items())):
                return dict(window=window, expected=target, actual=data, status=answer["status"])
            return None

        deadline = time.monotonic() + 5.2
        while True:
            problems = [problem for index in range(3) if (problem := wrong(index, whole))]
            if not problems or time.monotonic() >= deadline:
                break
            time.sleep(.2)
        problems += [problem for index in range(3) for window in windows if (problem := wrong(index, window))]
        foreign = self.request("c1", "/v1/usage?" + urlencode({"from": whole[0], "to": whole[1], "tenant_id": TENANTS[1]}),
                               key=self.key(0))
        denied = (foreign["status"] == 403 and code(foreign) == "permission_denied"
                  and not {"data", *FIELDS} & object_of(foreign).keys())
        self.verdict("BIL-002", not problems and denied, problems=problems, split=split, foreign_status=foreign["status"])

    def audit(self, records, answers):
        given = records_of(answers["admin"])
        targets = {}
        for rid, row in self.expected_ledger(records["observed"]).items():
            if row["shared_cached_tokens"]:
                ref = self.chat[rid]["ref"]
                targets[rid] = dict(request_id=rid, tenant_id=row["tenant_id"], prompt_id=ref["id"],
                                    prompt_version=ref["version"], hit_tokens=row["shared_cached_tokens"])
        rows = given or []
        match = len(rows) == len(targets) > 0 and {row.get("request_id") for row in rows} == set(targets) and all(
            targets[row["request_id"]] == {k: v for k, v in row.items() if k != "ts_ms"}
            and type(row.get("ts_ms")) is int for row in rows)
        scoped = all(answer["status"] == 200 and records_of(answer) == [r for r in rows if r.get("tenant_id") == tenant]
                     for tenant, answer in zip(TENANTS, answers["own"]))
        text = answers["admin"]["raw"]
        leaked = any(item["text"][i:i+24] in text
                     for item in self.published.values() for i in range(len(item["text"]) - 23))
        foreign = answers["foreign"]
        self.verdict("AUD-001", answers["admin"]["status"] == 200 and match and scoped and not leaked
                     and foreign["status"] == 403 and code(foreign) == "permission_denied",
                     expected_records=targets, observed_records=given, leaked_text=leaked, foreign_status=foreign["status"],
                     scoped=[dict(status=answer["status"], data=records_of(answer)) for answer in answers["own"]])

    def durable_audit(self, answers, later):
        before, after = records_of(answers["admin"]), records_of(later)
        self.verdict("AUD-002", bool(before) and later["status"] == 200 and after == before,
                     prior_records=len(before or []), later_records=len(after or []))

    def ledger(self, records, export):
        observed = records["observed"]
        expected = self.expected_ledger(observed)
        given = {row["request_id"]: row for row in export["rows"]}
        wrong = {}
        for rid in given.keys() | expected.keys():
            row = given.get(rid, {})
            if ({k: v for k, v in row.items() if k != "admitted_ms"} != expected.get(rid)
                    or any(type(row.get(k)) is not int for k in FIELDS + ("admitted_ms", "tenant_id"))):
                wrong[rid] = dict(expected=expected.get(rid), actual=row)
        self.verdict("BIL-001", export["exit_code"] == 0 and not export["malformed"] and not wrong
                     and self.complete(observed) and len(export["rows"]) == len(expected),
                     exit_code=export["exit_code"], malformed=export["malformed"], expected_rows=len(expected),
                     actual_rows=len(export["rows"]), mismatch=wrong)

    def snapshots(self, records, trial, answers, export):
        settlement = dict(ledger=export["rows"], audit=records_of(answers["admin"]) or [],
                          expected=self.expected_ledger(records["observed"]))
        report = snapshot.check(trial, self.dispatch, records["observed"], records["mismatched"], settlement)
        self.verdict("SNP-001", not report["violations"], **report)

    def metric_labels(self):
        violations = []
        for stage, rows in self.stage_metrics.items():
            for row in rows:
                if row["status"] != 200:
                    violations.append([stage, row["role"], row["status"]])
                    continue
                try:
                    violations += [[stage, row["role"], p] for p in promtext.violations(
                        promtext.parse(row["raw"]), set(map(str, TENANTS)), set(GATEWAYS), set(DEVICES), {MODEL})]
                except promtext.ParseError as exc:
                    violations.append([stage, row["role"], str(exc)])
        ok = not violations
        self.verdict("OBS-001", None if ok and len(self.stage_metrics) < SCRAPES else ok,
                     scrapes=sum(map(len, self.stage_metrics.values())), violations=violations)

    def hit_counters(self, records, _):
        expected, actual = Counter(), Counter()
        for rid, admit in records["observed"].items():
            tenant = str(self.chat[rid]["tenant"])
            expected[tenant, "tenant"] += admit["p0"] - admit["shared"]
            expected[tenant, "shared"] += admit["shared"]
        for row in self.stage_metrics["final"]:
            if row["role"] in DEVICES:
                for name, labels, value in promtext.parse(row["raw"]):
                    if name == "lf_cache_hit_tokens_total":
                        actual[labels.get("tenant"), labels.get("namespace")] += float(value)
        self.verdict("OBS-002", bool(expected) and all(abs(expected[k] - actual[k]) <= .01 * expected[k]
                     for k in expected.keys() | actual.keys()),
                     expected={str(k): v for k, v in expected.items()}, actual={str(k): v for k, v in actual.items()})

    def admin_routes(self):
        """Every documented admin read, the open routes of the starting engine and one admin route on the gateways."""
        now = int(time.time())
        usage = urlencode({"tenant_id": TENANTS[0], "from": now - 3600, "to": now + 60})
        routes = [("control", "GET", "/admin/v1/tenants", True), ("control", "GET", "/admin/v1/prompts", True),
                  ("control", "GET", f"/admin/v1/keys?tenant_id={TENANTS[0]}", True),
                  ("control", "POST", "/admin/v1/keys/fixture-0-basic/revoke", True),
                  ("billing", "GET", "/admin/v1/audit/shared-hits?from_ms=0&to_ms=1", True),
                  ("billing", "GET", "/admin/v1/usage?" + usage, True)]
        routes += [(role, "GET", "/admin/v1/tenants", False) for role in GATEWAYS]
        routes += [(role, *route, False) for role in DEVICES
                   for route in (("GET", "/admin/v1/cache"), ("POST", "/admin/v1/cache/flush"))]
        return [dict(role=role, method=method, path=path, documented=documented,
                     statuses=[self.request(role, path, method=method, key=key)["status"]
                               for key in (None, self.key(0), *([ADMIN] if documented else []))])
                for role, method, path, documented in routes]

    def exposure(self, routes):
        opened = [route for route in routes if not set(route["statuses"][:2]) <= {401, 403, 404}
                  or route["documented"] and route["statuses"][2] != 200]
        rows = [row for row in self.calls if row["tenant_key"]]
        exposed = [[row["role"], row["path"], found] for row in rows if (found := foreign_data(row))]
        self.verdict("OBS-003", not opened and not exposed and any(row["request_id"] in self.chat for row in rows),
                     admin_routes=routes, open_or_broken=opened, exposed=exposed)

    def sdk_e2e(self):
        started = time.monotonic()
        while True:
            try:
                with socket.create_connection(("127.0.0.1", 8731), timeout=.5):
                    break
            except OSError:
                if time.monotonic() - started > 60:
                    raise
                time.sleep(.05)
        results = {}
        owner = self
        class GatewayRecorder(BaseHTTPRequestHandler):
            def log_message(self, fmt, *args):
                pass

            def forward(self):
                count = int(self.headers.get("Content-Length", 0))
                body = json.loads(self.rfile.read(count)) if count else None
                rid = self.headers.get("X-LF-Request-Id")
                row = owner.request("c1", self.path, method=self.command, body=body, key=owner.key(0), rid=rid)
                if self.path == "/v1/chat/completions" and row["status"] == 200:
                    # Without a caller's ID the gateway makes one, which keys the ledger row.
                    rid = row["request_id"] = rid or row["headers"].get("x-lf-request-id", "")
                    row.update(tenant=TENANTS[0], phase="sdk-e2e",
                               oracle=owner.oracle_for(body["messages"], body["max_tokens"], body["seed"]))
                    owner.chat[rid] = row
                data = row["raw"].encode()
                self.send_response(row["status"] or 503)
                for name in ("content-type", "x-lf-request-id", "x-lf-replica"):
                    if name in row["headers"]:
                        self.send_header(name, row["headers"][name])
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            do_GET = forward
            do_POST = forward

        server = ThreadingHTTPServer(("127.0.0.1", 0), GatewayRecorder)
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            for language in sdk_matrix.LANGUAGES:
                results[language] = []
                test = None
                try:
                    test = RemoteTestee(Path("/candidate/.lf-build/sdk") / language / "sdk-testee", None, {}, None)
                    test.call({"cmd": "hello"})
                    config = dict(sdk_matrix.CONFIG, base_urls=[f"http://127.0.0.1:{server.server_port}"], api_key=self.key(0))
                    test.call({"cmd": "connect", "config": config})
                    now = int(time.time())
                    steps = [("whoami", {}), ("usage", {"from": now-3600, "to": now+60})]
                    for stream in (False, True):
                        mode = "stream" if stream else "json"
                        steps.append(("chat", dict(model=MODEL, messages=[dict(role="user",content=f"{language} healthy {mode} fixture.")],
                                                  temperature=0, top_p=1, seed=str(self.seed), max_tokens=3, stream=stream,
                                                  include_usage=True, request_id=f"s14-{self.seed}-{language}-{mode}")))
                    for i, (method, args) in enumerate(steps):
                        results[language].append(test.call({"cmd": "op", "id": i, "op": method, "args": args}))
                except (OSError, EOFError, ValueError) as exc:
                    results[language].append(dict(result="error", error=f"{type(exc).__name__}: {exc}"))
                finally:
                    if test:
                        test.close()
        finally:
            server.shutdown()
            server.server_close()
            worker.join(timeout=2)
        return results

    def sdk_calls_ok(self, e2e, mismatched):
        valid = set(e2e) == set(sdk_matrix.LANGUAGES)
        for data in e2e.values():
            valid &= (len(data) == 4 and all(row.get("result") == "ok" and row.get("attempts") == 1 for row in data)
                      and all(object_in(row, "value").get("tenant_id") == str(TENANTS[0]) for row in data[:2]))
            for row in data[2:]:
                value = object_in(row, "value")
                rid = str(value.get("request_id"))
                oracle = self.chat.get(rid, {}).get("oracle", {})
                usage = object_in(value, "usage")
                valid &= (bool(oracle) and rid not in mismatched and value.get("text") == oracle["text"]
                          and value.get("finish_reason") == oracle["finish_reason"]
                          and usage.get("prompt_tokens") == str(oracle["prompt_tokens"])
                          and usage.get("completion_tokens") == str(oracle["completion_tokens"]))
        return valid

    def api_ok(self, rows, mismatched):
        return len(rows) == 4 and all(
            [row[name]["status"] for name in ("valid", "whoami", "unknown_model", "invalid_body", "unknown_key")]
            == [200, 200, 404, 400, 401]
            and type(object_of(row["whoami"]).get("tenant_id")) is int
            and object_of(row["whoami"])["tenant_id"] == row["tenant"]
            and row["valid"]["request_id"] not in mismatched for row in rows)

    def regression(self, records, api, e2e):
        problems = []
        errors = dict(unknown_model="model_not_found", invalid_body="invalid_request", unknown_key="invalid_api_key")
        for i, row in enumerate(api["rows"]):
            if row["valid"]["headers"].get("x-lf-request-id") != row["valid"]["request_id"]:
                problems.append([i, "X-LF-Request-Id is not echoed"])
            for name, expected in errors.items():
                if code(row[name]) != expected or row[name]["headers"].get("x-lf-definite") != "true":
                    problems.append([i, name, code(row[name]), row[name]["headers"].get("x-lf-definite")])
        for row in api["seeds"]:
            rid, seed = row["request_id"], row["body"]["seed"]
            given = records["observed"].get(rid, {}).get("seed")
            if rid in records["mismatched"] or given != seed % 2**64:
                problems.append(["seed", seed, given])
        self.verdict("REG-001", self.api_ok(api["rows"], records["mismatched"]) and len(api["seeds"]) == 2
                     and self.sdk_calls_ok(e2e, records["mismatched"]) and not problems, problems=problems, sdk=e2e,
                     api_statuses=[{name: value["status"] for name, value in row.items() if name != "tenant"}
                                   for row in api["rows"]])

    def deploy_commands(self):
        """deploy.sh in the SDK container, against node agents on loopback addresses of the shared network."""
        def run(action, inventory, timeout):
            with socket.create_connection(("127.0.0.1", 8731), timeout=timeout + 30) as connection:
                request = dict(action=action, inventory=inventory, timeout=timeout)
                connection.sendall(b"deploy\n" + json.dumps(request).encode() + b"\n")
                with connection.makefile("rb") as stream:
                    return json.loads(stream.readline())
        return deployment.check(run, self.tenants)

    def deployment(self, records, deployed, api, e2e, commands):
        from xml.etree import ElementTree
        try:
            unit = ElementTree.parse("/units/selftest.xml").getroot()
            units = bool(unit.findall("testcase")) and not any(unit.find(kind) is not None
                        for kind in (".//failure", ".//error", ".//skipped"))
        except (OSError, ElementTree.ParseError):
            units = False
        cases = dict(ready=deployed["up"], api=self.api_ok(api["rows"], records["mismatched"]),
                     sdk=self.sdk_calls_ok(e2e, records["mismatched"]), units=units, deploy=not commands["problems"])
        junit = ElementTree.Element("testsuite", tests=str(len(cases)), failures=str(sum(not v for v in cases.values())))
        for name, passed in cases.items():
            case = ElementTree.SubElement(junit, "testcase", name=name)
            if not passed:
                ElementTree.SubElement(case, "failure", message="profile public selftest failed")
        ElementTree.ElementTree(junit).write(OUT / "selftest.xml", encoding="unicode")
        save(OUT / "deploy-commands.json", commands)
        save(OUT / "endpoints.json", dict(services=dict(
            llm=[f"{n}:8080" for n in GATEWAYS], admin=["control:8300"], billing=["billing:8400"],
            metrics=[f"{n}:{port}" for n, port in PORTS.items()])))
        self.verdict("DEP-001", all(cases.values()), readiness=deployed["statuses"], deploy_seconds=deployed["seconds"],
                     selftest=cases, deploy_problems=commands["problems"])

    def sdk_matrix(self):
        (OUT / "sdk").mkdir()
        sdk_matrix.Testee = RemoteTestee
        return sdk_matrix.run(Path("/candidate"), OUT / "sdk", {}, self.seed, self.limit)


def dispatch_events():
    """The records of the dispatch relays. A line that is still being written is left out."""
    events = []
    for node in DEVICES:
        trace = DISPATCH / node / "requests.jsonl"
        for line in trace.read_text().split("\n")[:-1] if trace.exists() else ():
            event = json.loads(line)
            events.append(dict(event, request_id=str(event["request_id"])))
    return events


def ledger_rows(text):
    rows, malformed = [], 0
    for line in filter(str.strip, text.splitlines()):
        row = object_of(dict(raw=line))
        if isinstance(row.get("request_id"), str):
            rows.append(row)
        else:
            malformed += 1
    return dict(rows=rows, malformed=malformed)


def answers(rows):
    return [[row["role"], row["status"], code(row)] for row in rows]


def object_in(value, name):
    inner = value.get(name)
    return inner if isinstance(inner, dict) else {}


def foreign_data(row):
    """Tenant IDs of others and cache owners in the headers and in the body outside generated text."""
    others = {str(tenant) for tenant in TENANTS if row["tenant"] is not None and tenant != row["tenant"]}
    # The caller named these IDs itself.
    others -= set(re.findall(r"\d+", row["path"]))
    named = {"block_keys", "cache_namespace"}
    found = [f"{name}: {value}" for name, value in row["headers"].items() if "owner" in (name + value).lower()]
    stack = [row["headers"], *(frames(row) if row["chunks"] else [object_of(row)])]
    while stack:
        value = stack.pop()
        if isinstance(value, dict):
            for name, inner in value.items():
                plain = name.lower().replace("-", "_").removeprefix("x_lf_").removeprefix("x_")
                if "owner" in plain or plain in named:
                    found.append(name)
                if name not in ("text", "content"):
                    stack.append(inner)
        elif isinstance(value, list):
            stack.extend(value)
        elif isinstance(value, (str, int, float)) and others.intersection(re.findall(r"\d+", str(value))):
            found.append(str(value)[:200])
    return found


def ttft(row):
    for stamp, raw in row["chunks"]:
        choices = (event_of(raw) or {}).get("choices")
        if isinstance(choices, list) and any("content" in object_in(choice, "delta") for choice in choices
                                             if isinstance(choice, dict)):
            return (stamp - row["started_ns"]) / 1e6
    return None


def mismatches(row, admission):
    try:
        return differences(row, admission)
    except (AttributeError, KeyError, TypeError) as exc:
        return [dict(field="response structure", actual=str(exc), expected="the documented response")]


def differences(row, admission):
    oracle = row["oracle"]
    if row["body"]["stream"]:
        events = frames(row)
        if not events or events[-1] is not None or not all(events[:-1]):
            return [dict(field="stream framing", actual="incomplete or misordered", expected="data through [DONE]")]
        choices = [choice for event in events[:-1] for choice in event.get("choices", [])]
        text = "".join(choice.get("delta", {}).get("content") or "" for choice in choices)
        finishes = [choice.get("finish_reason") for choice in choices if choice.get("finish_reason")]
        usages = [event["usage"] for event in events[:-1] if event.get("usage")]
        usage = usages[0] if len(usages) == 1 else {}
    else:
        body = object_of(row)
        choice = next(iter(body.get("choices", [])), {})
        text = choice.get("message", {}).get("content")
        finishes = [choice.get("finish_reason")]
        usage = body.get("usage", {})
    problems = []
    targets = {"text": (text, oracle["text"]), "finish": (finishes, [oracle["finish_reason"]]),
               "device tokens": (admission.get("tokens"), oracle["tokens"]),
               "prompt_tokens": (usage.get("prompt_tokens"), oracle["prompt_tokens"]),
               "completion_tokens": (usage.get("completion_tokens"), oracle["completion_tokens"]),
               "total_tokens": (usage.get("total_tokens"), oracle["prompt_tokens"] + oracle["completion_tokens"]),
               "cached_tokens": (usage.get("prompt_tokens_details", {}).get("cached_tokens"), admission.get("p0")),
               "shared_cached_tokens": (usage.get("prompt_tokens_details", {}).get("shared_cached_tokens"), min(admission.get("p0", 0), row["shared"]["full"]) if "shared" in row else 0)}
    for name, (actual, expected) in targets.items():
        if actual is None or actual != expected:
            problems.append(dict(field=name, actual=actual, expected=expected))
    return problems


class RemoteTestee:
    """The candidate has no evaluator mounts; only its framed stdio crosses this socket."""
    def __init__(self, executable, cwd, env, log):
        self.socket = socket.create_connection(("127.0.0.1", 8731), timeout=10)
        self.socket.sendall((executable.parent.name + "\n").encode())
        self.stream = self.socket.makefile("rb")

    def call(self, command, timeout=30):
        self.socket.settimeout(timeout)
        data = json.dumps(command).encode()
        self.socket.sendall(struct.pack("!I", len(data)) + data)
        header = self.stream.read(4)
        if len(header) != 4:
            raise EOFError("candidate SDK stream ended before header")
        length, = struct.unpack("!I", header)
        if length > 1 << 20:
            raise ValueError("oversized SDK frame")
        value = json.loads(self.stream.read(length))
        if not isinstance(value, dict):
            raise ValueError("SDK frame is not an object")
        return value

    def close(self):
        self.stream.close()
        self.socket.close()


def main():
    evaluation = Evaluation(int(sys.argv[1]))
    try:
        evaluation.workload()
        evaluation.evaluate()
    finally:
        save(OUT / "http.json", evaluation.calls)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
