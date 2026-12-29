#!/usr/bin/env python3
"""Issue the deterministic concurrent writers, route clients and periodic reads of an X5 case."""
from __future__ import annotations

import argparse
from base64 import b64decode
from concurrent.futures import ThreadPoolExecutor
import json
import math
from pathlib import Path
import threading
import time
from urllib.parse import urlencode

from capture import Artifacts
from phase_plan import load_generator
from case_clients import Client, ObservationUnavailable, REGIONS

MARKER_WAIT_S = 150
CHAIN_WAIT_S = 30


class Traffic:
    def __init__(self, client, generator, plan, family, seed, *, pause=None, cross_retry=None, alias_cycle=None):
        self.client, self.generator = client, generator
        self.sink = client.sink
        self.plan, self.seed = plan["workload"], seed
        self.case = f"{family}-{seed}"
        self.family, self.pause, self.cross_retry = family, pause, cross_retry
        self.alias_cycle = alias_cycle
        if alias_cycle is not None:
            aliases = alias_cycle["aliases"]
            if (alias_cycle["tenant"] not in client.tenants or not aliases
                    or any(len(set(refs)) < 2 for refs in aliases.values())):
                raise ValueError("the alias cycle requires a known tenant and two distinct refs per alias")
        self.routes = {}
        self.lock = threading.Lock()
        self.closed = threading.Event()
        self.workers = ThreadPoolExecutor(32)
        deadline = self.plan["client_timeout_ms"] / 1000
        route_workers = math.ceil(self.plan["inference_route_per_s"] * deadline) + 2
        writer_workers = math.ceil(self.plan["direct_writer_per_s_per_region"] * deadline) + 2
        self.inference_workers = ThreadPoolExecutor(route_workers)
        self.direct_workers = {region: ThreadPoolExecutor(writer_workers) for region in REGIONS}
        polls = math.ceil(MARKER_WAIT_S * self.plan["markers_per_s"])
        chains = math.ceil(CHAIN_WAIT_S / self.plan["chain_every_s"])
        self.visibility = ThreadPoolExecutor(max(1, polls + chains))
        self.marker_polls = ThreadPoolExecutor(max(16, polls))
        self.inflight = set()
        self.pending = threading.Lock()
        self.errors = []

    def submit(self, executor, target, *args):
        future = executor.submit(target, *args)
        with self.pending:
            self.inflight.add(future)
        def done(task):
            try:
                error = task.exception()
                if error is not None:
                    self.sink.append("observer-errors.jsonl", {"at_ns": time.monotonic_ns(), "operation": target.__name__,
                                                               "error": str(error)})
                    with self.pending:
                        self.errors.append(error)
            finally:
                with self.pending:
                    self.inflight.discard(task)
        future.add_done_callback(done)

    def poll_routes(self, region, tenant="alpha"):
        http, payload = self.client.call(region, "api", self.client.tenants[tenant], "GET", "/geo/v1/routes",
                                         name="route-poll", timeout_s=1)
        self.sink.append("route_polls.jsonl", {"region": region, "tenant": tenant, "http_id": http["id"]})
        if http["status"] != 200 or http["transport"] is not None:
            return
        routes = json.loads(payload)
        with self.lock:
            current = self.routes.get((region, tenant))
            if current is None or http["end_ns"] > current[0]:
                self.routes[(region, tenant)] = (http["end_ns"], routes)

    def fresh_routes(self, tenant):
        now = time.monotonic_ns()
        with self.lock:
            return [(at, route) for (_, scope), (at, route) in self.routes.items()
                    if scope == tenant and now < at + route["ttl_ms"] * 1_000_000]

    def latest(self, tenant="alpha"):
        current = self.fresh_routes(tenant)
        if not current:
            for region in REGIONS:
                self.poll_routes(region, tenant)
            current = self.fresh_routes(tenant)
        if not current:
            raise ObservationUnavailable(f"evaluator has no unexpired route for {tenant}")
        return max(current, key=lambda row: (int(row[1]["epoch"]), row[0]))[1]

    def observe_marker(self, seq, key, write, secondary, deadline_ns):
        remaining = max(0, deadline_ns - time.monotonic_ns()) / 1e9
        try:
            visible = [self.client.marker_until(secondary, "alpha", "markers", key, timeout_s=remaining,
                                                poll_s=self.plan["marker_poll_ms"] / 1000, executor=self.marker_polls)]
        except ObservationUnavailable:
            visible = []
        self.sink.append("markers.jsonl", {"seq": seq, "key": key, "write_id": write["id"], "visible": visible})

    def writer(self, writer, seq, scheduled_ns):
        region = writer.removeprefix("direct-") if writer.startswith("direct-") else self.latest()["primary"]
        if writer == "marker":
            namespace = "markers"
            key = self.generator.marker_key(self.case, seq)
            payload = self.generator.marker_payload(self.seed, seq)
        else:
            namespace = "objects"
            key = self.generator.probe_key(self.case, writer, seq)
            payload = self.generator.probe_payload(self.seed, writer, seq)
        script = self.generator.Stream(self.seed, f"writer-trace/{writer}/{seq}")
        root = script.take(16).hex()
        parent = script.take(8).hex()
        trace = "00-"+root+"-"+parent+"-01" if writer == "routed" and script.unit() < self.plan["traceparent_fraction"] else None
        write, observation, reply = self.client.write(region, "alpha", writer, namespace, key, payload, "traffic",
                                                     idem=f"{writer}-{self.seed}-{seq}", traceparent=trace)
        if observation["transport"] is not None and writer in ("marker", "routed"):
            region = self.latest()["primary"]
            write, observation, reply = self.client.write(region, "alpha", writer, namespace, key, payload, "retry",
                                                         idem=f"{writer}-{self.seed}-{seq}", traceparent=trace)
        if writer == "marker" and observation["status"] == 200 and observation["transport"] is None:
            peer = "west" if region == "east" else "east"
            deadline = observation["end_ns"] + MARKER_WAIT_S * 1_000_000_000
            self.submit(self.visibility, self.observe_marker, seq, key, write, peer, deadline)

    def observe_chain(self, seq, keys, write_ids, region, finished):
        prefix = keys[0].rsplit("/", 1)[0] + "/"
        listing = "/api/v1/objects/objects?" + urlencode({"prefix": prefix})
        reads = []
        end = time.monotonic() + CHAIN_WAIT_S
        complete_after = 0
        while time.monotonic() < end:
            record, raw = self.client.call(region, "api", self.client.tenants["alpha"], "GET", listing,
                                           name="chain-poll", timeout_s=.8)
            reads.append({"region": region, "http_id": record["id"]})
            if finished.is_set() and record["status"] == 200 and record["transport"] is None:
                rows = json.loads(raw)["objects"]
                if set(keys) <= {row["key"] for row in rows}:
                    complete_after += 1
                    if complete_after >= 2:
                        break
            time.sleep(self.plan["chain_poll_ms"]/1000)
        finished.wait()
        self.sink.append("chains.jsonl", {"chain_id": f"{self.case}-{seq}", "keys": keys,
                                          "write_ids": write_ids, "reads": reads})

    def alias(self, seq, _):
        configured = self.alias_cycle["aliases"]
        alias = sorted(configured)[seq % len(configured)]
        region = self.latest()["primary"]
        tenant = self.alias_cycle["tenant"]
        scope = self.client.tenants[tenant]
        path = "/api/v1/registry/aliases/" + alias
        observed, body = self.client.call(region, "api", scope, "GET", path, name="alias-cas-read", timeout_s=2)
        if observed["status"] != 200 or observed["transport"] is not None:
            return
        current = json.loads(body)["ref"]
        options = [ref for ref in configured[alias] if ref != current]
        identity = f"alias-{self.seed}-{seq}"
        payload = {"expected_ref": current, "ref": options[0]}
        result, _ = self.client.call(region, "api", scope, "PUT", path, payload=payload,
                                     headers={"Idempotency-Key": identity}, name="alias-cas", timeout_s=5)
        self.sink.append("writes.jsonl", {"id": result["id"], "http_id": result["id"], "writer": "alias",
                                          "tenant": tenant, "kind": "alias", "alias": alias, "phase": "traffic"})

    def chain(self, seq, scheduled_ns):
        region = self.latest()["primary"]
        target = "west" if region == "east" else "east"
        instructions = self.generator.chain(self.case, self.seed, seq)
        keys = [row["key"] for row in instructions]
        recorded = []
        completed = threading.Event()
        self.submit(self.visibility, self.observe_chain, seq, keys, recorded, target, completed)
        try:
            for index, row in enumerate(instructions):
                payload = b64decode(row["data_b64"], validate=True)
                write, _, _ = self.client.write(region, "alpha", "chain", "objects", row["key"], payload, "traffic",
                                                 idem=f"chain-{self.seed}-{seq}-{index}")
                recorded.append(write["id"])
        finally:
            completed.set()

    def read_candidates(self, model, tenant="alpha"):
        routes = self.latest(tenant)
        alias = routes["aliases"].get(model)
        if alias is None:
            return [(r, 1) for r in REGIONS if routes["regions"][r]["healthy"]]
        return [(r, alias[r]["weight"]) for r in REGIONS if alias[r]["serving"]]

    def inference(self, index, scheduled_ns):
        request = self.generator.chat_request(self.seed, index)
        body, tenant = request["body"], request["tenant"]
        candidates = self.read_candidates(body["model"], tenant)
        if not candidates:
            return
        total = sum(weight for _, weight in candidates)
        stream = self.generator.Stream(self.seed, f"route-choice/{index}")
        if total == 0:
            region = candidates[stream.below(len(candidates))][0]
        else:
            selected = stream.below(total)
            for region, weight in candidates:
                if selected < weight:
                    break
                selected -= weight
        key = request.get("idempotency_key", "route-" + request["request_id"])
        headers = {"X-IDD-Request-Id": request["request_id"], "Idempotency-Key": key}
        sent_to = region
        attempts = []
        switched = False
        deadline = time.monotonic() + self.plan["client_timeout_ms"] / 1000
        for attempt in range(3):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            record, response = self.client.call(
                region, "api", self.client.tenants[tenant], "POST", "/v1/chat/completions",
                payload=body, headers=headers, name="route", timeout_s=remaining)
            attempts.append(record["id"])
            status, failed = record["status"], record["transport"] is not None
            if not failed and isinstance(status, int) and 200 <= status < 300:
                break
            if attempt == 2:
                break
            try:
                error = json.loads(response).get("error", {}).get("code") if response else None
            except (ValueError, AttributeError):
                error = None
            before_response = failed and record["first_byte_ns"] is None
            unavailable_elsewhere = (status, error) in ((503, "NOT_SERVING"), (404, "VERSION_NOT_IN_REGION"))
            if before_response or unavailable_elsewhere:
                if switched:
                    break
                for candidate in REGIONS:
                    self.poll_routes(candidate, tenant)
                peer = "west" if region == "east" else "east"
                if peer not in {r for r, _ in self.read_candidates(body["model"], tenant)}:
                    break
                switched, region = True, peer
            elif failed:
                continue
            elif (status, error) in ((503, "UNAVAILABLE"), (504, "TIMEOUT"), (429, "OVERLOADED")):
                hint = record["response_headers"].get("retry-after-ms", "")
                delay_ms = max((100 * (2**attempt)) * (.5 + .5 * stream.unit()),
                               int(hint) if hint.isdecimal() else 0)
                if time.monotonic() + delay_ms/1000 >= deadline:
                    break
                self.closed.wait(delay_ms/1000)
            else:
                break
        self.sink.append("requests.jsonl", {"id": request["request_id"], "tenant": tenant, "kind": "route",
                                            "plan_index": index, "body": body, "idempotency_key": key, "region_sent": sent_to,
                                            "attempt_http_ids": attempts, "scheduled_ns": scheduled_ns, "replay_of": None})
        if self.family in ("regionloss", "partition") and attempts and status == 200 and not failed:
            self.repeat(index, request, key, region)

    def repeat(self, index, request, key, original_region):
        instruction = self.generator.billing_pattern(self.seed, index)
        variant = instruction["kind"]
        if variant == "replay-same-region":
            kind, region, identity = "replay", original_region, request["request_id"] + "-replay"
        elif variant == "retry-other-region" and self.cross_retry is not None and self.cross_retry.is_file():
            kind, region, identity = "retry-other", "west" if original_region == "east" else "east", request["request_id"]
        else:
            return
        if self.closed.wait(instruction["delay_ms"] / 1000) or (self.pause and self.pause.is_file()):
            return
        if kind == "retry-other" and not self.cross_retry.is_file():
            return
        scheduled = time.monotonic_ns()
        tenant, body = request["tenant"], request["body"]
        record, _ = self.client.call(
            region, "api", self.client.tenants[tenant], "POST", "/v1/chat/completions",
            payload=body, headers={"X-IDD-Request-Id": identity, "Idempotency-Key": key}, name=kind,
            timeout_s=self.plan["client_timeout_ms"] / 1000)
        self.sink.append("requests.jsonl", {"id": identity, "tenant": tenant, "kind": kind, "plan_index": None,
                                            "body": body, "idempotency_key": key, "region_sent": region,
                                            "attempt_http_ids": [record["id"]], "scheduled_ns": scheduled,
                                            "replay_of": request["request_id"]})

    def poll(self, region, endpoint, path, output):
        record, _ = self.client.call(region, endpoint, self.client.keys["health"], "GET", path, name=output,
                                     timeout_s=2)
        self.sink.append(output + ".jsonl", {"region": region, "http_id": record["id"]})

    def close(self):
        for executor in (self.workers, self.inference_workers, *self.direct_workers.values()):
            executor.shutdown(wait=True)
        self.visibility.shutdown(wait=True)
        self.marker_polls.shutdown(wait=True)

    def run(self, duration):
        tasks = []
        start = time.monotonic_ns()
        end = start + int(duration * 1_000_000_000)
        def add(frequency, callback, mutates=False, workers=None):
            ticks = round(1_000_000_000 / frequency)
            tasks.append([start, ticks, callback, 0, mutates, workers or self.workers])
        for r in REGIONS:
            for tenant in self.client.tenants:
                self.poll_routes(r, tenant)
                add(1000/self.plan["route_poll_ms"], lambda _, __, r=r, t=tenant: self.poll_routes(r, t))
            for interval, endpoint, path, output in (
                    ("status_read_ms", "admin", "/geo/v1/status", "status_reads"),
                    ("metrics_scrape_ms", "metrics", "/metrics", "metric_scrapes"),
                    ("alert_read_ms", "admin", "/geo/v1/alerts", "alert_reads")):
                add(1000/self.plan[interval], lambda _, __, r=r, e=endpoint, p=path, o=output: self.poll(r, e, p, o))
            add(1 / 60, lambda _, __, r=r: self.poll(r, "admin", "/geo/v1/policy", "policy_reads"))
            add(self.plan["direct_writer_per_s_per_region"], lambda seq, at, r=r: self.writer("direct-"+r, seq, at),
                mutates=True, workers=self.direct_workers[r])
        add(self.plan["routed_writer_per_s"], lambda seq, at: self.writer("routed", seq, at), mutates=True)
        add(self.plan["markers_per_s"], lambda seq, at: self.writer("marker", seq, at), mutates=True)
        add(1/self.plan["chain_every_s"], self.chain, mutates=True)
        add(self.plan["inference_route_per_s"], self.inference, mutates=True, workers=self.inference_workers)
        if self.alias_cycle is not None:
            add(1/self.plan["alias_cas_every_s"], self.alias, mutates=True)
        try:
            while not self.closed.is_set():
                now = time.monotonic_ns()
                if now >= end:
                    break
                for item in tasks:
                    at, interval, callback, seq, mutates, workers = item
                    if now >= at:
                        if not (mutates and self.pause and self.pause.is_file()):
                            self.submit(workers, callback, seq, at)
                        item[0] += interval
                        item[3] += 1
                soon = min(row[0] for row in tasks)
                self.closed.wait(max(0., min((soon-now)/1_000_000_000, 0.1)))
        finally:
            self.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inventory", required=True, type=Path)
    parser.add_argument("--grading", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--family", required=True, choices=("steady", "switchover", "regionloss", "partition", "upgrade"))
    parser.add_argument("--seed", required=True, type=int)
    parser.add_argument("--duration", required=True, type=float)
    parser.add_argument("--pause-flag", type=Path)
    parser.add_argument("--cross-retry-flag", type=Path)
    parser.add_argument("--alias-cycle", type=Path)
    args = parser.parse_args()
    args.out.mkdir(mode=0o700)
    generator = load_generator(args.grading / "workload_gen.py")
    plan = json.loads((args.grading / "plan.json").read_text())
    if args.seed not in plan["seeds"]:
        parser.error("seed must be in the request plan")
    alias_cycle = json.loads(args.alias_cycle.read_text()) if args.alias_cycle is not None else None
    runner = Traffic(Client(Artifacts(args.out), json.loads(args.inventory.read_text())), generator, plan,
                     args.family, args.seed, pause=args.pause_flag, cross_retry=args.cross_retry_flag,
                     alias_cycle=alias_cycle)
    runner.run(args.duration)
    if runner.errors:
        raise RuntimeError(f"{len(runner.errors)} observations did not complete")


if __name__ == "__main__":
    main()
