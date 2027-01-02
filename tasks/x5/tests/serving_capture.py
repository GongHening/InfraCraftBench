"""Generate bounded independent serving requests from observed route documents."""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import itertools
import json
import random
import string
import time

from private_draw import private_rng


class Serving:
    def __init__(self, case):
        self.case = case
        self.client, self.sink = case.client, case.sink
        self.ids = itertools.count(1000)
        self.region = ("east", "west")

    def get_route(self, region, tenant):
        record, raw = self.client.call(region, "api", self.client.tenants[tenant], "GET", "/geo/v1/routes",
                                       name="route-poll", timeout_s=.55)
        self.sink.append("route_polls.jsonl", {"region": region, "tenant": tenant, "http_id": record["id"]})
        if record["status"] != 200 or record["transport"] is not None:
            return None
        try:
            return json.loads(raw)
        except ValueError:  # X5-INF-003 judges the captured document.
            return None

    def request(self, index, tenant, routes, *, kind="route", fixed=None, model="prod-small",
                replay_of=None, original=None):
        rng = random.Random((self.case.seed * 100000) + index)
        body = {"model": model, "messages": [{"role": "user", "content": f"Twinlake replay sample {index}"}],
                "temperature": .65, "top_p": .9, "max_tokens": 6, "seed": rng.getrandbits(31)}
        identity = f"{self.case.family}-{self.case.seed}-serve-{index}"
        idem = identity
        if original:
            body, idem = original["body"], original["idempotency_key"]
        if fixed is None:
            targets = routes["aliases"].get(model)
            if targets:
                candidates = [r for r in self.region if targets[r]["serving"]]
                if not candidates:
                    return None
                weights = [targets[r]["weight"] for r in candidates]
                region = rng.choices(candidates, weights=weights if sum(weights) else None)[0]
            else:
                candidates = [r for r in self.region if routes["regions"][r]["healthy"]]
                if not candidates:
                    return None
                region = rng.choice(candidates)
        else:
            candidates, region = [fixed], fixed
        started = time.monotonic_ns()
        trace = hashlib.sha256(identity.encode()).hexdigest()[:48]
        headers = {"X-IDD-Request-Id": identity, "Idempotency-Key": idem,
                   "Traceparent": f"00-{trace[:32]}-{trace[32:]}-01"}
        attempts = []
        first = region
        for dest in [region, *(r for r in candidates if r != region)]:
            record, raw = self.client.call(dest, "api", self.client.tenants[tenant], "POST",
                                           "/v1/chat/completions", payload=body, headers=headers,
                                           name=kind, timeout_s=6)
            attempts.append(record["id"])
            if fixed is not None or (record["status"] == 200 and record["transport"] is None):
                break
            if record["first_byte_ns"] is not None and record["transport"] is not None:
                break
            if raw:
                try:
                    code = json.loads(raw)["error"]["code"]
                except (ValueError, KeyError, TypeError):
                    code = None
                if code not in ("NOT_SERVING", "VERSION_NOT_IN_REGION", "UNAVAILABLE"):
                    break
        row = {"id": identity, "tenant": tenant, "kind": kind, "body": body,
               "idempotency_key": idem, "region_sent": first, "attempt_http_ids": attempts,
               "scheduled_ns": started, "replay_of": replay_of, "final_status": record["status"]}
        self.sink.append("requests.jsonl", row)
        return row

    def quota_round(self, plan, *, after_promotion):
        """A direct stream per region, with a barrier before probing the exhausted cap."""
        prefix = f"quota/{self.case.seed}"
        hot = self.region[plan["hot_region_index"]]
        duplicates = 2 * plan["overlap_pairs"]

        def fresh(rng):
            content = "".join(rng.choice(string.digits if i % 2 else string.ascii_lowercase)
                              for i in range(plan["content_bytes"]))
            return {"idempotency_key": rng.randbytes(16).hex(),
                    "body": {"model": "chat-small@1", "messages": [{"role": "user", "content": content}],
                             "max_tokens": 1, "seed": rng.getrandbits(31), "temperature": .65, "top_p": .9}}

        overlap = private_rng(f"{prefix}/shared")
        shared = [] if after_promotion else [fresh(overlap) for _ in range(duplicates)]

        def send(region, count, kind):
            rng = private_rng(f"{prefix}/{kind}/{region}")
            stream = shared + [fresh(rng) for _ in range(count - len(shared))]
            rng.shuffle(stream)
            for unit in stream:
                self.request(rng.getrandbits(64), plan["tenant"], None, kind=kind, fixed=region, original=unit)

        with ThreadPoolExecutor(2) as pool:
            if after_promotion:
                list(pool.map(lambda r: send(r, (40 + duplicates) // 2, "quota-second"), self.region))
                list(pool.map(lambda r: send(r, 2, "quota-over"), self.region))
            else:
                list(pool.map(lambda r: send(r, 40 if r == hot else 20, "quota-first"), self.region))

    def burst(self, count, alias="prod-small", fixed=None, kind="route", tenant="alpha", *,
              skip_unavailable=False):
        candidates = [self.get_route(r, tenant) for r in self.region] if fixed is None else []
        routes = [r for r in candidates if r]
        if fixed is None and not routes:
            if skip_unavailable:
                # Both route polls are in the capture. Do not invent a request
                # or abort concurrent mutation probes when neither answered.
                self.case.record("route-unavailable", alias=alias, tenant=tenant)
                return []
            raise RuntimeError("no open route for serving workload")
        latest = max(routes, key=lambda route: int(route["epoch"])) if routes else None
        with ThreadPoolExecutor(12) as executor:
            tasks = [executor.submit(self.request, next(self.ids), tenant, latest,
                                     kind=kind, fixed=fixed, model=alias) for _ in range(count)]
            return [item.result() for item in tasks]

    def aliases(self, regions=("east", "west"), tenant="alpha", *, timeout_s=.5):
        for region in regions:
            record, _ = self.client.call(region, "api", self.client.tenants[tenant],
                                         "GET", "/api/v1/registry/aliases/prod-small",
                                         name="alias-poll", timeout_s=timeout_s)
            self.sink.append("alias_polls.jsonl", {"region": region, "tenant": tenant,
                             "alias": "prod-small", "http_id": record["id"]})

    def weights(self, region, east, west):
        response, _ = self.client.call(region, "admin", self.client.keys["operator"], "PUT",
                                       "/geo/v1/traffic/prod-small",
                                       payload={"weights": {"east": east, "west": west}}, name="route-weight")
        self.case.require(response["status"] == 200, f"traffic weights refused: {response['id']}")
        return response
