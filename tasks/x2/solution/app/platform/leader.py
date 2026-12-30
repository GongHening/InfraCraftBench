# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The leading coordinator: executes what the gateways ask for."""
from collections import Counter
from contextlib import contextmanager, suppress
import hashlib
import itertools
import math
import secrets
import threading
import time

import hng
from observability import sample
from operations import Operations
from quarry import compact, continued, describe, dial, Error, now_ms, stream, TRANSPORT
from quotas import Quotas
from replicas import Replicas
from writer import Writer

VIEWS = 2                       # per tenant
VIEW_LIFETIME = 2_700_000       # milliseconds


class Leader:
    """One term of leadership.

    An operation is complete when its receipt is recorded: that of a write in the commit log, together with the
    document, and that of a query in the journal. The receipt is the charge, and the response to a repeated request.
    """

    def __init__(self, settings, state, journal, telemetry, library, pod, deposed):
        self.settings, self.config, self.token = settings, settings["config"], settings["credentials"]["internal"]
        self.state, self.journal, self.telemetry, self.library, self.pod = state, journal, telemetry, library, pod
        self.deposed = lambda: deposed(self)
        self.replicas = Replicas(settings, state, telemetry)
        self.writer = Writer(settings, state, journal, telemetry, self.replicas.publish, self.deposed)
        self.operations = Operations(state, self.replicas)
        self.quotas = Quotas(self.config["tenants"], state)
        self.lock = threading.Lock()    # guards the next three
        self.turns = {}                 # operation -> [lock, requests that hold it or wait for it]
        self.generating = Counter()     # answers under way, by generator
        self.avoided = Counter()        # generator -> time until which it is the last choice
        self.opening = Counter()        # views being opened, by tenant; guarded by state.changed
        self.firing = {}                # alert -> time of its start in Unix ms
        threading.Thread(target=self.keep_house, daemon=True).start()

    def close(self):
        self.writer.close()
        self.replicas.close()

    def keep_house(self):
        for turn in itertools.count():
            time.sleep(.5)
            if self.replicas.closed:
                return
            self.writer.settle_all()
            if self.writer.superseded():
                self.deposed()      # and stop answering reads from a state that others have moved on from
            if turn % 10 == 0:
                with suppress(Error, *TRANSPORT):
                    # A coordinator that has been superseded can have completed queries until it noticed.
                    self.state.read_journals()
            if turn % 60 == 0:
                self.state.expire()

    # Requests of clients

    def execute(self, req):
        """Everything but answers. Returns the response."""
        action = req["action"]
        if action in ("ingest", "delete"):
            return self.write(req)
        if action == "retrieve":
            return self.retrieve(req)
        self.current(req)
        if action == "usage":
            totals = self.state.usage_between(req["tenant"], *req["range"])
            return dict(status=200, version=0, body={
                "tenant": req["tenant"], "from": req["range"][0], "to": req["range"][1],
                "units": {unit: str(count) for unit, count in totals.items()}})
        return self.document(req) if action == "get_document" else self.chunk(req)

    def current(self, req):
        """A session that has seen a newer version than this state holds has met a later leader."""
        if req["session"] > self.state.newest[req["tenant"]]:
            self.deposed()
            raise Error("NOT_LEADER")

    @contextmanager
    def operation(self, req):
        """Let one request at a time execute an operation. Yields the fingerprint of the request and the receipt, if
        the operation is complete already."""
        self.current(req)
        fingerprint = hashlib.sha256(compact([req["action"], req["path"], req["body"]])).hexdigest()
        with self.turn(self.state.identity(req["tenant"], req["key"], req["attempt"]), req["deadline"]):
            receipt = self.state.receipt(req["tenant"], req["key"], req["attempt"])
            if receipt and receipt["fingerprint"] != fingerprint:
                raise Error("IDEMPOTENCY_CONFLICT")
            if not receipt and req["deadline"] and now_ms() >= req["deadline"]:
                raise Error("DEADLINE_EXCEEDED")
            yield fingerprint, receipt

    @contextmanager
    def turn(self, operation, deadline):
        with self.lock:
            entry = self.turns.setdefault(operation, [threading.Lock(), 0])
            entry[1] += 1
        try:
            if not entry[0].acquire(timeout=max(0, deadline - now_ms()) / 1000 if deadline else 60):
                raise Error("DEADLINE_EXCEEDED" if deadline else "UNAVAILABLE", False)
            try:
                yield
            finally:
                entry[0].release()
        finally:
            with self.lock:
                entry[1] -= 1
                if not entry[1]:
                    del self.turns[operation]

    def write(self, req):
        with self.operation(req) as (fingerprint, receipt):
            receipt = receipt or self.writer.commit(req, fingerprint)
        return dict(receipt["response"], replay=receipt["id"] != req["attempt"])

    def retrieve(self, req):
        with self.operation(req) as (fingerprint, receipt):
            if receipt:
                self.check_evidence(receipt, receipt["response"]["body"]["results"])
                body = self.with_texts(receipt)
            else:
                k = req["body"].get("k", self.config["retrieval"]["default_k"])
                with self.view(req) as view, self.quotas.admitted(req["tenant"], 0):
                    body = self.search(req, req["body"]["query"], k, view)
                    if view:
                        body["view"] = view["token"]
                    # Only the log holds text, so that removing a version there removes it everywhere.
                    stored = dict(body, results=without_texts(body["results"]))
                    receipt = self.complete(req, fingerprint, {"embed_queries": "1", "retrieve_requests": "1"},
                                            dict(status=200, body=stored, version=newest(body["results"])), view)
            return dict(receipt["response"], body=body, replay=receipt["id"] != req["attempt"])

    def answer(self, req):
        """Execute an answer or repeat a completed one. Yields its events behind a head for the gateway."""
        with self.operation(req) as (fingerprint, receipt):
            if receipt:
                response = receipt["response"]
                self.check_evidence(receipt, response["meta"]["retrieval"]["results"])
                yield ["head", {"replay": receipt["id"] != req["attempt"], "version": response["version"]}]
                yield ["meta", response["meta"]]
                for index, text in enumerate(response["texts"]):
                    yield ["token", {"index": index, "text": text}]
            else:
                texts, body, config = [], req["body"], self.config["generation"]
                limit = body.get("max_tokens", config["default_max_tokens"])
                with self.view(req) as view, self.quotas.admitted(req["tenant"], limit):
                    found = self.search(req, body["question"], body.get("k", config["default_k"]), view, whole=True)
                    version, began = newest(found["results"]), time.time_ns()
                    for kind, value in self.generate(req, found, limit):
                        if kind == "meta":
                            meta = dict(value, view=view["token"]) if view else value
                            yield ["head", {"replay": False, "version": version}]
                            yield ["meta", meta]
                        elif kind == "token":
                            texts.append(value["text"])
                            yield [kind, value]
                    response = dict(meta=meta, texts=texts, done=value, version=version)
                    usage = value["usage"]
                    self.telemetry.span("quarry.generate", req["trace"], began,
                                        {"quarry.model": meta["model"],
                                         "quarry.template_version": meta["template_version"],
                                         "quarry.prompt_tokens": usage["prompt_tokens"],
                                         "quarry.completion_tokens": usage["completion_tokens"],
                                         "simaccel.request_tag": req["request_id"]})
                    receipt = self.complete(req, fingerprint, {
                        "embed_queries": "1", "answer_requests": "1", "prompt_tokens": str(usage["prompt_tokens"]),
                        "completion_tokens": str(usage["completion_tokens"])}, response, view)
            yield ["done", response["done"]]

    def complete(self, req, fingerprint, units, response, view):
        """Record that a query is complete. From here on it is charged, and its key returns this response."""
        receipt = dict(id=req["attempt"], tenant=req["tenant"], op=req["action"], idempotency_key=req["key"],
                       request_id=req["request_id"], fingerprint=fingerprint, at=now_ms(), units=units,
                       response=response)
        if view:
            receipt["view"] = view
        if not self.state.remember(receipt):
            raise Error("NOT_LEADER", False)        # another coordinator has completed the operation meanwhile
        number = self.journal.append(receipt)
        if req["body"].get("view") == "new":
            self.journal.wait(number)       # the token must stay valid from now on, whatever happens
        else:
            self.journal.wait_unless_failing(number)
        if self.replicas.closed:
            # The next coordinator may have read the journals before this receipt was there.
            raise Error("NOT_LEADER", False)
        return receipt

    def check_evidence(self, receipt, results):
        """A response cannot be repeated once its view has expired or one of its sources has been removed."""
        view = receipt.get("view")
        if view and view["until"] <= now_ms():
            raise Error("REPLAY_EXPIRED")
        for row in results:
            found = self.state.document(receipt["tenant"], row["collection"], row["doc_id"])
            if not found or found[0].version != row["doc_version"]:
                raise Error("REPLAY_EXPIRED")
        if view:
            self.journal.wait()

    def with_texts(self, receipt):
        """The body of a stored retrieval, with the texts of its chunks read from the log again."""
        body, tenant = receipt["response"]["body"], receipt["tenant"]
        names = {(row["collection"], row["doc_id"]) for row in body["results"]}
        records = dict(zip(names, self.state.objects.map(lambda name: self.record(tenant, *name), names)))
        rows = []
        for row in body["results"]:
            record = records[row["collection"], row["doc_id"]]
            if not record or record["version"] != row["doc_version"]:
                raise Error("REPLAY_EXPIRED")
            rows.append(dict(row, text=record["text"].encode()[row["start"]:row["end"]].decode()))
        return dict(body, results=rows)

    def search(self, req, query, k, view, *, whole=False):
        """Embed a query and rank the chunks of the serving generation, or of a view. Returns the body of a response.
        A view and a `whole` result never leave a shard out."""
        generation, model = (view["generation"], view["model"]) if view else self.state.active
        began = time.time_ns()
        vector = hng.vector_b64(self.library.embed(model, query.encode()))
        self.telemetry.span("quarry.embed", req["trace"], began, {"quarry.embedding_model": model, "quarry.texts": 1})
        results, missing = self.replicas.search(req, vector, k, generation, model, view and view["cut"])
        if missing and (view or whole):
            raise Error("SHARD_UNAVAILABLE")
        return dict(embedding_model=model, index_generation=generation, partial=bool(missing), missing_shards=missing,
                    results=results)

    @contextmanager
    def view(self, req):
        """The evidence view of a query, None for a live one. A new view takes its slot at once, and keeps it only if
        the query that opens it completes."""
        state, tenant, token = self.state, req["tenant"], req["body"].get("view")
        if token is None:
            yield None
        elif token != "new":
            view = state.active_views(tenant).get(token)
            if view is None:
                raise Error("INVALID_VIEW")
            yield view
        else:
            def free():
                return VIEWS - len(state.active_views(tenant))

            with state.changed:
                # An opening under way can still fail. Only a full table refuses another one.
                if not state.changed.wait_for(lambda: free() <= 0 or self.opening[tenant] < free(), 10):
                    raise Error("UNAVAILABLE")
                if free() <= 0:
                    raise Error("VIEW_LIMIT")
                self.opening[tenant] += 1
                # One instant for everything: the evidence set is what the heads of the logs cover.
                generation, model = state.active
                view = dict(token=secrets.token_urlsafe(32), until=now_ms() + VIEW_LIFETIME, cut=state.heads(tenant),
                            generation=generation, model=model)
            try:
                yield view
            finally:
                with state.changed:
                    self.opening[tenant] -= 1
                    state.changed.notify_all()

    def generate(self, req, found, limit):
        """The events of a generation. When a generator fails, another one continues where it stopped."""
        body, deadline = req["body"], req["deadline"]
        template = body.get("template", self.config["tenants"][req["tenant"]]["default_template"])
        request = dict(question=body["question"], results=found["results"], template=template, max_tokens=limit,
                       temperature=body.get("temperature", 0), top_p=body.get("top_p", 1), seed=body.get("seed", "0"),
                       request_id=req["request_id"], deadline=deadline, embedding_model=found["embedding_model"],
                       index_generation=found["index_generation"])
        until = time.monotonic() + (deadline - now_ms()) / 1000 if deadline else math.inf

        def attempt(host):
            with self.lock:
                self.generating[host] += 1
            try:
                yield from stream(dial(host, 1), "generate", self.token, request, until)
            except (Error, *TRANSPORT) as error:
                if not isinstance(error, Error) or error.code == "UNAVAILABLE":
                    self.avoided[host] = time.monotonic() + 5
                raise
            finally:
                with self.lock:
                    self.generating[host] -= 1

        with self.lock:
            now = time.monotonic()
            hosts = sorted(self.settings["generators"],
                           key=lambda host: (self.avoided[host] > now, self.generating[host], secrets.randbits(16)))
        return continued(map(attempt, 2 * hosts), "done", {"UNAVAILABLE"})

    def record(self, tenant, collection, doc_id):
        """The log record of a live document, or None."""
        for _ in range(10):
            found = self.state.document(tenant, collection, doc_id)
            if not found:
                return None
            entry, log = found
            record = self.state.bucket.get(log.key(entry.serial))
            if record:
                return record
            # The version has been replaced and its record emptied since. The next look finds its successor.
        raise Error("UNAVAILABLE")

    def document(self, req):
        record = self.record(req["tenant"], req["collection"], req["doc_id"])
        if record is None:
            raise Error("DOCUMENT_NOT_FOUND")
        body = {name: record[name] for name in ("collection", "doc_id", "version", "text", "labels", "bytes")}
        return dict(status=200, version=record["version"],
                    body=dict(body, chunks=describe(record, self.config["chunk"])))

    def chunk(self, req):
        doc_id = req["doc_id"].partition("~")[0]
        record = self.record(req["tenant"], req["collection"], doc_id)
        parts = describe(record, self.config["chunk"]) if record else ()
        part = next((part for part in parts if part["chunk_id"] == req["doc_id"]), None)
        if part is None:
            raise Error("CHUNK_NOT_FOUND")
        data, model = record["text"].encode()[part["start"]:part["end"]], self.state.active[1]
        body = dict(part, collection=record["collection"], doc_id=doc_id, doc_version=record["version"],
                    text=data.decode(), embedding_model=model)
        if req["vector"]:
            body["vector_b64"] = hng.vector_b64(self.library.embed(model, data))
        return dict(status=200, version=record["version"], body=body)

    # Requests of operators

    def rebuild(self, request):
        return self.start_operation("rebuild", request["embedding_model"], request["attempt"])

    def compact(self, request):
        return self.start_operation("compact", None, request["attempt"])

    def start_operation(self, kind, model, identity):
        row = self.operations.start(kind, model, identity)
        return dict(operation_id=row["operation_id"], kind=kind, state="RUNNING")

    def index_operation(self, request):
        with self.state.changed:
            row = self.state.operations.get(request["id"])
            if row is None:
                raise Error("OPERATION_NOT_FOUND")
            return dict(row)

    def ledger(self, _):
        return {"rows": self.state.charged()}

    def topology(self, _):
        self.replicas.sample()
        placement, name = self.settings["placement"], self.settings["writer"].rpartition(":")[0]
        generation, model = self.state.active
        return {"embedding_model": model, "index_generation": generation,
                "shards": [{"shard": shard, "replicas": [
                    {"pod": replica.pod, "worker": placement[replica.host.rpartition(":")[0]], "state": replica.state}
                    for replica in replicas]} for shard, replicas in enumerate(self.replicas.shards)],
                "appliers": [{"pod": self.pod, "worker": placement[name]}]}

    def alerts(self, _):
        self.replicas.sample()
        active = {("QuarryShardDegraded", str(shard)): {"shard": str(shard)}
                  for shard, replicas in enumerate(self.replicas.shards)
                  if any(replica.state != "serving" for replica in replicas)}
        if self.replicas.lag() >= 3000:
            active["QuarryFreshnessLagHigh", ""] = {}
        now = now_ms()
        with self.lock:
            self.firing = {alert: self.firing.get(alert, now) for alert in active}
            return {"alerts": [{"name": alert[0], "state": "firing", "since_ms": self.firing[alert], "labels": labels}
                               for alert, labels in active.items()]}

    def metrics(self, _):
        self.replicas.sample()
        model, rows = self.state.active[1], []
        for shard, replicas in enumerate(self.replicas.shards):
            for replica in replicas:
                live = replica.models.get(model, 0) if replica.state != "down" else 0
                rows.append(sample("quarry_index_vectors", live, shard=shard, replica=replica.number, state="live"))
                rows.append(sample("quarry_index_vectors", 0, shard=shard, replica=replica.number, state="tombstone"))
            rows.append(sample("quarry_shard_replicas_serving",
                               sum(replica.state == "serving" for replica in replicas), shard=shard))
        for tenant in self.state.tenants:
            rows.extend(sample("quarry_billing_units_total", count, tenant=tenant, unit=unit)
                        for unit, count in self.state.usage_between(tenant, 0, float("inf")).items())
        rows.extend(self.replicas.freshness.rows("quarry_freshness_lag_seconds"))
        rows.append(sample("quarry_purge_pending_versions", self.writer.pending_purges()))
        return {"rows": rows}


def without_texts(results):
    return [{name: value for name, value in row.items() if name != "text"} for row in results]


def newest(results):
    """The highest document version among results."""
    return max((int(row["doc_version"]) for row in results), default=0)
