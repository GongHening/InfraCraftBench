# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The gateway role: the public HTTP API in front of the leading coordinator."""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import math
import time
from urllib.parse import parse_qs
import uuid

from observability import exposition, Requests, sample
from quarry import (check_body, COLLECTION, compact, connect, continued, DOC_ID, Error, internal, is_match, NAMES,
                    now_ms, post, required, session_token, session_version, stream, TRANSPORT, Unreachable)

ROUTES = {("POST", "/v1/retrieve"): "retrieve", ("POST", "/v1/answer"): "answer", ("GET", "/v1/usage"): "usage"}
RESOURCES = {("PUT", "documents"): "ingest", ("DELETE", "documents"): "delete", ("GET", "documents"): "get_document",
             ("GET", "chunks"): "get_chunk"}        # below /v1/collections/{collection}/


class LeaderClient:
    """Calls the leading coordinator, whichever instance that is.

    A coordinator that is replaced or restarted is missed for a moment. A call waits for the next one instead of
    failing, and it is repeated when its connection breaks: the coordinator knows an operation by the ID of its
    request, so a repetition finds the receipt of the first execution.
    """

    PATIENCE = 10       # seconds for a call without a deadline

    def __init__(self, service, token):
        self.name, _, port = service.rpartition(":")
        self.port, self.token = int(port), token
        self.last = None        # the address that led when it was last asked

    def until(self, deadline):
        """The monotonic time at which a call for a client request ends. The coordinator keeps the deadline itself."""
        return time.monotonic() + (self.PATIENCE if deadline is None else max(0, deadline - now_ms()) / 1000 + .1)

    def connections(self, until):
        """Connections to one instance after the other. The caller takes the next one until it has met the leader."""
        while time.monotonic() < until:
            for address in sorted(NAMES.addresses(self.name), key=lambda address: address != self.last):
                try:
                    conn = connect(address, self.port, max(.001, until - time.monotonic()))
                except Unreachable:
                    continue
                self.last = address
                yield conn
                self.last = None
            time.sleep(.03)

    def ask(self, action, payload, until):
        definite = True
        for conn in self.connections(until):
            try:
                return post(conn, action, self.token, payload)
            except Error as error:
                if error.code != "NOT_LEADER":
                    raise
                definite = definite and error.definite
            except TRANSPORT:
                definite = False
        raise Error("UNAVAILABLE", definite)

    def answer(self, payload):
        """The events of an answer. Without a deadline it takes as long as it has to, once a leader is found."""
        until = self.until(payload["deadline"])
        end = until if payload["deadline"] else math.inf
        return continued((stream(conn, "answer", self.token, payload, end) for conn in self.connections(until)),
                         "done", {"NOT_LEADER"})

    def available(self):
        for conn in self.connections(time.monotonic() + .4):
            try:
                if post(conn, "status", self.token, {})["leads"]:
                    return True
            except (Error, *TRANSPORT):
                pass
        return False


class Gateway:
    def __init__(self, settings, bucket, telemetry, pod, service, version):
        self.settings, self.config, self.credentials = settings, settings["config"], settings["credentials"]
        self.telemetry = telemetry
        self.pod, self.service, self.version, self.began = pod, service, version, time.time()
        self.leader = LeaderClient(settings["writer"], self.credentials["internal"])
        self.requests = Requests(bucket, service)
        self.pool = ThreadPoolExecutor(max_workers=8)
        self.actions = {}

    def start(self):
        """Nothing to prepare: all state is with the coordinator."""

    def ready(self):
        """Without a leading coordinator this gateway can neither read nor write."""
        return self.leader.available()

    def stop(self, drain):
        drain(2.4)
        self.requests.save()

    def serve(self, http, credential, route, query):
        """Answer one public request. `http` carries the request and what is reported about it."""
        if credential not in ("tenant", "operator", "health"):
            raise Error("UNAUTHENTICATED")
        parts = route.split("/")
        if len(parts) == 6 and parts[1:3] == ["v1", "collections"]:
            action, names = RESOURCES.get((http.command, parts[4])), (parts[3], parts[5])
        else:
            action, names = ROUTES.get((http.command, route)), None
        http.route = action or "admin"
        if route.startswith("/admin/") or route == "/metrics":
            if credential != "operator":
                raise Error("PERMISSION_DENIED")
            return self.administer(http, route)
        if credential != "tenant":
            raise Error("PERMISSION_DENIED")
        if action is None:
            raise Error("NOT_FOUND")
        self.forward(http, self.read(http, action, names, route, query))

    def record(self, http, status, began):
        """Trace and count a request that has been answered."""
        self.telemetry.span("quarry.http", http.trace, began,
                            {"quarry.tenant": http.tenant or "", "quarry.request_id": http.request_id,
                             "quarry.route": http.route, "http.response.status_code": status},
                            ident=http.trace["root"], parent=http.trace["parent"])
        if http.tenant is not None:
            self.requests.count(http.tenant, http.route, status, (time.time_ns() - began) / 1e9)

    def read(self, http, action, names, route, query):
        """Validate a tenant's request and make it the request to the coordinator."""
        required(is_match(r"[A-Za-z0-9._:/@=+-]{1,64}", http.request_id))
        key, deadline = http.headers.get("Idempotency-Key"), http.headers.get("X-Quarry-Deadline-Ms")
        required(key is None or is_match(r"[A-Za-z0-9._:-]{1,128}", key))
        if deadline is not None:
            required(is_match(r"[0-9]{1,18}", deadline))
            deadline = min(int(deadline), now_ms() + 3_600_000)     # no timer has to hold more than an hour
            if deadline <= now_ms():
                raise Error("DEADLINE_EXCEEDED")
        session = session_version(self.credentials["internal"], http.tenant, http.headers.get("X-Quarry-Session"))
        req = dict(action=action, tenant=http.tenant, path=route, key=key, deadline=deadline, session=session,
                   request_id=http.request_id, attempt=uuid.uuid4().hex, trace=http.trace)
        if names:
            # What is not a chunk ID is the ID of no chunk, but a malformed document ID is an error.
            required(is_match(COLLECTION, names[0]) and (action == "get_chunk" or is_match(DOC_ID, names[1])))
            req.update(collection=names[0], doc_id=names[1], vector=parse_qs(query).get("include") == ["vector"])
        elif action == "usage":
            limits = [parse_qs(query).get(name, [""])[0] for name in ("from", "to")]
            required(all(is_match(r"[0-9]{1,12}", limit) for limit in limits))
            start, end = map(int, limits)
            required(start < end <= start + 31 * 86400)
            req["range"] = start, end
        body = http.body()
        if action in ("ingest", "delete", "retrieve", "answer"):
            check_body(action, body, self.config)
            req["body"] = body
        return req

    def forward(self, http, req):
        try:
            if req["action"] == "answer":
                self.answer(http, req)
                return
            value = self.leader.ask("execute", req, self.leader.until(req["deadline"]))
        except Error as error:
            if error.code == "UNAVAILABLE" and req["deadline"] and now_ms() >= req["deadline"]:
                raise Error("DEADLINE_EXCEEDED", error.definite) from None
            raise
        http.reply(value["status"], value["body"], self.headers(req, value, value["body"]))

    def headers(self, req, value, body):
        """The response headers of a successful request. `body` is the JSON response or the meta event."""
        covered, secret = max(req["session"], int(value["version"])), self.credentials["internal"]
        headers = {"X-Quarry-Session": session_token(secret, req["tenant"], covered, self.version)}
        if value.get("replay"):
            headers["Idempotent-Replay"] = "true"
        if req["action"] in ("retrieve", "answer"):
            headers.update({"X-Quarry-Embedding-Model": body["embedding_model"],
                            "X-Quarry-Index-Generation": body["index_generation"]})
            if "view" in body:
                headers["X-Quarry-View"] = body["view"]
        if req["action"] == "answer":
            headers["X-Quarry-Template"] = body["template_version"]
        return headers

    def answer(self, http, req):
        """Pass an answer on, event by event or as one JSON body."""
        events = self.leader.answer(req)
        head, meta = next(events)[1], next(events)[1]
        headers = self.headers(req, head, meta)
        if not req["body"].get("stream"):
            text = []
            for kind, value in events:
                if kind == "token":
                    text.append(value["text"])
            http.reply(200, dict(meta, **value, answer="".join(text)), headers)     # the last value is that of done
            return
        http.begin(200, {**headers, "Content-Type": "text/event-stream"})
        http.event("meta", meta)
        try:
            for kind, value in events:
                http.event(kind, value)
        except Error as error:
            http.event("error", {"error": http.describe(error)})

    def administer(self, http, route):
        method, name = http.command, route.removeprefix("/admin/v1/")
        operation = "index/operations/"
        if (method, route) == ("GET", "/metrics"):
            http.reply(200, self.metrics(), {"Content-Type": "text/plain; version=0.0.4"})
        elif (method, name) == ("GET", "config"):
            digest = hashlib.sha256(compact(self.config)).hexdigest()
            http.reply(200, dict(schema=self.config["schema"], sha256=digest, config=self.config))
        elif (method, name) == ("GET", "version"):
            http.reply(200, {"binary_version": self.version, "pods": self.versions()})
        elif method == "GET" and name in ("ledger", "topology", "alerts"):
            http.reply(200, self.lead(name, {}))
        elif method == "GET" and name.startswith(operation):
            http.reply(200, self.lead("index_operation", {"id": name.removeprefix(operation)}))
        elif (method, name) == ("POST", "index/rebuild"):
            body = http.body()
            required(body in ({"embedding_model": "hng-128-v1"}, {"embedding_model": "hng-128-v2"}))
            http.reply(202, self.lead("rebuild", dict(body, attempt=uuid.uuid4().hex)))
        elif (method, name) == ("POST", "index/compact"):
            required(http.body() == {})
            http.reply(202, self.lead("compact", {"attempt": uuid.uuid4().hex}))
        else:
            raise Error("NOT_FOUND")

    def lead(self, action, payload):
        return self.leader.ask(action, payload, self.leader.until(None))

    def versions(self):
        """The instances that answer now, with their versions."""
        def ask(service):
            if service.rpartition(":")[0] == self.service:
                return {"pod": self.pod, "binary_version": self.version}
            try:
                return internal(service, "version", self.credentials["internal"], {}, timeout=.3)
            except (Error, *TRANSPORT):
                return None

        return [row for row in self.pool.map(ask, self.settings["services"]) if row]

    def metrics(self):
        rows = self.requests.rows()
        if self.service == self.settings["metrics_primary"]:
            rows += self.lead("metrics", {})["rows"]
        rows.append(sample("process_start_time_seconds", self.began, pod=self.pod))
        return exposition(rows)
