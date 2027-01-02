"""Seeded operation helpers and portable evidence assembly."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import threading
import time

from common import NS, need, require
import chunker
from evidence import Case, Evidence
from recording import ref
from world import workload


class Workload:
    def __init__(self, cluster, seed, config):
        self.cluster, self.seed, self.config = cluster, seed, config
        self.rec = cluster.recorder
        self.wall_offset = time.time_ns() - time.monotonic_ns()
        self.started = time.monotonic_ns()
        self.replay_contract = self.purge_due = self.deploy_replies = None
        self.view_purge = {}

    def after_purge(self, group, expected):
        evidence = self.view_purge.get(group)
        need(evidence and evidence["removed"] == expected and
             evidence["last_removal_ns"] + 600*NS <= evidence["scan_ns"] <= time.monotonic_ns(),
             f"{group}: incomplete inspection after the removal deadline")
        need(evidence["remaining"] == 0, f"{group}: removed markers still present at inspection")
        return evidence

    @staticmethod
    def docpath(doc):
        return f"/v1/collections/{doc.collection}/documents/{doc.doc_id}"

    @staticmethod
    def chunkpath(doc, chunk_id, suffix=""):
        return f"/v1/collections/{doc.collection}/chunks/{chunk_id}{suffix}"

    def doc(self, tenant, index, revision=0):
        return workload.document(self.seed, tenant, index, revision)

    def send(self, method, path, *, tenant="alpha", kind="probe", purpose="probe", body=None, gateway=None, **kw):
        if gateway is not None:
            kw["endpoint"] = self.cluster.endpoints["gateway"][gateway]
        return self.rec.request(kind, purpose, tenant, method, path, body, **kw)

    def put(self, doc, purpose="load", **kw):
        identity = dict(doc={"tenant":doc.tenant, "index":doc.index, "revision":doc.revision}) if doc.index >= 0 else {"special":doc.doc_id}
        return self.send("PUT", self.docpath(doc), tenant=doc.tenant, kind="overwrite" if doc.revision else "ingest",
                         purpose=purpose, body=workload.ingest_body(doc), **identity, **kw)

    def remove(self, doc, purpose="load", **kw):
        return self.send("DELETE", self.docpath(doc), tenant=doc.tenant, kind="delete", purpose=purpose, **kw)

    def read(self, doc, purpose="readback", **kw):
        return self.send("GET", self.docpath(doc), tenant=doc.tenant, kind="get_document", purpose=purpose, **kw)

    def first(self, doc):
        data = doc.text.encode()
        _, end = chunker.chunk(data, self.config["chunk"]["max_bytes"], self.config["chunk"]["overlap_bytes"])[0]
        return data[:end].decode()

    def query(self, text, tenant="alpha", purpose="load", *, doc=None, k=None, condition=None, **kw):
        return self.send("POST", "/v1/retrieve", tenant=tenant, kind="retrieve", purpose=purpose,
                         body=workload.retrieve_body(text, k, condition),
                         query={"target": {"collection":doc.collection, "doc_id":doc.doc_id, "ordinal":0}} if doc else None, **kw)

    def answer(self, text, tenant="alpha", purpose="load", *, stream=False, max_tokens=8, k=3,
               template=None, seed="0", condition=None, **kw):
        return self.send("POST", "/v1/answer", tenant=tenant, kind="answer", purpose=purpose,
                         body=workload.answer_body(text, k, condition, template, max_tokens, seed, stream=stream),
                         extra={"stream":stream}, **kw)

    def admin(self, route, purpose, method="GET", body=None, **kw):
        return self.send(method, "/admin/v1/" + route, kind="admin", purpose=purpose, credential="operator", body=body, **kw)

    def usage(self, tenant="alpha", purpose="usage-final", **kw):
        start = self.started // 1_000_000_000 + self.wall_offset // 1_000_000_000 - 1
        return self.send("GET", f"/v1/usage?from={start}&to={start + 86400}", tenant=tenant, kind="usage", purpose=purpose, **kw)

    @staticmethod
    def parallel(call, values, workers=8):
        with ThreadPoolExecutor(max_workers=workers) as pool:
            return list(pool.map(call, values))

    @staticmethod
    @contextmanager
    def background(*calls):
        """Run each call in its own thread. It gets an event that is set when the block ends, which then waits for it."""
        stop = threading.Event()
        with ThreadPoolExecutor(max_workers=len(calls)) as pool:
            tasks = [pool.submit(call, stop) for call in calls]
            try:
                yield tasks
            finally:
                stop.set()

    @staticmethod
    def ok(reply, context, status=(200,201)):
        require(reply[0] in status, f"{context} returned status {reply[0]}: {reply[2][:250]!r}")
        return json.loads(reply[2])

    @staticmethod
    def body(reply):
        """The JSON object of a reply, or an empty one."""
        try:
            value = json.loads(reply[2])
        except ValueError:
            value = None
        return value if isinstance(value,dict) else {}

    def seed_corpus(self, sizes):
        docs = [self.doc(tenant, i) for tenant, count in sizes.items() for i in range(count)]
        results = self.parallel(self.put, docs)
        return docs, results

    def case(self, phase, **extra):
        """Freeze only file digests; bytes come directly from the recording collectors.

        An extra record of None could not be collected. Only the checks that need it lack evidence.
        """
        directory = self.cluster.path
        raw = dict(seed=self.seed, wall_offset_ns=self.wall_offset, credentials=self.cluster.credentials,
                   endpoints=self.cluster.endpoints)
        for key in ("exchanges", "ops"):
            raw[key] = ref(directory / f"{key}.jsonl", directory)
        for key, value in extra.items():
            if value is not None:
                raw[key] = ref(value, directory) if isinstance(value, type(directory)) else value
        return Case(Evidence(directory), f"{phase}:{self.seed}", raw)
