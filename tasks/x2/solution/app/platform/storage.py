"""Document commit and access to Quarry's evaluator-provided blob-v1 bucket."""
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPException
from collections import defaultdict
import json
import secrets
import time
import threading
from urllib.parse import quote, urlencode

from observability import BUCKETS, Telemetry
from quarry import call, compact, Error, internal, now_ms, shard_for, describe


class Bucket:
    def __init__(self, settings):
        self.address = settings["blobstore"]["endpoint"]
        self.prefix = "/" + settings["blobstore"]["bucket"]
        self.token = settings["credentials"]["blobstore"]

    def get(self, key):
        status, _, data = call(self.address,"GET",self.prefix + "/" + key,self.token)
        if status == 404:
            return None
        if status != 200:
            raise Error("UNAVAILABLE")
        return json.loads(data)

    def put(self, key, value, *, if_absent=False):
        headers = {"If-None-Match":"*"} if if_absent else {}
        status, _, _ = call(self.address,"PUT",self.prefix + "/" + key,self.token,compact(value),headers)
        if status == 412 and if_absent:
            return False
        if status != 200:
            raise Error("UNAVAILABLE")
        return True

    def list(self, prefix):
        after = ""
        while True:
            status, _, raw = call(self.address,"GET",self.prefix + "?" + urlencode({"prefix":prefix,"after":after,"limit":1000}),self.token)
            if status != 200:
                raise Error("UNAVAILABLE")
            value = json.loads(raw)
            for entry in value["objects"]:
                yield entry["key"]
            after = value["next"]
            if not after:
                break


def doc_key(tenant, collection, doc_id):
    return f"docs/{tenant}/{collection}/{doc_id}"


class Writer:
    def __init__(self, settings, bucket, telemetry):
        self.settings, self.bucket = settings, bucket
        self.token = settings["credentials"]["internal"]
        self.telemetry = telemetry
        self.freshness = [0] * (len(BUCKETS) + 1)
        self.locks = [threading.RLock() for _ in range(256)]
        self.usage = defaultdict(lambda:[0,0])
        self.counter_locks = defaultdict(threading.RLock)
        self.pool = ThreadPoolExecutor(max_workers=24)
        self.pending = defaultdict(dict)
        self.stale = set()
        self.pending_lock = threading.Lock()
        self.versions = {}
        self.serial = defaultdict(int)
        threading.Thread(target=self.catch_up, daemon=True).start()

    def catch_up(self):
        while True:
            threading.Event().wait(.25)
            with self.pending_lock:
                pending = [(host, key, work) for host, docs in self.pending.items() for key, work in docs.items()]
            hosts = {host for host, _, _ in pending}
            for host in hosts:
                try:
                    internal(host, "stats", self.token,
                             {"embedding_model": self.settings["config"]["embedding"]["model"]}, timeout=.15)
                except (OSError, Error, HTTPException, ValueError):
                    continue
                for target, key, work in pending:
                    if target != host:
                        continue
                    doc, trace, _ = work
                    try:
                        internal(host, "apply", self.token, {"doc":doc, "trace":trace}, timeout=.5)
                    except (OSError, Error, HTTPException, ValueError):
                        break
                    self.clear_pending(host, key, work)

    def clear_pending(self, host, key, work):
        with self.pending_lock:
            if self.pending[host].get(key) is work:
                del self.pending[host][key]
                if not self.pending[host]:
                    self.stale.discard(host)
                Telemetry.observe(self.freshness, max(0, now_ms() - work[2]) / 1000)

    def lag(self):
        with self.pending_lock:
            return {host: min(work[2] for work in docs.values()) for host, docs in self.pending.items()
                    if docs and (host in self.stale or any(now_ms() - work[2] >= 200 for work in docs.values()))}

    def current(self, tenant, collection, doc_id):
        return self.versions.get(doc_key(tenant, collection, doc_id))

    def recover(self):
        for key in self.bucket.list("docs/"):
            doc = self.bucket.get(key)
            if doc:
                self.versions[key] = (doc["version"], bool(doc.get("deleted")))
                # The latest write always survives as a live document or a tombstone.
                owner = doc["tenant"]
                self.serial[owner] = max(self.serial[owner], doc.get("serial", 0))
            if doc and not doc.get("deleted"):
                size = self.usage[doc["tenant"]]
                size[0] += 1
                size[1] += len(doc["text"].encode())

    def commit(self, request):
        began = time.time_ns()
        tenant, collection, doc_id = (request[k] for k in ("tenant","collection","doc_id"))
        key = doc_key(tenant,collection,doc_id)
        shards = self.settings["shards"]
        shard = shard_for(tenant,collection,doc_id,len(shards))
        with self.locks[hash(key)%len(self.locks)]:
            old = self.bucket.get(key)
            live = old is not None and not old.get("deleted")
            previous = int(old["version"]) if old else 0
            version = str(max(previous+1,now_ms()<<16))
            deadline = request.get("deadline")
            if deadline and now_ms() >= deadline:
                raise Error("DEADLINE_EXCEEDED")
            doc = dict(tenant=tenant,collection=collection,doc_id=doc_id,version=version)
            if request["action"]=="delete":
                if not live:
                    raise Error("DOCUMENT_NOT_FOUND")
                doc["deleted"] = True
                units = {}
                response = dict(collection=collection,doc_id=doc_id,deleted_version=old["version"])
                status = 200
            else:
                body = request["body"]
                doc.update(text=body["text"],labels=body.get("labels",{}))
                size = len(doc["text"].encode())
                n = len(describe(doc,self.settings["config"]["chunk"]))
                units = {"ingest_bytes":str(size),"embed_chunks":str(n)}
                status = 200 if live else 201
                response = dict(collection=collection,doc_id=doc_id,version=version,bytes=size,chunks=n,created=not live)
            count_change = int(not doc.get("deleted")) - int(live)
            size_change = len(doc.get("text","").encode()) - (len(old["text"].encode()) if live else 0)
            limit = self.settings["config"]["tenants"][tenant]["quota"]
            with self.counter_locks[tenant]:
                used = self.usage[tenant]
                if used[0]+count_change > limit["max_documents"] or used[1]+size_change > limit["max_bytes"]:
                    raise Error("QUOTA_EXCEEDED")
                if deadline and now_ms() >= deadline:
                    raise Error("DEADLINE_EXCEEDED")
                # A document HLC is not a tenant commit order. Allocate under the
                # same fence used to capture a view and persist it with the write.
                self.serial[tenant] += 1
                doc["serial"] = self.serial[tenant]
                self.bucket.put(key,doc)
                self.versions[key] = (version, bool(doc.get("deleted")))
                used[0] += count_change
                used[1] += size_change
            trace = request.get("trace")
            if trace:
                trace = {**trace, "commit":secrets.token_hex(8)}
                self.telemetry.span("quarry.ingest.commit", trace, began,
                                    {"quarry.collection":collection, "quarry.doc_id":doc_id, "quarry.doc_version":version},
                                    ident=trace["commit"])
                if units:
                    self.telemetry.span("quarry.embed", trace, began,
                                        {"quarry.embedding_model":self.settings["config"]["embedding"]["model"],
                                         "quarry.texts":n})
            work = (doc, trace, now_ms())
            with self.pending_lock:
                for host in shards[shard]:
                    self.pending[host][key] = work
            pending = [(host, self.pool.submit(internal, host, "apply", self.token, {"doc":doc, "trace":trace}, .20))
                       for host in shards[shard]]
            for host, future in pending:
                try:
                    future.result()
                except (OSError, Error, HTTPException, ValueError):
                    with self.pending_lock:
                        if self.pending[host].get(key) is work:
                            self.stale.add(host)
                    continue
                self.clear_pending(host, key, work)
            return dict(status=status,body=response,version=version,units=units)
