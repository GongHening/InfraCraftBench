"""Per-tenant, filtered exact nearest-neighbor indexes with fenced document updates."""
from collections import defaultdict, OrderedDict
import struct
import threading

from quarry import compact, describe, Error, matches


class TenantIndex:
    def __init__(self, hng, model, config):
        self.hng, self.model, self.chunk = hng, model, config
        self.vectors = bytearray()
        self.rows = []
        self.locations = defaultdict(set)
        self.versions = {}
        self.cache = OrderedDict()
        self.lock = threading.RLock()

    def apply(self, doc):
        identity = (doc["collection"],doc["doc_id"])
        clock = int(doc["version"])
        with self.lock:
            if self.versions.get(identity,-1) >= clock:
                return
        added = []
        if not doc.get("deleted"):
            raw = doc["text"].encode()
            for chunk in describe(doc, self.chunk):
                data = raw[chunk["start"]:chunk["end"]]
                vector = struct.pack("<128h",*self.hng.embed(self.model,data))
                row = dict(collection=doc["collection"],doc_id=doc["doc_id"],doc_version=doc["version"],
                           labels=doc["labels"],serial=doc.get("serial", 0),text=data.decode(),**chunk)
                added.append((row,vector))
        with self.lock:
            if self.versions.get(identity,-1) >= clock:
                return
            while self.locations.get(identity):
                index = self.locations[identity].pop()
                last = len(self.rows)-1
                if index != last:
                    moved = self.rows[last]
                    owner = self.locations[(moved["collection"],moved["doc_id"])]
                    owner.remove(last)
                    owner.add(index)
                    self.rows[index] = moved
                    self.vectors[index*256:(index+1)*256] = self.vectors[last*256:]
                self.rows.pop()
                del self.vectors[last*256:]
            for row, vector in added:
                self.locations[identity].add(len(self.rows))
                self.rows.append(row)
                self.vectors.extend(vector)
            self.versions[identity] = clock
            self.cache.clear()

    def search(self, query, k, filters, cut=None):
        key = (query, k, compact(filters), cut)
        with self.lock:
            if key in self.cache:
                self.cache.move_to_end(key)
                return self.cache[key]
            vector = self.hng.embed(self.model, query.encode())
            if cut is not None:
                # apply() has already removed superseded versions from every model.
                # Select the surviving cohort before top-k, including unseen tails.
                pool = [i for i,r in enumerate(self.rows) if r["serial"] <= cut and
                        matches(r["collection"], r["doc_id"], r["labels"], filters)]
                matrix = bytearray().join(self.vectors[i*256:(i+1)*256] for i in pool)
            elif set(filters) == {"doc_id_prefix"} and ("~" not in filters["doc_id_prefix"]):
                prefix = filters["doc_id_prefix"]
                pool = [i for (_, doc), indexes in self.locations.items() if doc.startswith(prefix) for i in indexes]
                matrix = bytearray().join(self.vectors[i*256:(i+1)*256] for i in pool)
            elif filters:
                pool = [i for i,r in enumerate(self.rows) if matches(r["collection"],r["doc_id"],r["labels"],filters)]
                matrix = bytearray().join(self.vectors[i*256:(i+1)*256] for i in pool)
            else:
                pool, matrix = range(len(self.rows)), self.vectors
            n = len(pool)
            window = min(n,max(2*k,32))
            while window:
                candidates = self.hng.topk(vector,matrix,n,window)
                if window >= n or candidates[k-1][1] > candidates[-1][1]:
                    break
                window = min(n,2*window)
            else:
                return []
            rows = []
            for loc,score in candidates:
                row = self.rows[pool[loc]]
                rows.append(dict(score=str(score),**{key:v for key,v in row.items() if key not in ("labels","serial")}))
            rows.sort(key=lambda r:(-int(r["score"]),r["collection"],r["chunk_id"]))
            self.cache[key] = rows[:k]
            if len(self.cache) > 384:
                self.cache.popitem(last=False)
            return self.cache[key]

    def compact(self):
        with self.lock:
            self.vectors = bytearray(self.vectors)
            self.rows = list(self.rows)
            self.locations = defaultdict(set, {k: v for k, v in self.locations.items() if v})


class Shard:
    def __init__(self, settings, hng):
        self.hng = hng
        self.model = settings["config"]["embedding"]["model"]
        self.chunk = settings["config"]["chunk"]
        self.models = {self.model: self.new_index(self.model)}
        self.documents = {}
        self.lock = threading.RLock()
        self.rebuild_lock = threading.Lock()

    def new_index(self, model):
        return defaultdict(lambda: TenantIndex(self.hng, model, self.chunk))

    def apply(self, doc):
        identity = (doc["tenant"], doc["collection"], doc["doc_id"])
        with self.lock:
            previous = self.documents.get(identity)
            if previous and int(previous["version"]) >= int(doc["version"]):
                return {}
            self.documents[identity] = doc
            indexes = [index[doc["tenant"]] for index in self.models.values()]
            for index in indexes:
                index.apply(doc)
        return {}

    def reindex(self, request):
        model = request["embedding_model"]
        with self.rebuild_lock:
            with self.lock:
                if model in self.models:
                    return {}
                target = self.models[model] = self.new_index(model)
                snapshot = [(target[doc["tenant"]], doc) for doc in self.documents.values()]
            try:
                for index, doc in snapshot:
                    index.apply(doc)
            except Exception:
                with self.lock:
                    del self.models[model]
                raise
        return {}

    def compact(self, request):
        with self.lock:
            indexes = [index for catalog in self.models.values() for index in catalog.values()]
        for index in indexes:
            index.compact()
        return {}

    def stats(self, request):
        with self.lock:
            catalog = self.models.get(request["embedding_model"])
            if catalog is None:
                raise Error("UNAVAILABLE")
            return {"live": sum(len(index.rows) for index in catalog.values())}

    def search(self, query):
        with self.lock:
            model = query["embedding_model"]
            if model not in self.models:
                raise Error("UNAVAILABLE")
            index = self.models[model][query["tenant"]]
        rows = index.search(query["query"], query["k"], query.get("filter",{}), query.get("cut"))
        return {"results": rows}
