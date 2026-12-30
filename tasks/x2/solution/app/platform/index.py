# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The replica of one shard: an exact, filtered nearest-neighbor index that follows the commit logs."""
import base64
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
import threading
import time
import uuid

import hng
from observability import context, linked
from quarry import compact, describe, Error, matches, now_ms, TRANSPORT
from storage import Log, serving

VECTOR = 2 * hng.DIM    # bytes of one embedding


class Document:
    """A live document version and its chunks, as they appear in results."""

    def __init__(self, record, chunking):
        self.identity = collection, doc_id = record["collection"], record["doc_id"]
        self.serial, self.labels = record["serial"], record["labels"]
        raw = record["text"].encode()
        self.chunks = [dict(chunk, collection=collection, doc_id=doc_id, doc_version=record["version"],
                            text=raw[chunk["start"]:chunk["end"]].decode()) for chunk in describe(record, chunking)]


class Vectors:
    """The embeddings of chunks under one model, without gaps: a scan reads nothing but live chunks."""

    def __init__(self):
        self.matrix = bytearray()
        self.chunks = []        # slot -> (document identity, chunk)
        self.slots = {}         # document identity -> slots of its chunks

    def add(self, document, embeddings):
        slots = self.slots[document.identity] = set()
        for chunk, embedding in zip(document.chunks, embeddings):
            slots.add(len(self.chunks))
            self.chunks.append((document.identity, chunk))
            self.matrix += embedding

    def remove(self, identity):
        for slot in sorted(self.slots.pop(identity, ()), reverse=True):
            last = len(self.chunks) - 1
            if slot != last:
                # The last chunk fills the gap. It belongs to another document, whose slots change with it.
                moved = self.chunks[slot] = self.chunks[last]
                self.slots[moved[0]].remove(last)
                self.slots[moved[0]].add(slot)
                self.matrix[slot * VECTOR:(slot + 1) * VECTOR] = self.matrix[last * VECTOR:]
            self.chunks.pop()
            del self.matrix[last * VECTOR:]


class TenantIndex:
    """One tenant's documents on this shard, as of a position in the commit log."""

    CACHED = 384

    def __init__(self, library, chunking, span):
        self.library, self.chunking, self.span = library, chunking, span
        self.applying = threading.Lock()        # records are applied one at a time
        self.changed = threading.Condition()    # guards everything below
        self.position = 0                       # every record up to this serial has been applied
        self.newest = 0                         # the last record that a search can see; ahead during a catch-up
        self.documents = {}                     # identity -> live Document
        self.models = {}                        # model -> Vectors of all live documents
        self.building = {}                      # model -> Vectors that do not cover all of them yet
        self.cache = OrderedDict()

    def embed(self, model, document):
        return [hng.encode_vector(self.library.embed(model, chunk["text"].encode())) for chunk in document.chunks]

    def push(self, record):
        """Apply a record that the coordinator sent. Returns False when that is not possible yet, because records
        before it are missing or a catch-up is running."""
        if not self.applying.acquire(timeout=.1):
            return False
        try:
            if record["serial"] == self.position + 1:
                self.replace(record)
                self.move(record["serial"])
            return record["serial"] <= self.position
        finally:
            self.applying.release()

    def catch_up(self, records, position, *, traced=True):
        """Apply what a listing of the log had behind an earlier position.

        The listing leaves out replaced records, so the index matches the log again only after the last one."""
        with self.applying:
            for record in records:
                if record["serial"] > self.position:
                    self.replace(record, traced=traced)
            self.move(max(position, self.position))

    def replace(self, record, *, traced=True):
        """Put a record's document version in the place of the previous one, under every model at once."""
        trace, began = context(None), time.time_ns()
        identity = record["collection"], record["doc_id"]
        document = Document(record, self.chunking) if "text" in record else None
        with self.changed:
            models = (*self.models, *self.building) if document else ()
        embeddings = {}
        for model in models:
            step = time.time_ns()
            embeddings[model] = self.embed(model, document)
            if traced:
                self.span("quarry.embed", trace, step,
                          {"quarry.embedding_model": model, "quarry.texts": len(document.chunks)})
        with self.changed:
            for model, vectors in (*self.models.items(), *self.building.items()):
                vectors.remove(identity)
                if document:
                    # A model can have been added since the embeddings were computed.
                    vectors.add(document, embeddings.get(model) or self.embed(model, document))
            if document:
                self.documents[identity] = document
            else:
                self.documents.pop(identity, None)
            self.newest = record["serial"]
            self.cache.clear()
        if traced:
            self.span("quarry.index.apply", trace, began, {"quarry.doc_version": record["version"]},
                      ident=trace["root"], parent="", links=[linked(record["trace"], record["trace"]["span"])])

    def move(self, position):
        with self.changed:
            self.position = position
            self.newest = max(position, self.newest)
            self.changed.notify_all()

    def reached(self, position, patience=0):
        if self.position >= position or not patience:
            return self.position >= position
        with self.changed:
            return self.changed.wait_for(lambda: self.position >= position, patience)

    def build(self, model):
        """Embed all documents under another model while searches and updates go on. It serves once it is complete."""
        with self.changed:
            if model in self.models:
                return
            vectors = self.building[model] = Vectors()
            pending = list(self.documents.values())
        for document in pending:
            embeddings = self.embed(model, document)
            with self.changed:
                # A version that has replaced this one meanwhile was added by replace().
                if self.documents.get(document.identity) is document and document.identity not in vectors.slots:
                    vectors.add(document, embeddings)
        with self.changed:
            if self.building.get(model) is vectors:
                self.models[model] = self.building.pop(model)

    def keep(self, models):
        """Drop the vectors of all other models."""
        with self.changed:
            for table in (self.models, self.building):
                for model in table.keys() - set(models):
                    del table[model]

    def compact(self):
        """Copy the vectors into memory of their exact size."""
        with self.changed:
            for vectors in self.models.values():
                vectors.matrix, vectors.chunks = bytearray(vectors.matrix), list(vectors.chunks)

    def search(self, model, query, k, condition, cut=None):
        """The k best chunks, and the newest record they reflect. With a cut, only versions committed up to it count."""
        key = model, query, k, compact(condition), cut
        with self.changed:
            if key in self.cache:
                self.cache.move_to_end(key)
                return self.cache[key], self.newest
            vectors = self.models.get(model)
            if vectors is None:
                raise Error("UNAVAILABLE")
            if condition or cut is not None:
                # Filter first: the best chunks of the whole index may contain fewer than k matches.
                slots = [slot for identity, document in self.documents.items()
                         if (cut is None or document.serial <= cut) and matches(*identity, document.labels, condition)
                         for slot in vectors.slots[identity]]
                matrix = bytearray().join(vectors.matrix[slot * VECTOR:(slot + 1) * VECTOR] for slot in slots)
            else:
                slots, matrix = range(len(vectors.chunks)), vectors.matrix
            found = [(score, vectors.chunks[slots[row]][1]) for row, score in self.best(query, matrix, len(slots), k)]
            found.sort(key=lambda item: (-item[0], item[1]["collection"], item[1]["chunk_id"]))
            results = self.cache[key] = [dict(chunk, score=str(score)) for score, chunk in found[:k]]
            if len(self.cache) > self.CACHED:
                self.cache.popitem(last=False)
            return results, self.newest

    def best(self, query, matrix, count, k):
        """The k best rows and every row that ties with the last of them, since names break ties."""
        vector = hng.decode_vector(query)
        window = min(count, max(2 * k, 32))
        while True:
            found = self.library.topk(vector, matrix, count, window)
            if window == count or found[k - 1][1] > found[-1][1]:
                return found
            window = min(count, 2 * window)


class Shard:
    """The indexes of all tenants on one shard.

    A replica's state follows from the commit logs alone. The coordinator sends it new records and tells it how far
    the logs reach, but the replica reads what it is missing itself, and it refuses a search beyond its position. So
    it makes no difference which records were sent while it was isolated, restarting or not reachable yet.
    """

    PATIENCE = .4       # seconds that a search waits for its position

    def __init__(self, settings, bucket, library, telemetry, number, pod):
        def span(name, trace, start, attributes, **options):
            telemetry.span(name, trace, start, {"quarry.shard": number, "quarry.pod": pod, **attributes}, **options)

        config = settings["config"]
        self.bucket, self.number, self.pod, self.instance = bucket, number, pod, uuid.uuid4().hex
        self.actions = {"sync": self.sync, "search": self.search, "compact": self.compact}
        self.loaded = False
        self.initial_model = config["embedding"]["model"]
        self.tenants = {tenant: TenantIndex(library, config["chunk"], span) for tenant in config["tenants"]}
        self.logs = {tenant: Log(bucket, tenant, number) for tenant in self.tenants}
        self.pool = ThreadPoolExecutor(max_workers=4)
        self.wanted = threading.Condition()     # guards the next two
        self.positions = dict.fromkeys(self.tenants, 0)
        self.models = ()

    def start(self):
        """Index the logs, then keep up with them."""
        switch = serving(self.bucket) or {"model": self.initial_model, "older": {}}
        self.models = switch["model"], *(model for model, until in switch["older"].items() if until > now_ms())
        for tenant, index in self.tenants.items():
            if not index.position:
                # An index that a failed start has filled before gets a model that it lacks from build().
                index.models = {model: Vectors() for model in self.models}
            index.catch_up(*self.logs[tenant].read(index.position, self.pool), traced=False)
        for work in (self.follow, self.build):
            threading.Thread(target=work, daemon=True).start()
        self.loaded = True

    def ready(self):
        return self.loaded

    def stop(self, drain):
        drain(1)

    def want(self, tenant, position):
        """Make the replica get to a position."""
        if not self.tenants[tenant].reached(position):
            with self.wanted:
                self.positions[tenant] = max(position, self.positions[tenant])
                self.wanted.notify_all()

    def behind(self):
        return [tenant for tenant, position in self.positions.items() if not self.tenants[tenant].reached(position)]

    def follow(self):
        while True:
            with self.wanted:
                tenant = self.wanted.wait_for(self.behind)[0]
                position = self.positions[tenant]
            index = self.tenants[tenant]
            # The record is usually on its way from the coordinator. Reading the log takes longer.
            if index.reached(position, .03):
                continue
            try:
                index.catch_up(*self.logs[tenant].read(index.position, self.pool))
            except (Error, *TRANSPORT):
                time.sleep(.1)

    def unbuilt(self):
        return [(index, model) for index in self.tenants.values() for model in self.models if model not in index.models]

    def build(self):
        while True:
            with self.wanted:
                index, model = self.wanted.wait_for(self.unbuilt)[0]
            index.build(model)

    def sync(self, request):
        """Take over records, positions to reach and the models to hold, and report the state of the replica."""
        self.check(request)
        for record in request["records"]:
            if not self.tenants[record["tenant"]].push(record):
                self.want(record["tenant"], record["serial"])
        with self.wanted:
            self.models = tuple(request["models"])
            self.wanted.notify_all()
        for index in self.tenants.values():
            index.keep(self.models)
        positions = request["positions"]
        for tenant, position in positions.items():
            self.want(tenant, position)
        deadline = time.monotonic() + .15
        for tenant, position in positions.items():
            self.tenants[tenant].reached(position, max(0, deadline - time.monotonic()))
        return {"instance": self.instance, "pod": self.pod, "models": self.live_chunks(),
                "positions": {tenant: index.position for tenant, index in self.tenants.items()}}

    def live_chunks(self):
        """The number of vectors under each model that all tenants have."""
        counts = {}
        for model in self.models:
            tables = [index.models.get(model) for index in self.tenants.values()]
            if None not in tables:
                counts[model] = sum(len(vectors.chunks) for vectors in tables)
        return counts

    def search(self, request):
        self.check(request)
        index, position = self.tenants[request["tenant"]], request["position"]
        self.want(request["tenant"], position)
        if not index.reached(position, self.PATIENCE):
            raise Error("BEHIND")
        results, newest = index.search(request["model"], base64.b64decode(request["vector"]), request["k"],
                                       request["filter"], request.get("cut"))
        return {"results": results, "position": newest}

    def check(self, request):
        """Refuse what comes too early, or is meant for another shard: an address can change hands."""
        if not self.loaded or request["shard"] != self.number:
            raise Error("UNAVAILABLE")

    def compact(self, request):
        self.check(request)
        for index in self.tenants.values():
            index.compact()
        return {}
