# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""What the coordinator knows about documents, operations, charges and views. All of it is derived from the bucket."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from queue import SimpleQueue
import threading
from typing import NamedTuple, Optional

from quarry import now_ms, shard_for
from storage import Log, serving

UNITS = ("ingest_bytes", "embed_chunks", "embed_queries", "retrieve_requests", "answer_requests", "prompt_tokens",
         "completion_tokens")


class Entry(NamedTuple):
    """The last record of a document."""
    serial: int
    version: str
    bytes: Optional[int]        # of the text, None after a delete
    receipt: dict


class Partition:
    """One tenant's documents on one shard, and the end of their commit log."""

    def __init__(self, bucket, tenant, shard):
        self.shard, self.log = shard, Log(bucket, tenant, shard)
        self.head = 0                       # the last serial in use
        self.documents = {}                 # (collection, doc_id) -> Entry
        self.writing = threading.Lock()     # held while a write is committed
        self.doubt = None                   # (record, growth) of an append that the store has not confirmed


class State:
    """`changed` guards the state and is never held during a request to another process."""

    def __init__(self, settings, bucket):
        config = settings["config"]
        self.bucket, self.tenants, self.shards = bucket, tuple(config["tenants"]), config["index"]["shards"]
        self.retention = 1000 * config["idempotency"]["retention_s"]
        self.changed = threading.Condition()
        self.partitions = {(tenant, shard): Partition(bucket, tenant, shard)
                           for tenant in self.tenants for shard in range(self.shards)}
        self.usage = {tenant: [0, 0] for tenant in self.tenants}        # live documents and their bytes
        self.newest = dict.fromkeys(self.tenants, 0)                    # the highest document version
        self.receipts = {}                                              # identity() -> receipt within its retention
        self.ledger = {tenant: {} for tenant in self.tenants}           # receipt ID -> receipt of a charged operation
        self.views = {tenant: {} for tenant in self.tenants}            # token -> view
        self.replaced = SimpleQueue()                                   # (log, Entry) whose object can be emptied
        self.operations = {}                                            # rebuilds and compactions by ID
        self.active = "g1", config["embedding"]["model"]                # serving generation and its model
        self.switches = 0                                               # of the serving generation so far
        self.older = {}                                                 # model -> time until which views may need it
        self.segments = {}                                              # journal object -> etag when it was read
        self.logs, self.objects = ThreadPoolExecutor(max_workers=4), ThreadPoolExecutor(max_workers=6)

    def refresh(self, *, seal=False):
        """Read what the bucket has gained. With `seal`, also take the next serial of every log: whoever committed
        there until now cannot commit any more. The logs come first, because receipts move from them to the journal."""
        list(self.logs.map(lambda partition: self.extend(partition, seal), self.partitions.values()))
        self.read_journals()
        for key, _, _ in self.bucket.list("operations/"):
            row = self.bucket.get(key)
            self.operations[row["operation_id"]] = row
        switch = serving(self.bucket)
        if switch:
            self.serve(switch)

    def read_journals(self):
        changed = {key: etag for key, etag, _ in self.bucket.list("journal/") if self.segments.get(key) != etag}
        for (key, etag), receipts in zip(changed.items(), self.objects.map(self.bucket.get, changed)):
            for receipt in receipts:
                self.remember(receipt)
            self.segments[key] = etag

    def extend(self, partition, seal):
        while True:
            records, position = partition.log.read(partition.head, self.objects)
            for record in records:
                self.install(record)
            sealed = seal and partition.log.seal(position + 1)
            with self.changed:
                partition.head = max(partition.head, position + sealed)
            if sealed:
                partition.doubt = None      # that write is in the log by now, or it can never get there
            if sealed or not seal:
                return

    def partition(self, tenant, collection, doc_id):
        return self.partitions[tenant, shard_for(tenant, collection, doc_id, self.shards)]

    def heads(self, tenant):
        """How far the tenant's logs reach on every shard, at one instant."""
        with self.changed:
            return [self.partitions[tenant, shard].head for shard in range(self.shards)]

    def reached(self, tenant, positions, patience):
        """Wait until every record that a search result reflects is known here to be committed."""
        with self.changed:
            return self.changed.wait_for(
                lambda: all(head >= position for head, position in zip(self.heads(tenant), positions)), patience)

    def serve(self, switch):
        """Take over the generation that serves according to the bucket."""
        with self.changed:
            self.active, self.older = (switch["generation"], switch["model"]), switch["older"]
            self.switches = switch["number"]

    def models(self):
        """The models that every replica holds: the serving one, those of running rebuilds and those of views."""
        now = now_ms()
        with self.changed:
            return [*dict.fromkeys([self.active[1],
                                    *(row["embedding_model"] for row in self.operations.values()
                                      if row["state"] == "RUNNING"),
                                    *(model for model, until in self.older.items() if until > now)])]

    def busy(self):
        """Whether a rebuild or a compaction is running."""
        with self.changed:
            return any(row["state"] == "RUNNING" for row in self.operations.values())

    def install(self, record):
        """Apply a committed record."""
        tenant, partition = record["tenant"], self.partitions[record["tenant"], record["shard"]]
        with self.changed:
            if record["serial"] <= partition.head:
                return
            identity = record["collection"], record["doc_id"]
            old = partition.documents.get(identity)
            new = partition.documents[identity] = Entry(record["serial"], record["version"], record.get("bytes"),
                                                        record["receipt"])
            for entry, sign in ((old, -1), (new, 1)):
                if entry and entry.bytes is not None:
                    self.usage[tenant][0] += sign
                    self.usage[tenant][1] += sign * entry.bytes
            if old:
                self.replaced.put((partition.log, old))
            self.newest[tenant] = max(self.newest[tenant], int(record["version"]))
            self.remember(record["receipt"])
            partition.head = record["serial"]
            self.changed.notify_all()

    def document(self, tenant, collection, doc_id):
        """The entry of a live document and the log that holds it, or None."""
        partition = self.partition(tenant, collection, doc_id)
        with self.changed:
            entry = partition.documents.get((collection, doc_id))
        return (entry, partition.log) if entry and entry.bytes is not None else None

    @staticmethod
    def identity(tenant, key, number):
        """What the attempts of one operation share: the client's key, or else the ID the gateway gave the request."""
        return (tenant, "key", key) if key else (tenant, "id", number)

    def receipt(self, tenant, key, number):
        with self.changed:
            receipt = self.receipts.get(self.identity(tenant, key, number))
        return receipt if receipt and now_ms() < receipt["at"] + self.retention else None

    def remember(self, receipt):
        """Keep a completed operation. Of two executions under one key, the one that is recorded first counts."""
        identity = self.identity(receipt["tenant"], receipt["idempotency_key"], receipt["id"])
        with self.changed:
            known = self.receipts.get(identity)
            if known and abs(receipt["at"] - known["at"]) < self.retention:
                return False
            if not known or known["at"] < receipt["at"]:
                self.receipts[identity] = receipt
            if receipt["units"]:
                self.ledger[receipt["tenant"]][receipt["id"]] = receipt
            view = receipt.get("view")
            if view and view["until"] > now_ms():
                self.views[receipt["tenant"]][view["token"]] = view
            return True

    def active_views(self, tenant):
        """The tenant's views that have not expired, by token."""
        now = now_ms()
        with self.changed:
            views = self.views[tenant] = {token: view for token, view in self.views[tenant].items()
                                          if view["until"] > now}
            return views

    def expire(self):
        """Forget the keys and stored responses whose retention has ended. The charges stay."""
        limit = now_ms() - self.retention
        with self.changed:
            for identity in [i for i, receipt in self.receipts.items() if receipt["at"] < limit]:
                self.receipts.pop(identity).pop("response", None)

    def usage_between(self, tenant, start, end):
        """The charges of a tenant in the Unix seconds [start, end)."""
        with self.changed:
            receipts = list(self.ledger[tenant].values())
        totals = Counter(dict.fromkeys(UNITS, 0))
        for receipt in receipts:
            if start <= receipt["at"] // 1000 < end:
                totals.update({unit: int(count) for unit, count in receipt["units"].items()})
        return totals

    def charged(self):
        """The rows of the ledger export."""
        with self.changed:
            return [{name: receipt[name] for name in ("tenant", "op", "idempotency_key", "request_id", "units")}
                    for rows in self.ledger.values() for receipt in rows.values()]
