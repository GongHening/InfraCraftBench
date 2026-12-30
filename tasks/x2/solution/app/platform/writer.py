# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Commits ingests, overwrites and deletes, each together with its receipt."""
from collections import deque
from queue import Empty
import secrets
import threading
import time

from quarry import describe, Error, now_ms, TRANSPORT
from storage import InDoubt


class Writer:
    """The writes of one term as leading coordinator.

    A log record holds the new document version and the receipt of the write, so a crash leaves both or neither. An
    append that the store has not answered stays in doubt: it is repeated until the outcome is known, before anything
    else is appended to that log, and the write is reported as indefinite in the meantime.
    """

    BUDGET = 5      # seconds that one write may take

    def __init__(self, settings, state, journal, telemetry, publish, deposed):
        self.config, self.state, self.journal, self.telemetry = settings["config"], state, journal, telemetry
        self.publish, self.deposed = publish, deposed
        self.reserved = {tenant: [0, 0] for tenant in state.tenants}    # documents and bytes of unfinished writes
        self.emptying = deque()                                         # replaced records that still have bytes
        self.closed = False
        threading.Thread(target=self.empty_replaced, daemon=True).start()

    def close(self):
        self.closed = True

    def commit(self, req, fingerprint):
        """Commit a write and return its receipt, or that of an earlier attempt that turns out to be committed."""
        began, size, chunks = time.time_ns(), None, None
        if req["action"] == "ingest":
            text = req["body"]["text"]
            size = len(text.encode())
            # Chunk boundaries do not depend on the version, so any version gives their number.
            chunks = len(describe({"text": text, "doc_id": req["doc_id"], "version": 0}, self.config["chunk"]))
        remaining = (req["deadline"] - now_ms()) / 1000 if req["deadline"] else self.BUDGET
        until = time.monotonic() + max(0, min(remaining, self.BUDGET))
        partition = self.state.partition(req["tenant"], req["collection"], req["doc_id"])
        if not partition.writing.acquire(timeout=max(0, until - time.monotonic())):
            raise Error("UNAVAILABLE")
        try:
            if partition.doubt:
                self.settle(partition, until, req)
            receipt = self.state.receipt(req["tenant"], req["key"], req["attempt"])
            if receipt:
                if receipt["fingerprint"] != fingerprint:
                    raise Error("IDEMPOTENCY_CONFLICT")
                return receipt
            record, growth = self.plan(req, fingerprint, partition, size, chunks, began)
            self.append(partition, record, growth, until)
            return record["receipt"]
        finally:
            partition.writing.release()

    def settle(self, partition, until, req):
        """Repeat the append in doubt. While its outcome stays unknown, a request behind it has no effect."""
        receipt = partition.doubt[0]["receipt"]
        same = (self.state.identity(req["tenant"], req["key"], req["attempt"]) ==
                self.state.identity(receipt["tenant"], receipt["idempotency_key"], receipt["id"]))
        try:
            self.append(partition, *partition.doubt, until)
        except Error as error:
            raise Error(error.code, error.definite or not same) from None

    def settle_all(self):
        """Repeat the appends in doubt that no further write has settled."""
        for partition in self.state.partitions.values():
            if partition.doubt and partition.writing.acquire(blocking=False):
                try:
                    if partition.doubt:
                        self.append(partition, *partition.doubt, time.monotonic() + 1)
                except Error:
                    pass
                finally:
                    partition.writing.release()

    def superseded(self):
        """Whether another coordinator has taken over. It begins with taking the next serial of every log."""
        partition = next(iter(self.state.partitions.values()))
        if not partition.writing.acquire(blocking=False):
            return False        # the write under way finds out by itself
        try:
            return not partition.doubt and partition.log.reaches_beyond(partition.head)
        except (Error, *TRANSPORT):
            return False
        finally:
            partition.writing.release()

    def plan(self, req, fingerprint, partition, size, chunks, began):
        """The record of a write, and the share of the quota that it takes until it is committed."""
        tenant, collection, doc_id = req["tenant"], req["collection"], req["doc_id"]
        old = partition.documents.get((collection, doc_id))
        live = old is not None and old.bytes is not None
        version = str(max(now_ms() << 16, int(old.version) + 1 if old else 0))
        record = dict(serial=partition.head + 1, tenant=tenant, shard=partition.shard, collection=collection,
                      doc_id=doc_id, version=version, trace=dict(req["trace"], span=secrets.token_hex(8), began=began))
        body, units, growth = dict(collection=collection, doc_id=doc_id), {}, (0, 0)
        if req["action"] == "ingest":
            growth = int(not live), max(0, size - (old.bytes if live else 0))
            self.reserve(tenant, growth)
            record.update(text=req["body"]["text"], labels=req["body"].get("labels", {}), bytes=size)
            body.update(version=version, bytes=size, chunks=chunks, created=not live)
            units = {"ingest_bytes": str(size), "embed_chunks": str(chunks)}
        elif live:
            body["deleted_version"] = old.version
        else:
            raise Error("DOCUMENT_NOT_FOUND")
        response = dict(status=201 if body.get("created") else 200, body=body, version=version)
        record["receipt"] = dict(id=req["attempt"], tenant=tenant, op=req["action"], idempotency_key=req["key"],
                                 request_id=req["request_id"], fingerprint=fingerprint, at=now_ms(), units=units,
                                 response=response)
        return record, growth

    def reserve(self, tenant, growth):
        quota = self.config["tenants"][tenant]["quota"]
        limits = quota["max_documents"], quota["max_bytes"]
        with self.state.changed:
            for more, used, reserved, limit in zip(growth, self.state.usage[tenant], self.reserved[tenant], limits):
                if more and used + reserved + more > limit:
                    raise Error("QUOTA_EXCEEDED")
            self.release(tenant, (-growth[0], -growth[1]))

    def release(self, tenant, growth):
        for unit, amount in enumerate(growth):
            self.reserved[tenant][unit] -= amount

    def append(self, partition, record, growth, until):
        """Commit a record and make it visible."""
        repeated, partition.doubt = partition.doubt is not None, (record, growth)
        try:
            stored = partition.log.append(record["serial"], record, until, doubtful=repeated)
        except InDoubt:
            raise Error("UNAVAILABLE", False) from None
        except Error:
            partition.doubt = None
            with self.state.changed:
                self.release(record["tenant"], growth)
            raise
        partition.doubt = None
        if not stored:
            self.deposed()
            # The serial can hold this very record, which a later coordinator has replaced and emptied already.
            raise Error("NOT_LEADER", False)
        with self.state.changed:
            self.state.install(record)
            self.release(record["tenant"], growth)
        self.publish(record)
        self.telemetry.span("quarry.ingest.commit", record["trace"], record["trace"]["began"],
                            {"quarry.collection": record["collection"], "quarry.doc_id": record["doc_id"],
                             "quarry.doc_version": record["version"]}, ident=record["trace"]["span"])

    def pending_purges(self):
        return self.state.replaced.qsize() + len(self.emptying)

    def empty_replaced(self):
        """Remove the text of replaced versions from the bucket, after their receipts have moved to the journal."""
        replaced, waiting = self.state.replaced, self.emptying
        while not self.closed:
            try:
                waiting.append(replaced.get(timeout=.5))
                while len(waiting) < 64:
                    waiting.append(replaced.get_nowait())
            except Empty:
                pass
            for _, entry in waiting:
                self.journal.append(entry.receipt)
            while waiting and not self.closed:
                log, entry = waiting[0]
                try:
                    self.journal.wait()
                    log.empty(entry.serial)
                    waiting.popleft()
                except (Error, *TRANSPORT):
                    time.sleep(.2)
        for item in waiting:
            replaced.put(item)      # for a later term of this process
