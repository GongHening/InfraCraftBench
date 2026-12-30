"""Stop the ingest instance between two of its BlobStore writes, or lose the reply to one (REQ-X2-API-004)."""
from collections import Counter
import threading
import time
import uuid

from common import decimal, require

from isolation import check_documents, retrieve_documents
from load import check_ledger, ingest_units
from stateful import status


KINDS = ("create", "overwrite", "delete")
# The kind that is sent first, and the number of writes that the store carries out before the instance dies.
CUTS = ((0, 1), (1, 1), (2, 1), (0, 2), (1, 3))
FIRST = 450000


class Operation:
    """One keyed write whose first attempt is disturbed, and what the platform says about it afterwards."""

    def __init__(self, work, kind, index):
        self.work, self.kind = work, kind
        self.old = None if kind == "create" else work.doc("alpha", index)
        self.new = None if kind == "delete" else work.doc("alpha", index, int(kind == "overwrite"))
        self.doc = self.new or self.old
        self.name = f"{kind} of {self.doc.doc_id}"
        self.key, self.rid = f"disturbed-{index}", str(uuid.uuid4())
        self.initial = self.first = self.found = None

    def prepare(self):
        if self.old:
            self.initial = self.work.put(self.old, "commit:old", retries=3)

    def send(self, purpose, **options):
        call = self.work.put if self.new else self.work.remove
        return call(self.doc, purpose, key=self.key, rid=self.rid, **options)

    def attempt(self):
        deadline = time.time_ns() // 1_000_000 + 6000
        self.first = self.send("commit:first", gateway=0, headers={"X-Quarry-Deadline-Ms":str(deadline)})

    def follow(self):
        self.before = self.work.read(self.doc, "commit:before", gateway=1, retries=3)
        self.repeat = self.send("commit:repeat", gateway=1, retries=3)
        self.after = self.work.read(self.doc, "commit:after", gateway=0, retries=3)
        self.replay = self.send("commit:replay", gateway=0, retries=3)


def read_state(op, reply, when):
    """The version, text and labels that a GET showed, or None for an absent document."""
    if status(reply, 404, "DOCUMENT_NOT_FOUND"):
        return None
    body = op.work.ok(reply, f"{op.name}: GET {when}", (200,))
    return body["version"], body["text"], body["labels"]


def is_repeat(reply, original):
    return (reply[0], reply[2]) == (original[0], original[2]) and reply[1].get("idempotent-replay") == "true"


def check_outcome(op):
    """The operation took effect once or not at all, and every answer about it agrees. Returns what became of its
    first attempt."""
    result = op.work.ok(op.repeat, f"repeated {op.name}", (201,) if op.kind == "create" else (200,))
    old = new = None
    if op.old:
        old = op.work.ok(op.initial, f"{op.name}: earlier ingest")["version"], op.old.text, op.old.labels
    if op.new:
        new = result.get("version"), op.new.text, op.new.labels
        require(decimal(new[0]) is not None and (old is None or int(new[0]) > int(old[0])),
                f"{op.name}: invalid version {new[0]!r}")
        require(result.get("created") is (old is None), f"{op.name}: created={result.get('created')}")
    else:
        require(result.get("deleted_version") == old[0],
                f"{op.name}: the repeated request deleted version {result.get('deleted_version')}, not {old[0]}")
    before = read_state(op, op.before, "after the disturbance")
    require(before in (old, new), f"{op.name}: version {before and before[0]} was live after the disturbance. It was "
                                  f"{old and old[0]} before, and the repeated request returned {new and new[0]}")
    applied = before == new
    status_code, _, raw = op.first
    if status_code in (200, 201):
        require(applied, f"{op.name}: an acknowledged write is lost")
        require(is_repeat(op.repeat, op.first), f"{op.name}: the repeated request returned {op.repeat[0]} "
                                                f"{op.repeat[2][:200]!r}, the first one {status_code} {raw[:200]!r}")
    elif status_code is not None:
        error = op.work.body(op.first).get("error")
        definite = error.get("definite") if isinstance(error, dict) else None
        require(not (applied and definite is True), f"{op.name}: definite=true for a write that took effect")
    after = read_state(op, op.after, "after the repeated request")
    require(after == new, f"{op.name}: the repeated request returned {new and new[0]}, "
                          f"but version {after and after[0]} is live")
    require(is_repeat(op.replay, op.repeat), f"{op.name}: a further repeat returned another response")
    check_documents(op.work, [(op.doc, new and new[0])], [op.found], op.name)
    if status_code in (200, 201):
        return "acknowledged"
    return "took effect" if applied else "had no effect"


def check_receipts(ops, rows):
    """One ledger row for every ingest, whichever attempt completed it, and none for a delete."""
    for op in ops:
        charged = [row for row in rows if row["tenant"] == op.doc.tenant and row["idempotency_key"] == op.key]
        require(len(charged) == int(op.new is not None), f"{op.name}: {len(charged)} ledger rows")
        for row in charged:
            units = Counter({unit:int(count) for unit,count in row["units"].items()})
            require(row["op"] == "ingest" and row["request_id"] == op.rid and units == ingest_units(op.work, op.new),
                    f"{op.name}: the ledger row differs from the operation: {row}")


def commit_crash(grade, work):
    cluster = work.cluster
    operations, holds = [], []

    def prepare(kinds):
        ops = [Operation(work, kind, FIRST + len(operations) + n) for n,kind in enumerate(kinds)]
        operations.extend(ops)
        work.parallel(Operation.prepare, ops)
        time.sleep(.5)      # What the instance still had to write for earlier operations is written by then.
        return ops

    def hold(number, **options):
        return cluster.facility.hold(cluster.address("ingest").partition(":")[0], number, **options)

    for first, number in CUTS:
        ops = prepare(KINDS[first:] + KINDS[:first])
        attempts = [threading.Thread(target=op.attempt) for op in ops]
        with hold(number) as held:
            for attempt in attempts:
                # An operation starts when the one before it is complete, or held up.
                attempt.start()
                while attempt.is_alive() and not held.reached.wait(.01):
                    pass
            time.sleep(.1)
            cluster.dc("kill","--signal","KILL",cluster.names["ingest"],check=False)
        cluster.restart(["ingest"])
        for attempt in attempts:
            attempt.join()
        holds.append((number, held))
        work.parallel(Operation.follow, ops)
    for kind in KINDS:
        op, = prepare([kind])
        with hold(1, lost=True) as held:
            op.attempt()
        holds.append((1, held))
        op.follow()
    # A charge may take 10 s to appear (metering.md section 2).
    time.sleep(10.02)
    usage = {tenant:work.usage(tenant,"commit:usage") for tenant in work.config["tenants"]}
    ledger = work.admin("ledger","commit:ledger")
    for op, found in zip(operations, retrieve_documents(work, [op.doc for op in operations], "commit:probe")):
        op.found = found

    def committed():
        require(all(held.reached.is_set() for number,held in holds if number == 1),
                "a write was answered although the ingest instance had written nothing to the BlobStore")
        outcomes = Counter(check_outcome(op) for op in operations)
        rows = work.ok(ledger,"ledger")["rows"]
        check_receipts(operations, rows)
        charged = check_ledger(rows, {tenant:work.ok(reply,"usage")["units"] for tenant,reply in usage.items()})
        return {"operations":len(operations), "first_attempts":dict(outcomes), "ledger_operations":charged,
                "disturbed_writes":sum(held.reached.is_set() for _,held in holds)}
    grade.trial("X2-API-004", committed)
