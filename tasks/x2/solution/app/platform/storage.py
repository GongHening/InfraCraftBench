# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Durable state in the run's BlobStore bucket: a commit log per tenant and shard, and a journal of receipts."""
from contextlib import closing
import json
import threading
import time
from urllib.parse import urlencode, urlsplit

from quarry import compact, connect, Error, TRANSPORT, Unreachable


class Bucket:
    """The objects of the run's bucket as JSON values.

    An Error means that the store refused the request or was never reached: nothing was written. After any other
    exception a write may or may not have been carried out.
    """

    def __init__(self, settings):
        store = settings["blobstore"]
        url = urlsplit(store["endpoint"])
        self.host, self.port = url.hostname, url.port or 80
        self.root = url.path.rstrip("/") + "/" + store["bucket"]
        self.authorization = "Bearer " + settings["credentials"]["blobstore"]

    def send(self, method, target, expected, body=None, headers=None, timeout=10):
        try:
            conn = connect(self.host, self.port, timeout)
        except Unreachable as error:
            raise Error("UNAVAILABLE") from error
        with closing(conn):
            conn.request(method, self.root + target, body, {"Authorization": self.authorization, **(headers or {})})
            response = conn.getresponse()
            data = response.read()
        if response.status not in expected:
            raise Error("UNAVAILABLE")
        return response.status, data

    def get(self, key):
        """The value of an object. An absent and an empty object are None."""
        status, data = self.send("GET", "/" + key, (200, 404))
        return json.loads(data) if status == 200 and data else None

    def store(self, key, body, *, if_absent=False, timeout=10):
        """Write an object. With if_absent, write nothing and return False when the key is taken."""
        expected, headers = ((200, 412), {"If-None-Match": "*"}) if if_absent else ((200,), {})
        status, _ = self.send("PUT", "/" + key, expected, body, headers, timeout)
        return status == 200

    def put(self, key, value, **options):
        return self.store(key, compact(value), **options)

    def list(self, prefix, after=""):
        """Yield the key, etag and size of every object behind `after`, in key order."""
        while after is not None:
            query = urlencode({"prefix": prefix, "after": after, "limit": 1000})
            page = json.loads(self.send("GET", "?" + query, (200,))[1])
            for entry in page["objects"]:
                yield entry["key"], entry["etag"], entry["size"]
            after = page["next"]


def serving(bucket):
    """The index generation that serves, or None before the first rebuild has switched.

    Every switch is an object of its own, which is created once. So a coordinator that has been replaced cannot undo
    the switch of a later one."""
    switches = [key for key, _, _ in bucket.list("index/")]
    return bucket.get(switches[-1]) if switches else None


class InDoubt(Exception):
    """The store has not said whether it carried out an append."""


class Log:
    """The commit log of one tenant on one shard. Each write is one object, named by its serial.

    An append creates the next object and never replaces one. So a write is committed exactly when its object exists,
    and two coordinators cannot both commit a serial. When a later record replaces a document version, the object of
    that version is emptied, not deleted: its name stays taken, and an outdated coordinator cannot commit there.
    """

    def __init__(self, bucket, tenant, shard):
        self.bucket, self.prefix = bucket, f"log/{tenant}/{shard}/"

    def key(self, serial):
        return f"{self.prefix}{serial:016d}"

    def read(self, after, pool):
        """The records behind serial `after`, in order, and the serial that they reach.

        Replaced records are left out. A record that is emptied after it was listed may have its replacement behind
        the end of the listing, so only a listing with all of its records describes a state of the log.
        """
        records = {}
        while True:
            entries = [(int(key[len(self.prefix):]), size)
                       for key, _, size in self.bucket.list(self.prefix, self.key(after))]
            wanted = [serial for serial, size in entries if size]
            missing = [serial for serial in wanted if serial not in records]
            records.update(zip(missing, pool.map(self.bucket.get, map(self.key, missing))))
            if all(records[serial] for serial in wanted):
                return [records[serial] for serial in wanted], entries[-1][0] if entries else after
            records = {serial: record for serial, record in records.items() if record}

    def append(self, serial, record, until, *, doubtful=False):
        """Commit a record. Returns False when another coordinator has taken the serial.

        Raises Error when nothing was stored, and InDoubt when that is still unknown at `until`. An append without an
        answer is repeated: the object cannot be created twice, and the receipt inside says whose it is. `doubtful`
        says that the record was appended before without an answer.
        """
        key = self.key(serial)
        while True:
            try:
                if self.bucket.put(key, record, if_absent=True, timeout=min(3, max(.1, until - time.monotonic()))):
                    return True
                found = self.bucket.get(key)
                return found is not None and found["receipt"]["id"] == record["receipt"]["id"]
            except Error:
                if not doubtful:
                    raise
            except TRANSPORT:
                doubtful = True
            if time.monotonic() >= until:
                raise InDoubt
            time.sleep(.05)

    def seal(self, serial):
        """Take a serial without a record, so that nobody else can. Returns False when it is taken already."""
        return self.bucket.store(self.key(serial), b"", if_absent=True)

    def reaches_beyond(self, serial):
        return next(self.bucket.list(self.prefix, self.key(serial)), None) is not None

    def empty(self, serial):
        """Remove the bytes of a replaced record."""
        self.bucket.store(self.key(serial), b"")


class Journal:
    """Durable receipts outside the logs, written by one process.

    A segment is one object with a list of receipts. The next write replaces it by a longer list with the receipts that
    have been added meanwhile, until it is full. A receipt can occur more than once; readers merge them.
    """

    ROWS, BYTES = 32, 256 << 10     # of a full segment

    def __init__(self, bucket, writer):
        self.bucket, self.prefix = bucket, f"journal/{writer}/"
        self.changed = threading.Condition()
        self.rows = []                      # encoded, not durable yet
        self.added = self.durable = 0       # rows so far
        self.pending = {}                   # receipt ID -> row number, until durable
        threading.Thread(target=self.write, daemon=True).start()

    def append(self, receipt):
        """Add a receipt and return its number."""
        with self.changed:
            self.rows.append((receipt["id"], compact(receipt)))
            self.added += 1
            self.pending[receipt["id"]] = self.added
            self.changed.notify_all()
            return self.added

    def wait(self, number=None, timeout=5):
        """Return once a receipt, by default every one added so far, is durable."""
        with self.changed:
            number = self.added if number is None else number
            if not self.changed.wait_for(lambda: self.durable >= number, timeout):
                raise Error("UNAVAILABLE", False)

    def pending_number(self, identity):
        """Zero for receipts already durable, including those loaded after restart."""
        with self.changed:
            return self.pending.get(identity, 0)

    def write(self):
        segment, stored = 0, []
        while True:
            with self.changed:
                self.changed.wait_for(lambda: self.rows)
                batch, self.rows = self.rows, []
            rows = [data for _, data in batch]
            while True:
                try:
                    self.bucket.store(f"{self.prefix}{segment:08d}", b"[" + b",".join(stored + rows) + b"]")
                    break
                except (Error, *TRANSPORT):
                    # The store may carry this write out later, over a newer one: do not use the object again.
                    segment, stored = segment + 1, []
                    time.sleep(.2)
            stored += rows
            if len(stored) >= self.ROWS or sum(map(len, stored)) >= self.BYTES:
                segment, stored = segment + 1, []
            with self.changed:
                self.durable += len(rows)
                for identity, _ in batch:
                    if self.pending.get(identity, 0) <= self.durable:
                        self.pending.pop(identity, None)
                self.changed.notify_all()
