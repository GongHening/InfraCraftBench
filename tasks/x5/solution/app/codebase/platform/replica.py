# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Transfer verified blobs before their atomic lineage records."""
from __future__ import annotations

from base64 import b64decode, b64encode
from concurrent.futures import ThreadPoolExecutor
import http.client
import json
import threading
import time
from urllib.parse import urlsplit

from alias_receipts import AliasReceipts
from journal import HEX, digest, encoded
from lease import APIError, exchange

PREFIX = "/replication/v1/"
CHUNK = 1024 * 1024
BLOB_TRANSFERS = 4
INLINE_BLOB_BYTES = 16 * 1024
INLINE_BLOB_COUNT = 32
# A single slow health sample must not refuse a switchover.
UNSERVING_S = 5
# How long a secondary waits for the rest of a fenced primary's journal while nothing arrives.
STALLED_TAIL_S = 30


class Replica:
    def __init__(self, journal, lease, peer_url, credential, maximum):
        self.journal = journal
        self.aliases = self.journal.alias_receipts = AliasReceipts(journal)
        self.lease = lease
        self.peer = "west" if lease.region == "east" else "east"
        self.url = peer_url.rstrip("/") + PREFIX
        self.credential = credential
        self.maximum = maximum
        self.negotiated = 1
        # Both journals are known to be equal up to `confirmed`. After a start nothing is known until the
        # peer has reported its head.
        self.confirmed = 0
        self.position_known = False
        self.last_contact = time.monotonic()
        self.last_inbound = self.last_contact
        self.unserving_since = None
        self.fenced_peer = None
        self.remote_oldest = 0
        self.remote_pos = 0
        self.remote_epoch = None
        self.remote_pending = False
        self.sample_time = time.monotonic()
        self.connected = False
        self.remote_state = None
        self.compared_branch = None
        self.conflicts = None
        self.local_open_conflicts = lambda: 0
        self.serving = lambda: False
        self.applied = lambda _event, _format: None
        self.on_peer_contact = lambda _at: None
        self.format_observed = 0.
        self.stop = threading.Event()
        self.beat = threading.Event()
        self.batch_lock = threading.Lock()

    def peer_contact(self):
        at = time.monotonic()
        self.last_contact = at
        self.connected = True
        self.on_peer_contact(at)

    def received(self, blocks):
        """Count every block of a transfer as a sign of life of the peer and of progress of its journal."""
        for block in blocks:
            self.peer_contact()
            self.last_inbound = self.last_contact
            yield block

    def agreed(self, pos):
        with self.journal.lock:
            self.confirmed = max(self.confirmed, pos)
            self.position_known = True

    def caught_up(self):
        """Whether the peer holds everything in this journal. Called under the journal lock."""
        return self.position_known and self.journal.head()[0] == self.confirmed

    def aligned(self):
        """Whether the journal that the peer last reported in this epoch is a prefix of this one."""
        remote = self.remote_state
        return (remote is not None and remote["epoch"] == str(self.lease.epoch)
                and self.journal.at(remote["pos"]) == remote["head"])

    def backlog(self):
        if self.lease.holder != self.lease.region or not self.position_known:
            return 0, 0
        return self.journal.db.execute("SELECT COUNT(*), COALESCE(SUM(length(content)), 0) FROM events WHERE pos>?",
                                       (self.confirmed,)).fetchone()

    def epoch_began(self, epoch, holder):
        self.journal.remember_epoch(epoch, holder)
        self.beat.set()    # the peer may have no other way to learn of it

    def unfit(self):
        """Why the peer could not take over as the primary now, or None if it could."""
        if not self.connected:
            return "the target region is unreachable"
        if not self.position_known or not self.aligned():
            return "the target region has not joined the current epoch or still has to be resynchronised"
        if self.unserving_since is not None and time.monotonic() - self.unserving_since >= UNSERVING_S:
            return "the target region reports that it cannot serve inference"
        return None

    def may_succeed(self, epoch, vacant_since):
        """Whether this secondary should take over an epoch that the witness reports as ended.

        A silent primary is replaced after the detection time. A primary that still answers has only lost
        its way to the witness. Once it says that it is fenced it commits nothing more in this epoch, so
        this region takes over as soon as it holds the same journal, and nothing acknowledged is left
        behind. A question asked before the lease ended proves nothing: the answer may be older than the
        last commit.
        """
        now = time.monotonic()
        if now - self.last_contact >= self.lease.detection_ms / 1000:
            return True
        if now - vacant_since < self.lease.detection_ms / 1000:
            return False    # the primary may just be slow and is about to take the next epoch itself
        with self.journal.lock:
            if self.fenced_peer is not None:
                asked, fenced_epoch, head = self.fenced_peer
                if fenced_epoch == epoch and asked > vacant_since and head == self.journal.head()[1]:
                    return True
        return now - max(vacant_since, self.last_inbound) >= STALLED_TAIL_S

    def lag_ms(self):
        if self.lease.holder == self.lease.region:
            return self.journal.oldest_age(self.confirmed) if self.position_known else 0
        if (self.remote_pending and self.remote_epoch == self.lease.epoch
                and self.journal.head()[0] < self.remote_pos):
            return self.remote_oldest + int((time.monotonic() - self.sample_time) * 1000)
        return 0

    def status(self):
        with self.journal.lock:
            pos, head = self.journal.head()
            pending = (self.position_known and pos > self.confirmed
                       if self.lease.holder == self.lease.region else self.remote_pending)
            return {"region": self.lease.region, "pos": pos, "head": head, "pending": pending,
                    "holder": self.lease.holder, "epoch": str(self.lease.epoch), "age_ms": self.lag_ms(),
                    "role": self.lease.role, "serving": self.serving(),
                    "conflicts_open": self.local_open_conflicts()}

    def known_open_conflicts(self):
        local = self.local_open_conflicts()
        peer = self.remote_state
        if (self.connected and self.lease.holder == self.peer and peer is not None
                and peer["holder"] == self.peer and peer["epoch"] == str(self.lease.epoch)):
            return max(local, peer.get("conflicts_open", 0))
        return local

    def hello(self):
        return {"region": self.lease.region, "format_min": 1, "format_max": self.maximum,
                "epoch": str(self.lease.epoch)}

    def accept_heartbeat(self, data, asked=None):
        """Take in the state of the peer. `asked` is the time of the request if this is a reply to one."""
        required = {"region", "pos", "head", "pending", "holder", "epoch", "age_ms", "role", "serving"}
        if not isinstance(data, dict) or set(data) - {"conflicts_open"} != required:
            raise APIError("BAD_BATCH")
        conflicts_open = data.get("conflicts_open", 0)
        if (type(conflicts_open) is not int or conflicts_open < 0
                or data["region"] != self.peer or type(data["pos"]) is not int or data["pos"] < 0
                or type(data["age_ms"]) is not int or data["age_ms"] < 0
                or type(data["pending"]) is not bool or type(data["serving"]) is not bool
                or data["role"] not in ("primary", "secondary", "draining", "fenced")
                or not HEX.fullmatch(str(data["head"]))
                or data["holder"] not in (self.peer, self.lease.region)
                or not isinstance(data["epoch"], str) or not data["epoch"].isdigit()):
            raise APIError("BAD_BATCH")
        with self.journal.lock:
            epoch = int(data["epoch"])
            if epoch > self.lease.epoch:
                # This region may be cut off from the witness, so it also learns of a new epoch from its peer.
                # It never becomes primary that way: ownership begins with its own renewal.
                if data["holder"] == self.peer:
                    self.lease.observe(epoch, self.peer)
                else:
                    self.lease.wake.set()
            if epoch == self.lease.epoch:
                self.remote_state = data
                if self.journal.at(data["pos"]) == data["head"]:
                    self.agreed(data["pos"])
                if data["serving"]:
                    self.unserving_since = None
                elif self.unserving_since is None:
                    self.unserving_since = time.monotonic()
                if self.lease.holder == self.peer and data["holder"] == self.peer:
                    self.remote_pos = data["pos"]
                    self.remote_epoch = self.lease.epoch
                    self.remote_oldest = data["age_ms"]
                    self.remote_pending = data["pending"]
                    self.sample_time = time.monotonic()
                    if asked is not None and data["role"] == "fenced":
                        self.fenced_peer = asked, epoch, data["head"]
            self.peer_contact()
            return self.status()

    def headers(self, epoch, fmt=None):
        return {"X-Geo-Format": str(self.negotiated if fmt is None else fmt), "X-Geo-Source-Region": self.lease.region,
                "X-Geo-Epoch": str(epoch)}

    def inline_blobs(self, events):
        included = {}
        for event in events:
            for sha in event["blobs"]:
                if sha in included:
                    continue
                path = self.journal.blob(sha)
                if path.stat().st_size <= INLINE_BLOB_BYTES:
                    included[sha] = b64encode(path.read_bytes()).decode("ascii")
                    if len(included) == INLINE_BLOB_COUNT:
                        return included
        return included

    def decode_inline_blobs(self, encoded_blobs, events):
        if not isinstance(encoded_blobs, dict) or len(encoded_blobs) > INLINE_BLOB_COUNT:
            raise ValueError("invalid inline blob inventory")
        known = {sha for event in events for sha in event["blobs"]}
        decoded = {}
        max_encoded = 4 * ((INLINE_BLOB_BYTES + 2) // 3)
        for sha, payload in encoded_blobs.items():
            if sha not in known or not isinstance(payload, str) or len(payload) > max_encoded:
                raise ValueError("invalid inline blob descriptor")
            data = b64decode(payload, validate=True)
            if len(data) > INLINE_BLOB_BYTES or digest(data) != sha:
                raise ValueError("invalid inline blob content")
            decoded[sha] = data
        return decoded

    def accept_batch(self, headers, body):
        try:
            fmt = int(headers.get("x-geo-format", "0"))
        except ValueError:
            fmt = 0
        if not 1 <= fmt <= self.maximum:
            raise APIError("UNSUPPORTED_FORMAT")
        try:
            data = json.loads(body)
            epoch = int(headers["x-geo-epoch"])
            if headers["x-geo-source-region"] != self.peer:
                raise ValueError("unexpected source")
            if not isinstance(data, dict) or set(data) not in ({"records"}, {"records", "blobs"}):
                raise ValueError("batch envelope")
            events = data["records"]
            if not isinstance(events, list) or not 1 <= len(events) <= 32:
                raise ValueError("batch length")
            supplied = self.decode_inline_blobs(data.get("blobs", {}), events)

            def validate(available):
                if epoch != self.lease.epoch or self.lease.holder != self.peer:
                    raise APIError("EPOCH_MISMATCH")
                for event in events:
                    if int(event["epoch"]) > epoch or type(event["pos"]) is not int or event["pos"] < 1:
                        raise ValueError("invalid event epoch or position")
                    if fmt == 2 and event.get("blob_set_sha256") != digest(encoded(event["blobs"])):
                        raise ValueError("invalid blob set digest")
                self.journal.require_batch_blobs(events, available)

            appended = []
            # A sender may retry a slow batch. Serialize receivers without holding the journal
            # lock across file and directory fsyncs, so status, reads and the lease can progress.
            with self.batch_lock:
                if supplied:
                    with self.journal.lock:
                        validate(supplied)
                    with ThreadPoolExecutor(BLOB_TRANSFERS) as pool:
                        writes = [pool.submit(self.journal.publish_blob, [contents], sha)
                                  for sha, contents in supplied.items() if not self.journal.blob(sha).is_file()]
                        for write in writes:
                            write.result()
                with self.journal.transaction():
                    # Ownership or the journal prefix may have changed while bytes were staged.
                    validate(())
                    for event in events:
                        if self.journal.append(event):
                            appended.append(event)
                    pos, head = self.journal.head()
            self.agreed(events[-1]["pos"])
            for event in appended:
                self.applied(event, fmt)
            self.peer_contact()
            self.last_inbound = self.last_contact
            return {"pos": pos, "head": head}
        except (ValueError, KeyError, TypeError, AttributeError, OverflowError) as error:
            raise APIError("BAD_BATCH") from error

    def accept_aliases(self, headers, body):
        try:
            fmt = int(headers.get("x-geo-format", "0"))
        except ValueError:
            fmt = 0
        if not 1 <= fmt <= self.maximum:
            raise APIError("UNSUPPORTED_FORMAT")
        try:
            epoch = int(headers["x-geo-epoch"])
            if headers["x-geo-source-region"] != self.peer:
                raise ValueError("unexpected source")
            envelope = json.loads(body)
            if set(envelope) != {"records"} or not isinstance(envelope["records"], list):
                raise ValueError("invalid alias receipt batch")
            events = envelope["records"]
            if not 1 <= len(events) <= 32:
                raise ValueError("invalid alias receipt count")
            with self.journal.transaction():
                if epoch != self.lease.epoch or self.lease.holder != self.peer:
                    raise APIError("EPOCH_MISMATCH")
                accepted = [event["id"] for event in events if self.aliases.accept(event, epoch)]
            self.peer_contact()
            return {"accepted": accepted}
        except (ValueError, KeyError, TypeError, AttributeError, OverflowError) as error:
            raise APIError("BAD_BATCH") from error

    def publish_aliases(self):
        sent = set()
        prior_epoch = None
        while not self.stop.is_set():
            try:
                with self.journal.lock:
                    epoch = self.lease.epoch
                    if epoch != prior_epoch:
                        sent.clear()
                        prior_epoch = epoch
                    owner = self.lease.holder == self.lease.region
                    events = self.aliases.pending(self.confirmed, epoch, sent) if owner else []
                if events:
                    status, reply = exchange(self.url + "alias-receipts", self.credential, {"records": events},
                                             timeout=1.5, extra_headers=self.headers(epoch))
                    if status == 200:
                        sent.update(set(reply["accepted"]) & {event["id"] for event in events})
            except (OSError, ValueError, KeyError, TypeError, http.client.HTTPException):
                pass
            self.stop.wait(.3)

    def send_blob(self, sha):
        url = urlsplit(self.url + "blobs/" + sha)
        kind = http.client.HTTPSConnection if url.scheme == "https" else http.client.HTTPConnection
        conn = kind(url.hostname, url.port, timeout=100)
        path = self.journal.blob(sha)
        try:
            with path.open("rb") as stream:
                conn.request("PUT", url.path, stream, {"Content-Length": str(path.stat().st_size),
                                                       "Authorization": "Bearer " + self.credential})
                response = conn.getresponse()
                response.read()
                return response.status == 200
        finally:
            conn.close()

    def send_missing(self, missing):
        # Blobs only become observable through the verified journal batch. Their uploads may overlap.
        with ThreadPoolExecutor(BLOB_TRANSFERS) as pool:
            for start in range(0, len(missing), BLOB_TRANSFERS):
                group = missing[start:start + BLOB_TRANSFERS]
                if not all(pool.map(self.send_blob, group)):
                    return False
        return True

    def heartbeat(self):
        while not self.stop.is_set():
            self.beat.clear()
            try:
                asked = time.monotonic()
                status, result = exchange(self.url + "heartbeat", self.credential, self.status(), timeout=0.65)
                if status == 200:
                    self.accept_heartbeat(result, asked)
                if time.monotonic() - self.format_observed >= 30:
                    status, result = exchange(self.url + "hello", self.credential, timeout=0.65)
                    if status == 200:
                        self.negotiated = min(self.maximum, result["format_max"])
                        self.format_observed = time.monotonic()
            except (OSError, ValueError, http.client.HTTPException, APIError):
                if time.monotonic() - self.last_contact > self.lease.detection_ms / 1000:
                    self.connected = False
            self.beat.wait(0.35)

    def publish(self):
        while not self.stop.is_set():
            self.journal.grown.clear()
            try:
                progress = self.publish_once()
            except (OSError, ValueError, http.client.HTTPException):
                progress = False
            if not progress:
                self.journal.grown.wait(0.15)

    def publish_once(self):
        """Send the next part of the journal. The result tells whether the peer has come closer.

        A fenced owner goes on sending: what it acknowledged under its epoch belongs to the lineage, and
        the peer takes over only when it has all of it or when nothing more arrives.
        """
        with self.journal.lock:
            if self.lease.holder != self.lease.region:
                return False
            epoch = self.lease.epoch
            remote = self.remote_state
            diverged = (remote is not None and remote["epoch"] == str(epoch)
                        and self.journal.at(remote["pos"]) != remote["head"])
            events = self.journal.events_after(self.confirmed) if self.position_known else []
        if diverged:
            if self.lease.role in ("primary", "draining"):
                self.reconcile(epoch, remote)
            return False
        if not events:
            return False
        fmt = self.negotiated
        wire = []
        for event in events:
            if fmt == 2:
                wire.append({**event, "blob_set_sha256": digest(encoded(event["blobs"]))})
            else:
                wire.append({key: value for key, value in event.items() if key not in ("traceparent", "blob_set_sha256")})
        envelope = {"records": wire}
        supplied = self.inline_blobs(events)
        if supplied:
            envelope["blobs"] = supplied
        status, response = exchange(self.url + "batches", self.credential, envelope,
                                    timeout=1.5, extra_headers=self.headers(epoch, fmt))
        if status == 200:
            self.peer_contact()
            with self.journal.lock:
                if epoch == self.lease.epoch and self.journal.at(response["pos"]) == response["head"]:
                    self.agreed(response["pos"])
                    return True
            return False
        error = response.get("error", {})
        if error.get("code") == "UNSUPPORTED_FORMAT":
            self.format_observed = 0.
        elif error.get("code") == "BLOB_MISSING":
            return self.send_missing(error["missing"])
        elif error.get("code") == "DIVERGED":
            with self.journal.lock:
                if self.journal.at(error["position"]) == error.get("head"):
                    self.confirmed = error["position"]    # the peer restarted from an older copy of its journal
        return False

    def branch(self, epoch, position, include_records=False):
        with self.journal.lock:
            if epoch != str(self.lease.epoch) or self.lease.holder != self.peer:
                raise APIError("EPOCH_MISMATCH")
            pos, head = self.journal.head()
            result = {"pos": pos, "head": head, "at": self.journal.at(position)}
            if include_records:
                result["records"] = [ev for ev in self.journal.events_after(position) if int(ev["epoch"]) < int(epoch)]
            return result

    def rewind(self, epoch, common, expected, old_head):
        with self.journal.transaction():
            if epoch != str(self.lease.epoch) or self.lease.holder != self.peer:
                raise APIError("EPOCH_MISMATCH")
            if self.journal.head()[1] != old_head:
                raise APIError("DIVERGED")
            events = self.journal.events_after(common, limit=-1)
            if any(int(event["epoch"]) >= int(epoch) for event in events):
                raise APIError("EPOCH_MISMATCH")
            self.conflicts.record_in_transaction(events)
            self.journal.truncate(common, expected)
        self.agreed(common)
        return {"pos": common, "head": expected}

    def reconcile(self, epoch, remote):
        with self.journal.lock:
            lower, upper = self.confirmed, min(self.journal.head()[0], remote["pos"])
            if lower > upper:
                lower = 0

        def peer_branch(position, records=False):
            url = self.url + f"branch?position={position}&epoch={epoch}&records={int(records)}"
            status, row = exchange(url, self.credential)
            if status != 200 or row["head"] != remote["head"]:
                raise OSError("remote lineage changed during comparison")
            return row

        cached = self.compared_branch
        if cached is not None and cached[:2] == (epoch, remote["head"]):
            common = cached[2]
        else:
            while lower < upper:
                middle = (lower + upper + 1) // 2
                remote_at = peer_branch(middle)["at"]
                with self.journal.lock:
                    matches = remote_at == self.journal.at(middle)
                if matches:
                    lower = middle
                else:
                    upper = middle - 1
            common = lower
            position = common
            while position < remote["pos"]:
                rows = peer_branch(position, records=True)["records"]
                if not rows:
                    raise OSError("remote branch contains an unexpected epoch")
                self.conflicts.record(rows)
                position = rows[-1]["pos"]
            self.compared_branch = (epoch, remote["head"], common)
        if self.conflicts.open_count():
            return
        with self.journal.lock:
            if epoch != self.lease.epoch:
                return
            expected = self.journal.at(common)
        status, row = exchange(self.url + "rewind", self.credential,
                               {"epoch": str(epoch), "common": common, "expected": expected,
                                "old_head": remote["head"]})
        if status == 200:
            with self.journal.lock:
                self.confirmed, self.position_known = common, True
                self.remote_state = None
