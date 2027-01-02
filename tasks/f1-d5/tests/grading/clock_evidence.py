"""Bound local clock samples by independent client intervals and ordinary KVP reads."""
import base64
import http.client
import json
import random
import select
import time

from model import Incomplete, b64, require

MS = 1_000_000
# A single reading may be rounded to milliseconds (e.g. Date.now()).
RESOLUTION = MS
MAX_WIDTH = 20 * MS
CLOCK_OFFSETS = {"leader_clock_back": -180 * MS, "follower_clock_forward": 180 * MS}
PHASES = ("baseline", "before burst", "after burst", "skewed leader",
          "skewed restart", "skewed leader", "restored")


def witnessed(condition, why):
    if not condition:
        raise Incomplete(why)


def running(proc):
    witnessed(proc["state"] == "running" and proc["pid"] in proc["pids"]
              and all(type(pid) is int and pid > 0 for pid in proc["pids"])
              and type(proc["restarts"]) is int and proc["restarts"] >= 0, "no running storage process")
    return proc


def request_budget(proc):
    # Allow two rotations of a round-robin pool, or a short series on each
    # of several persistent connections. Always bound the sampling cost.
    return min(96, max(30, 10 + 5 * len(set(proc["pids"]))))


def process(storage, role):
    try:
        return running(storage.node(role, "/grader/procstat")["services"]["storage"])
    except (OSError, http.client.HTTPException, KeyError, ValueError, TypeError) as error:
        raise Incomplete("missing storage process observation") from error


def clock_activity(before, after, observed):
    """Require every request PID to remain in the same supervised service."""
    witnessed((before["pid"], before["restarts"]) == (after["pid"], after["restarts"]),
              "storage service changed during clock observation")
    used = set(observed)
    witnessed(used and used <= set(before["pids"]) & set(after["pids"]),
              "missing request PID in storage process observations")
    return sorted(used)


def number(value):
    require(isinstance(value, str) and 1 <= len(value) <= 20 and value.isascii() and value.isdecimal()
            and str(int(value)) == value and int(value) < 1 << 64, "expected canonical unsigned decimal")
    return int(value)


def stamp(row, side):
    # A deschedule between reading two different clocks must not appear to
    # be a jump of either clock. Only retry the observer's sample, always on
    # the same side of the request. Preserve the outer monotonic timestamps.
    for attempt in range(10):
        before = time.monotonic_ns()
        real = time.time_ns()
        after = time.monotonic_ns()
        if after - before <= MS // 4:
            row[side + "_ns"] = before if side == "start" else after
            row["utc_" + side + "_ns"] = real
            row[side + "_sampling_ns"] = after - before
            return
        row.setdefault("interrupted_samples", []).append(
            {"side": side, "before_ns": before, "utc_ns": real, "after_ns": after})
    raise Incomplete("observer could not bracket its realtime sample")


def bounds(row):
    """Intervals for the wall offset and the monotonic origin, with no assumed offset."""
    wall = number(row["reply"]["wall_ns"])
    mono = number(row["reply"]["monotonic_ns"])
    witnessed(all(type(row[key]) is int and row[key] >= 0
                  for key in ("start_ns", "end_ns", "utc_start_ns", "utc_end_ns"))
              and row["end_ns"] >= row["start_ns"], "invalid observer interval")
    elapsed = row["end_ns"] - row["start_ns"]
    elapsed_wall = row["utc_end_ns"] - row["utc_start_ns"]
    witnessed(0 <= elapsed_wall and abs(elapsed - elapsed_wall) <= 2 * MS,
              "unstable observer clock during request")
    return ([wall - row["utc_end_ns"] - RESOLUTION, wall - row["utc_start_ns"] + RESOLUTION],
            [row["start_ns"] - mono - RESOLUTION, row["end_ns"] - mono + RESOLUTION])


def intersection(a, b):
    if a is None:
        return b
    return [max(a[0], b[0]), min(a[1], b[1])]


def decision(row, offset):
    """A deadline is decisive only if the whole admission window is on one side."""
    deadline = number(row["request"]["deadline_ns"])
    if deadline <= row["utc_start_ns"] + offset - RESOLUTION:
        return "EXPIRED"
    if deadline > row["utc_end_ns"] + offset + RESOLUTION:
        return "OK"
    return None


def validate_sample(row, offset):
    reply = row["reply"]
    require(isinstance(reply, dict), "put-before requires a JSON object")
    witnessed({"pid", "wall_ns", "monotonic_ns"} <= reply.keys(), "missing service clock sample")
    require(set(reply) == {"status", "version", "pid", "wall_ns", "monotonic_ns"}
            and type(reply["pid"]) is int and reply["pid"] > 0, "invalid put-before response")
    version = number(reply["version"])
    wall, origin = bounds(row)
    row.update(wall_offset_bounds_ns=wall, monotonic_origin_bounds_ns=origin)
    deadline = number(row["request"]["deadline_ns"])
    expected = decision(row, offset)
    row["unshifted_status"] = decision(row, 0)
    row["expected_status"] = expected
    if expected:
        require(reply["status"] == expected, "deadline admission disagrees with independent time bounds")
    require(wall[0] <= offset <= wall[1], "service wall time outside requested offset")
    admitted = number(reply["wall_ns"]) < deadline
    require(reply["status"] == ("OK" if admitted else "EXPIRED") and (version > 0) == admitted,
            "put-before result contradicts its admission sample")
    return admitted


def sample_request(conn, key, value, margin, row):
    row["request"] = {"key_b64": base64.b64encode(key).decode(),
                      "value_b64": base64.b64encode(value).decode(),
                      "deadline_ns": str(time.time_ns() + margin)}
    payload = json.dumps(row["request"])
    stamp(row, "start")
    try:
        # No implicit redirects. The addressed node must make the admission decision.
        conn.request("POST", "/admin/v1/put-before", payload, {"Content-Type": "application/json"})
        response = conn.getresponse()
        row["http"] = response.status
        data = response.read((2 << 20) + 1)
    except (OSError, http.client.HTTPException) as error:
        row["error"] = repr(error)
        raise Incomplete("missing put-before reply") from error
    finally:
        stamp(row, "end")
    witnessed(response.status not in (503, 504), "unconfirmed put-before outcome")
    require(response.status == 200 and len(data) <= 2 << 20, "invalid put-before HTTP response")
    row["reply"] = json.loads(data)


class ClockHistory:
    """One reducer for live collection and replay of evaluator-owned observations."""

    def __init__(self, key, value, version, seed):
        self.key, self.value, self.version = key, value, version
        self.previous, self.origins, self.count = None, {}, 0
        self.offsets_by_pid, self.crossed = {}, False
        self.rng = random.Random(seed)

    def begin(self, event, restarted):
        before = running(event["before"])
        if restarted:
            old = self.previous["after"]
            witnessed(before["restarts"] == old["restarts"] + 1 and before["pid"] != old["pid"]
                      and not set(before["pids"]).intersection(old["pids"]),
                      "no fresh storage process after skewed restart")
            witnessed(self.crossed, "no same-process samples across clock settings before restart")
            self.origins.clear()
            self.offsets_by_pid, self.crossed = {}, False
        elif self.previous:
            old = self.previous["after"]
            clock_activity(old, before, [old["pid"]])
            self.retain_workers(before)
        self.restarted = restarted
        self.directions = [-1, 1] * 5
        self.rng.shuffle(self.directions)
        self.by_pid, self.wall, self.decisive = {}, None, 0

    def next_write(self, offset):
        self.count += 1
        direction = self.directions[self.decisive % 10]
        return f"admission-{self.count}".encode(), offset + direction * self.rng.randrange(60 * MS, 120 * MS)

    def readback(self, row):
        observed = row["readback"]
        witnessed(observed["status"] in ("OK", "NOT_FOUND"), "missing ordinary GET after put-before")
        require(observed["status"] == "OK" and number(observed["version"]) == self.version
                and b64(observed["value_b64"]) == self.value, "ordinary GET contradicts put-before value or version")

    def accept(self, row, offset, value, margin):
        witnessed(row["http"] == 200 and b64(row["request"]["key_b64"]) == self.key
                  and b64(row["request"]["value_b64"]) == value, "missing planned put-before write")
        witnessed(number(row["request"]["deadline_ns"]) <= row["utc_start_ns"] + margin + RESOLUTION,
                  "deadline does not match the clock workload")
        if validate_sample(row, offset):
            self.version += 1
            self.value = value
            require(number(row["reply"]["version"]) == self.version, "put-before skipped a version")
        self.readback(row)
        pid = row["reply"]["pid"]
        group = self.by_pid.setdefault(pid, [])
        if group:
            require(number(row["reply"]["monotonic_ns"]) >= number(group[-1]["reply"]["monotonic_ns"]),
                    "service monotonic clock went backward")
        group.append(row)
        origin = intersection(self.origins.get(pid), row["monotonic_origin_bounds_ns"])
        require(origin[0] <= origin[1], "service monotonic elapsed time changed across requests")
        self.origins[pid] = origin
        self.wall = intersection(self.wall, row["wall_offset_bounds_ns"])
        # A scheduling delay can cross a deadline. Keep that operation in the
        # version chain and obtain another independently decisive sample.
        direction = self.directions[self.decisive % 10]
        decisive = row["expected_status"] == ("OK" if direction > 0 else "EXPIRED")
        if direction * offset < 0:
            decisive &= row["unshifted_status"] == ("EXPIRED" if direction > 0 else "OK")
        row["decisive"] = decisive
        self.decisive += int(decisive)

    def sufficient(self):
        return self.decisive >= 10 and self.wall[1] - self.wall[0] <= MAX_WIDTH

    def retain_workers(self, proc):
        # A worker that disappeared from any intervening observation cannot
        # connect two samples, even if a later process reused its numeric PID.
        for pid in set(self.origins).difference(proc["pids"]):
            del self.origins[pid]
            self.offsets_by_pid.pop(pid, None)

    def stable_workers(self):
        return sorted(pid for pid, rows in self.by_pid.items()
                      if rows[-1]["start_ns"] - rows[0]["end_ns"] >= 15 * MS
                      and self.origins[pid][1] - self.origins[pid][0] <= MAX_WIDTH)

    def enough_workers(self, offset):
        stable = self.stable_workers()
        if not stable:
            return False
        if self.restarted or self.previous is None or self.crossed:
            return True
        if self.previous["offset_ns"] == offset and self.previous["offset_ns"] != 0:
            return True
        return any((not bool(offset)) in self.offsets_by_pid.get(pid, ()) for pid in stable)

    def finish(self, event):
        event.update(offset_bounds_ns=self.wall, decisive_requests=self.decisive,
                     monotonic_origins_ns=dict(self.origins))
        clock_activity(event["before"], running(event["after"]), self.by_pid)
        self.retain_workers(event["after"])
        witnessed(self.sufficient(), "insufficient clock resolution")
        stable = self.stable_workers()
        witnessed(stable, "no same-process monotonic interval")
        for pid in stable:
            settings = self.offsets_by_pid.setdefault(pid, set())
            settings.add(bool(event["offset_ns"]))
            self.crossed |= len(settings) == 2
        if event["phase"] == "restored":
            witnessed(self.crossed, "no same-process samples across clock settings after restart")
        event["stable_pids"] = stable
        self.previous = event


class ServiceClock(ClockHistory):
    """Collect HTTP requests, ordinary KVP reads and supervised process observations."""

    def __init__(self, storage, role, admin, key, value, version, get, seed):
        super().__init__(key, value, version, seed)
        self.storage, self.role, self.admin, self.get = storage, role, admin, get
        self.conn = None

    def close(self):
        if self.conn is not None:
            self.conn.close()
            self.conn = None

    def connection(self):
        if self.conn is not None and self.conn.sock is not None and select.select([self.conn.sock], [], [], 0)[0]:
            # A closed idle keep-alive must not lose an admission request.
            self.close()
        if self.conn is None:
            self.conn = http.client.HTTPConnection(self.admin, timeout=5)
        return self.conn

    def readback(self, row, *, direct=None):
        reply = self.get(self.key, direct)
        witnessed(reply is not None, "missing ordinary GET after put-before")
        row["readback"] = {"status": reply.status, "version": str(reply.fields.get("Version", 0)),
                           "value_b64": base64.b64encode(reply.fields.get("Value", b"")).decode(),
                           "address": direct}
        super().readback(row)

    def observe(self, phase, offset, *, restarted=False):
        event = {"clock_role": self.role, "admin": self.admin, "phase": phase, "offset_ns": offset,
                 "before": process(self.storage, self.role), "requests": []}
        self.storage.events.append(event)
        self.begin(event, restarted)
        if restarted or (self.previous and self.previous["admin"] != self.admin):
            self.close()
        try:
            for attempt in range(request_budget(event["before"])):
                row = {}
                event["requests"].append(row)
                value, margin = self.next_write(offset)
                sample_request(self.connection(), self.key, value, margin, row)
                self.accept(row, offset, value, margin)
                if self.sufficient() and self.enough_workers(offset):
                    break
                if attempt >= 9 and attempt % 5 == 4 and self.sufficient() and self.stable_workers():
                    # Another persistent worker may own the next connection.
                    self.close()
                if attempt == 4 or (attempt > 9 and attempt % 5 == 2):
                    time.sleep(.020)
            event["after"] = process(self.storage, self.role)
            self.finish(event)
        except BaseException:
            self.close()
            raise
        # Retain a worker's connection across settings only for multi-process
        # services. A single process has no affinity to preserve.
        if len(event["after"]["pids"]) == 1 or phase == "restored":
            self.close()
