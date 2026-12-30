"""Helpers shared by the local checks: reply assertions, file IO through testees,
namespace walks, a sequential model runner and groups of concurrent clients."""
import hashlib
import threading
import time

import content
import nsmodel
from common import MiB, RequiredApiMissing, Violation, need, require

SLICE = 16 * MiB


def ok(reply, what=""):
    require(reply.ok, f"{what or reply.op}: {reply.describe()}")
    return reply


def expect_err(reply, name, what=""):
    require(not reply.ok and reply.outcome == "err" and reply.errname == name,
            f"{what or reply.op}: expected {name}, got {reply.describe()}")
    return reply


def v2(reply):
    """A v2 call answered with ENOSYS means the required API is missing."""
    if reply.outcome == "err" and reply.errname == "ENOSYS":
        raise RequiredApiMissing(reply)
    return reply


def retry_publication(t, stage, body, token, when):
    """The cluster remembers (stage_path, token) of a successful publication (publish.md)."""
    ok(t.call("publish", stage, body, token), f"same-token retry {when}")
    expect_err(t.call("publish", stage, body, token + "-other"), "ENOENT", f"publish with another token {when}")


def join(base, rel):
    if not rel:
        return base
    return base.rstrip("/") + "/" + rel if base != "/" else "/" + rel


def write_tokened(t, path, size, token, mode="w", sync=False, close=True, offset=0):
    fd = ok(t.call("open", path, mode), f"open {path} {mode}").values[0]
    pos = 0
    while pos < size:
        n = min(SLICE, size - pos)
        reply = ok(t.call("pwrite", fd, offset + pos, n, token, timeout=60), f"pwrite {path}")
        require(int(reply.values[0]) == n, f"pwrite {path} wrote {reply.values[0]} of {n} bytes")
        pos += n
    if sync:
        ok(t.call("fsync", fd, timeout=30), f"fsync {path}")
    if close:
        ok(t.call("close", fd, timeout=30), f"close {path}")
        return None
    return fd


def verify_handle(t, fd, path, size, token, offset=0):
    """Read [offset, size) through fd and compare with the content oracle."""
    pos = offset
    while pos < size:
        n = min(SLICE, size - pos)
        reply = t.call("pread", fd, pos, n, timeout=60)
        require(reply.ok, f"pread {path} [{pos},{pos + n}): {reply.describe()}")
        require(int(reply.values[0]) == n, f"short read of {path} at {pos}: {reply.values[0]} of {n} bytes")
        require(reply.values[1] == content.sha256(token, pos, n), f"wrong bytes in {path} at [{pos},{pos + n})")
        pos += n
    tail = t.call("pread", fd, size, 4096, timeout=60)
    require(tail.ok and int(tail.values[0]) == 0, f"{path} has bytes beyond its size {size}: {tail.describe()}")


def verify_path(t, path, size, token):
    st = ok(t.call("stat", path), f"stat {path}")
    require(int(st.values[3]) == size, f"{path} has size {st.values[3]}, expected {size}")
    fd = ok(t.call("open", path, "r"), f"open {path}").values[0]
    try:
        verify_handle(t, fd, path, size, token)
    finally:
        t.call("close", fd)


def read_key(t, path):
    """Read a whole file: its size and the digest of every chunk, like content.Version.key."""
    size = int(ok(t.call("stat", path), f"stat {path}").values[3])
    fd = ok(t.call("open", path, "r"), f"open {path}").values[0]
    digests = []
    for index in content.chunks_of(size):
        count = content.chunk_length(size, index)
        reply = ok(t.call("pread", fd, index * content.CHUNK, count), f"pread of chunk {index} of {path}")
        require(reply.values[0] == str(count), f"short read of chunk {index} of {path}: {reply.values[0]} of {count} bytes")
        digests.append(reply.values[1])
    ok(t.call("close", fd), f"close {path}")
    return size, tuple(digests)


def verify_version(t, path, version):
    """Compare a whole file with a content.Version."""
    size, digests = read_key(t, path)
    require(size == version.size, f"{path} has size {size}, expected {version.size}")
    wrong = [index for index, digest in enumerate(digests) if digest != version.digest(index)]
    require(not wrong, f"wrong bytes in chunks {wrong[:8]} of {path}")


def read_digest(t, path, size):
    """Digest of a file read in fixed slices, plus the token named by its first tag."""
    fd = ok(t.call("open", path, "r"), f"open {path}").values[0]
    try:
        digests = []
        token = None
        oracle = True
        pos = 0
        while pos < size:
            n = min(SLICE, size - pos)
            reply = ok(t.call("pread", fd, pos, n, timeout=60), f"pread {path}")
            require(int(reply.values[0]) == n, f"short read of {path} at {pos}")
            if pos == 0:
                head = bytes.fromhex(reply.values[2]) if reply.values[2] != "-" else b""
                tag = content.parse_tag_prefix(head)
                token = tag[0] if tag is not None and tag[1] == 0 else None
            if token is None or reply.values[1] != content.sha256(token, pos, n):
                oracle = False
            digests.append(reply.values[1])
            pos += n
        return {"token": token, "oracle": oracle and token is not None,
                "digest": hashlib.sha256(",".join(digests).encode()).hexdigest()}
    finally:
        t.call("close", fd)


def walk_tree(t, root="/", read_content=True):
    """{path: {ino, type, nlink, size[, token, oracle, digest]}} for every entry below root."""
    out = {}
    pending = [root]
    while pending:
        path = pending.pop()
        st = ok(t.call("stat", path), f"walk stat {path}")
        entry = {"ino": int(st.values[0]), "type": st.values[1], "nlink": int(st.values[2]), "size": int(st.values[3])}
        out[path] = entry
        if entry["type"] == "d":
            listing = ok(t.call("readdir", path), f"walk readdir {path}")
            for name, _ino, _kind in listing.payload():
                child = join(path, name.decode("utf-8", "surrogateescape"))
                if child.startswith("/.lattice"):
                    continue
                pending.append(child)
        elif read_content:
            entry.update(read_digest(t, path, entry["size"]))
    return out


def live_files(tree):
    """token -> size for files whose bytes match the oracle; plus the list of damaged paths."""
    live, damaged = {}, []
    for path, entry in tree.items():
        # Files shorter than 20 bytes cannot carry an identifying tag prefix.
        if entry["type"] != "f" or entry["size"] < 20:
            continue
        if entry.get("oracle"):
            live[entry["token"]] = entry["size"]
        else:
            damaged.append(path)
    return live, damaged


def link_audit(tree):
    """nlink mismatches computed from the walk itself (namespace.md link-count rules)."""
    names = {}
    subdirs = {}
    for path, entry in tree.items():
        if entry["type"] == "f":
            names[entry["ino"]] = names.get(entry["ino"], 0) + 1
        elif path != "/":
            parent = path.rsplit("/", 1)[0] or "/"
            subdirs[parent] = subdirs.get(parent, 0) + 1
    problems = []
    for path, entry in tree.items():
        expected = names[entry["ino"]] if entry["type"] == "f" else 2 + subdirs.get(path, 0)
        if entry["nlink"] != expected:
            problems.append((path, entry["nlink"], expected))
    return problems


class Sequential:
    """Run operations one at a time and compare each result with the model."""

    def __init__(self, testee, root_path, root_ino):
        self.t = testee
        self.root = root_path
        self.state = nsmodel.State.initial(root_ino)
        self.steps = 0

    def do(self, op, *rel, expect=None):
        reply = self.t.call(op, *[join(self.root, r) for r in rel])
        self.steps += 1
        require(reply.outcome != "info", f"{op}{rel}: no definite outcome ({reply.describe()})")
        payload = reply.payload()
        if op in ("mkdir", "create") and reply.ok:
            require(payload not in self.state.identities(), f"{op}{rel} returned inode {payload}, which is in use")
            result, nxt = nsmodel.apply(self.state, op, list(rel), new_ident=payload)
            require(result[0] == "ok", f"{op}{rel}: model expects {result[1]}, the system returned success")
        else:
            result, nxt = nsmodel.apply(self.state, op, list(rel))
            observed = ("ok", payload) if reply.ok else ("err", reply.errname)
            require(nsmodel.observed_matches(op, result, observed),
                    f"{op}{rel}: model expects {render(result)}, the system returned {render(observed)}")
        if expect is not None and not ((result[0] == "ok" and expect == "ok") or result == ("err", expect)):
            raise RuntimeError(f"evaluator plan error: {op}{rel} is {render(result)} in the model, plan expected {expect}")
        self.state = nxt
        return reply


def render(result):
    kind, value = result
    if kind == "err":
        return value
    if isinstance(value, tuple) and value and isinstance(value[0], tuple):
        return "ok " + ",".join(f"{n.decode(errors='replace')}:{t}" for n, _i, t in value)
    return f"ok {value!r}" if value is not None else "ok"


def compare_with_model(t, root, state):
    """Compare every directory listing and every attribute below root with the model."""
    seq = Sequential(t, root, None)
    seq.state = state
    for path, (kind, _ino) in sorted(state.entries.items()):
        rel = "/".join(path)
        seq.do("stat", rel)
        if kind == nsmodel.DIR:
            seq.do("readdir", rel)
    return seq.steps


class Crew:
    """Clients that start at the same moment and work in threads of their own, so that a fault can meet their calls."""

    def __init__(self, tasks):
        self.results = [None] * len(tasks)
        self.errors = [None] * len(tasks)
        start = threading.Barrier(len(tasks))

        def work(k, task):
            try:
                start.wait()
                self.results[k] = task()
            except Exception as exc:  # noqa: BLE001 - join() raises it again
                self.errors[k] = exc

        self.threads = [threading.Thread(target=work, args=item, daemon=True) for item in enumerate(tasks)]
        for thread in self.threads:
            thread.start()

    def busy(self):
        """How many clients have not finished."""
        return sum(thread.is_alive() for thread in self.threads)

    def join(self, timeout=60.0):
        """The results in order. A contract failure seen by one client counts before evidence another one misses."""
        deadline = time.monotonic() + timeout
        for thread in self.threads:
            thread.join(max(0.0, deadline - time.monotonic()))
        need(not self.busy(), "client watchdog expired")
        for kind in (Violation, Exception):
            for error in self.errors:
                if isinstance(error, kind):
                    raise error
        return self.results


def parallel(tasks, timeout=60.0):
    """Run the tasks at the same time and return their results in order."""
    return Crew(tasks).join(timeout) if tasks else []


def confirm_stopped(c, pid):
    """Wait until a process that was sent SIGSTOP has stopped. Return the time at which that was seen."""
    deadline = time.monotonic() + 2
    while "State:\tT" not in c.procs[pid].status():
        need(time.monotonic() < deadline, f"{pid} did not stop")
        time.sleep(0.01)
    return time.monotonic()
