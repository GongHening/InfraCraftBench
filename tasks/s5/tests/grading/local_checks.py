"""Unprivileged behavioral checks against fresh local deployments of the clean build.

Each check gets its own deployment (deploy.sh --local) with check-specific overrides and
runs once per seed. Raw container files are read from the deployment's data directories
and validated with the evaluator's own codec; submitted processes only ever run as
subprocesses of the evaluator.
"""
from __future__ import annotations

import array
import contextlib
import fcntl
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import random
import re
import signal
import stat
import struct
import subprocess
import threading
import time
import xml.etree.ElementTree as ET

import client
import codec
from common import CHUNK, CODEC, Missing, RACK_OF, STATES, Violation, require, stripes_of, u64
import content

MiB = 1024 * 1024
LOCAL_REQUIRED = ("cluster_id", "meta", "chunk")
WITNESS = "w1"


def run(argv, cwd, env, log, timeout):
    with open(log, "ab") as stream:
        process = subprocess.Popen(argv, cwd=cwd, env=env, stdin=subprocess.DEVNULL, stdout=stream,
                                   stderr=subprocess.STDOUT, start_new_session=True)
        try:
            return process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait()
            raise Missing(f"watchdog expired for {argv[1]}")


def run_capture(argv, cwd, env, timeout):
    process = subprocess.Popen(argv, cwd=cwd, env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE, start_new_session=True)
    try:
        out, err = process.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        out, err = process.communicate()
        raise Missing(f"watchdog expired for {argv[1]}")
    return process.returncode, out, err


def group_alive(pid):
    try:
        os.killpg(pid, 0)
        return True
    except ProcessLookupError:
        return False


def container_paths(root):
    """Every .tdc path below root. A directory may disappear during the walk."""
    return sorted(Path(directory) / name for directory, _, names in os.walk(root) for name in names
                  if name.endswith(".tdc"))


def unallocated(path):
    """Whether file data still waits for its first writeback, which fsync would have forced.

    None when the file system cannot tell. A directory fsync leaves no comparable trace.
    """
    count = 256
    request = array.array("B", struct.pack("=QQLLLL", 0, 2**64 - 1, 0, 0, count, 0) + bytes(56 * count))
    try:
        with open(path, "rb") as stream:
            fcntl.ioctl(stream, 0xC020660B, request)  # FS_IOC_FIEMAP without FIEMAP_FLAG_SYNC
    except OSError:
        return None
    mapped = struct.unpack_from("=L", request, 20)[0]
    # FIEMAP_EXTENT_DELALLOC
    return any(struct.unpack_from("=QQQQQL", request, 32 + 56 * i)[5] & 0x4 for i in range(mapped))


class AlertSink:
    """Evaluator webhook sink for local checks (always 204)."""

    def __init__(self):
        sink = self
        self.deliveries = []
        self.lock = threading.Lock()

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_POST(self):
                body = self.rfile.read(int(self.headers.get("Content-Length", "0") or 0))
                with sink.lock:
                    try:
                        sink.deliveries.append((time.monotonic(), json.loads(body)))
                    except ValueError:
                        sink.deliveries.append((time.monotonic(), {"unparseable": body.decode("latin-1")}))
                self.send_response(204)
                self.end_headers()

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}/alerts"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()


class Deployment:
    def __init__(self, clean, work, env, name, overrides):
        self.clean, self.env, self.name = clean, env, name
        self.state = work / f"local-{name}"
        self.logs = work / "logs"
        self.logs.mkdir(parents=True, exist_ok=True)
        self.overrides = overrides
        self.ledger = {}  # key -> (object_id, size) of live objects created through this deployment
        self.ready_s = None

    def start(self):
        overrides_file = self.state.parent / f"overrides-{self.name}.json"
        overrides_file.write_text(json.dumps(self.overrides))
        started = time.monotonic()
        rc = run(["bash", "deploy.sh", "--local", "--state-dir", str(self.state), "--overrides", str(overrides_file)],
                 self.clean, self.env, self.logs / f"deploy-{self.name}.log", 120)
        self.ready_s = time.monotonic() - started
        require(rc == 0, f"deploy.sh --local exited {rc} (see logs/deploy-{self.name}.log)")
        self.load()
        self.cluster = client.Cluster(self.endpoints)
        self.cluster.primary(30)

    def load(self):
        try:
            self.endpoints = json.loads((self.state / "endpoints.json").read_text())
            self.pids = json.loads((self.state / "pids.json").read_text())
        except (OSError, ValueError) as exc:
            raise Violation(f"local deployment did not write endpoints.json/pids.json: {exc}") from exc
        require(all(k in self.endpoints for k in LOCAL_REQUIRED), "endpoints.json lacks required keys")
        require(sorted(self.endpoints["chunk"]) == sorted(RACK_OF), "endpoints.json must list chunk nodes c01..c12")
        for node, entry in self.endpoints["chunk"].items():
            require(entry.get("rack") == RACK_OF[node], f"{node} must be in rack {RACK_OF[node]}")
            data_dir = Path(entry["data_dir"]).resolve()
            require(data_dir.is_relative_to(self.state.resolve()), f"{node} data_dir outside the state directory")
        require(len(self.endpoints["meta"]) == 2, "endpoints.json must list two metadata members")
        require(all(isinstance(p, int) and p > 1 for p in self.pids.values()), "pids.json must map ids to process groups")

    def meta_id(self, url):
        inventory = json.loads((self.state / "inventory.json").read_text())
        return next(n["id"] for n in inventory["nodes"] if n.get("url") == url)

    def meta_url(self, member):
        inventory = json.loads((self.state / "inventory.json").read_text())
        return next(n["url"] for n in inventory["nodes"] if n["id"] == member)

    def kill(self, *nodes, pause=0.5):
        self.load()
        for node in nodes:
            try:
                os.killpg(self.pids[node], signal.SIGKILL)
            except ProcessLookupError as exc:
                raise Violation(f"SIGKILL could not reach the process group of {node}") from exc
        time.sleep(pause)

    @contextlib.contextmanager
    def suspended(self, node):
        """Suspend the processes of a node for the duration of the block."""
        self.load()
        group = self.pids[node]
        os.killpg(group, signal.SIGSTOP)
        try:
            yield
        finally:
            try:
                os.killpg(group, signal.SIGCONT)
            except ProcessLookupError:
                pass

    def launch(self, node):
        """Start one node and return the exit status of deploy.sh, which waits for readiness."""
        rc = run(["bash", "deploy.sh", "--local", "--state-dir", str(self.state), "--restart", node], self.clean,
                 self.env, self.logs / f"deploy-{self.name}.log", 90)
        self.load()
        return rc

    def restart(self, node):
        rc = self.launch(node)
        require(rc == 0, f"deploy.sh --restart {node} exited {rc}")

    def shutdown(self):
        """stop.sh must stop every process group of the deployment (deploy.md section 3)."""
        self.load()
        rc = run(["bash", "stop.sh", "--state-dir", str(self.state)], self.clean, self.env,
                 self.logs / f"stop-{self.name}.log", 60)
        require(rc == 0, f"stop.sh exited {rc}")
        end = time.monotonic() + 10
        while running := [node for node, pid in self.pids.items() if group_alive(pid)]:
            require(time.monotonic() < end, f"stop.sh left processes of {running}")
            time.sleep(0.5)

    def stop(self):
        try:
            run(["bash", "stop.sh", "--state-dir", str(self.state)], self.clean, self.env,
                self.logs / f"stop-{self.name}.log", 60)
        except Missing:
            pass  # Still reap process groups if the shutdown helper timed out.
        try:
            for pid in json.loads((self.state / "pids.json").read_text()).values():
                try:
                    os.killpg(pid, signal.SIGKILL)
                except (ProcessLookupError, PermissionError, TypeError):
                    pass
        except (OSError, ValueError):
            pass

    def data_dir(self, node):
        return Path(self.endpoints["chunk"][node]["data_dir"])

    def scan(self, objects=None, full=False):
        """Parse every .tdc file of every chunk node. With `full`, verify CRC tables of `objects`."""
        found = []
        for node in sorted(self.endpoints["chunk"]):
            root = self.data_dir(node) / "tdc"
            if not root.is_dir():
                continue
            for path in container_paths(root):
                try:
                    regular = stat.S_ISREG(path.lstat().st_mode)
                    raw = path.read_bytes() if regular else b""
                except FileNotFoundError:
                    continue  # The service can retire a container while the evaluator scans.
                if not regular:
                    found.append({"node": node, "path": path, "valid": False, "problem": "not a regular file"})
                    continue
                record = {"node": node, "path": path, "file_size": len(raw), "valid": False, "raw": None}
                try:
                    header = codec.parse_header(raw)
                    record["header"] = header
                    if objects is not None and header["object_id"] not in objects:
                        record["skipped"] = True
                        record["payload"] = None
                        found.append(record)
                        continue
                    if full:
                        header, payload = codec.parse_container(raw)
                    else:
                        problem = codec.header_problem(header, len(raw))
                        if problem:
                            raise ValueError(problem)
                        payload = raw[codec.HEADER + 4 * header["block_count"]:]
                    record.update(valid=True, payload=payload, identity=codec.identity(header))
                except ValueError as exc:
                    record["problem"] = str(exc)
                found.append(record)
        return found

    def quarantine_bytes(self, node):
        root = self.data_dir(node) / "quarantine"
        return sum(p.stat().st_size for p in root.rglob("*") if p.is_file()) if root.is_dir() else 0


class Context:
    def __init__(self, deployment, seed, clean, env, work, check, all_seeds, sink=None):
        self.dep, self.seed, self.clean, self.env, self.work = deployment, seed, clean, env, work
        self.check = check.lower()
        self.all_seeds = tuple(all_seeds)
        self.sink = sink
        self.rng = random.Random(seed)
        self.cluster = deployment.cluster

    def data(self, key, size):
        return content.tw_gen(f"{self.seed}/{key}", size)

    def put(self, key, size, *, on_begin_timeout=None):
        data = self.data(key, size)
        result = self.cluster.put(key, data, on_begin_timeout=on_begin_timeout)
        self.dep.ledger[key] = (result["object_id"], size)
        return result, data

    def tidectl(self, *args, endpoints=None):
        rc, out, err = run_capture(["bash", "tidectl", "--endpoints", str(endpoints or self.dep.state / "endpoints.json"),
                                    "--json", *args], self.clean, self.env, 60)
        return rc, out.decode("utf-8", "replace"), err.decode("utf-8", "replace")


CONFIG = {"cold_after_s": 604800, "reclaim_deadline_s": 20, "garbage_deadline_s": 30, "repair_delay_s": 300,
          "scrub_period_s": 86400, "encode_stall_s": 120}
CHECK_CONFIG = {
    "S5-PLC-001": {"cold_after_s": 20},
    "S5-SCR-001": {"scrub_period_s": 30},
    "S5-SPC-001": {"reclaim_deadline_s": 15},
    "S5-SPC-003": {"reclaim_deadline_s": 8, "garbage_deadline_s": 8, "upload_expiry_s": 30, "repair_delay_s": 15},
    "S5-RBK-004": {"garbage_deadline_s": 20},
}


def overrides_for(check_id, sink_url=""):
    overrides = {"config": {**CONFIG, **CHECK_CONFIG.get(check_id, {})}, "alert_url": sink_url}
    if check_id == "S5-MDS-001":
        overrides["node_features"] = {"meta-a": {"ec_migrate": True}, "meta-b": {"ec_migrate": False}}
    return overrides


# -- shared assertions ------------------------------------------------------------------
def check_view(view, size=None):
    require(isinstance(view.get("object_id"), str), "object_id must be a u64 string")
    u64(view["object_id"], "object_id")
    u64(view.get("version"), "version")
    require(isinstance(view.get("size"), str), "size must be a u64 string in 1.5 replies")
    if size is not None:
        require(int(view["size"]) == size, "size differs from the written size")
    require(view.get("state") in ("REPLICATED", "ENCODING", "EC_DURABLE", "REPLICAS_RECLAIMED", "REHYDRATING"), "unknown state")
    u64(view.get("layout_epoch"), "layout_epoch")
    for chunk in view["chunks"]:
        require(isinstance(chunk["length"], str), "chunk length must be a u64 string")
        require(re.fullmatch(r"[0-9a-f]{8}", chunk["crc32c"] or "") is not None, "chunk crc32c must be 8 lowercase hex")
    return view


def check_replica_placement(view):
    for chunk in view["chunks"]:
        nodes = [r["node"] for r in chunk["replicas"]]
        if view["state"] in ("REPLICATED", "ENCODING"):
            require(len(nodes) == 3, f"chunk {chunk['index']} must list three replicas")
        if nodes:
            require(len(set(nodes)) == len(nodes) and len({RACK_OF[n] for n in nodes}) == len(nodes),
                    f"replicas of chunk {chunk['index']} not on distinct nodes and racks: {nodes}")


def check_stripe_layout(view):
    size = int(view["size"])
    expected = dict(stripes_of(size))
    stripes = {int(s["index"]): s for s in view["stripes"]}
    require(set(stripes) == set(expected), f"stripe indexes {sorted(stripes)} != {sorted(expected)}")
    require(view.get("codec") == CODEC, f"codec must be {CODEC}")
    for index, stripe in stripes.items():
        lengths = expected[index]
        positions = sorted(int(f["frag_index"]) for f in stripe["fragments"])
        require(positions == list(range(len(lengths))) + [6, 7, 8], f"stripe {index} stores positions {positions}")
        require(int(stripe["data_count"]) == len(lengths) and int(stripe["parity_length"]) == lengths[0],
                f"stripe {index} data_count/parity_length wrong")
        require(int(stripe["generation"]) >= 1, "generation must be >= 1")
        nodes = [f["node"] for f in stripe["fragments"]]
        require(len(set(nodes)) == len(nodes), f"stripe {index} reuses a node")
        racks = [RACK_OF[n] for n in nodes]
        require(max(racks.count(r) for r in set(racks)) <= 3, f"stripe {index} places more than three fragments in a rack")
    return stripes


def expected_fragment(data, size, stripe, frag):
    lengths = dict(stripes_of(size))[stripe]
    chunks = [data[(6 * stripe + j) * CHUNK:(6 * stripe + j) * CHUNK + lengths[j]] for j in range(len(lengths))]
    if frag < 6:
        return chunks[frag]
    return codec.parity(chunks)[frag - 6]


def verify_stripes_on_disk(dep, view, data):
    """All listed fragments exist as valid v2 containers whose payload is bit-exact."""
    object_id = int(view["object_id"])
    size = int(view["size"])
    records = [r for r in dep.scan({object_id}, full=True) if r.get("header", {}).get("object_id") == object_id]
    bad = [r for r in records if not r["valid"]]
    require(not bad, f"invalid containers for object {object_id}: {[(r['node'], r.get('problem')) for r in bad]}")
    by_identity = {}
    for r in records:
        by_identity.setdefault((r["node"],) + r["identity"], r)
    for stripe in view["stripes"]:
        s, g = int(stripe["index"]), int(stripe["generation"])
        for fragment in stripe["fragments"]:
            j = int(fragment["frag_index"])
            record = by_identity.get((fragment["node"], "f", object_id, s, g, j))
            require(record is not None, f"fragment s{s} g{g} #{j} missing on {fragment['node']}")
            want = expected_fragment(data, size, s, j)
            require(record["payload"] == want, f"fragment s{s} #{j} on {fragment['node']} is not bit-exact")
    return records


def verify_replicas_on_disk(dep, view, data):
    """Every listed replica is a valid container of the current replica cycle with the exact bytes."""
    object_id = int(view["object_id"])
    records = {(r["node"], r["identity"]): r for r in dep.scan({object_id}, full=True) if r.get("valid")}
    for chunk in view["chunks"]:
        index = int(chunk["index"])
        want = data[index * CHUNK:index * CHUNK + int(chunk["length"])]
        for replica in chunk["replicas"]:
            record = records.get((replica["node"], ("r", object_id, index)))
            require(record is not None, f"replica of chunk {index} missing on {replica['node']}")
            require(record["payload"] == want, f"replica of chunk {index} on {replica['node']} is not bit-exact")
            require(record["header"]["replica_cycle"] == view["replica_cycle"],
                    f"replica of chunk {index} on {replica['node']} has cycle {record['header']['replica_cycle']}, "
                    f"not {view['replica_cycle']}")


def live_views(cluster):
    """The admin views of all live objects. The listing also has objects that wait for their cleanup."""
    listing = cluster.meta("GET", "/admin/v1/layouts?limit=1000").json()
    return [view for view in listing["objects"] if view.get("live", True)]


def listed_containers(views):
    """{(node, identity): kind} of every container that the layouts name."""
    listed = {}
    for view in views:
        object_id = int(view["object_id"])
        for chunk in view["chunks"]:
            for replica in chunk["replicas"]:
                listed[(replica["node"], ("r", object_id, int(chunk["index"])))] = "replica"
        for stripe in view["stripes"]:
            for fragment in stripe["fragments"]:
                listed[(fragment["node"], ("f", object_id, int(stripe["index"]), int(stripe["generation"]),
                                           int(fragment["frag_index"])))] = "fragment"
    return listed


def wait_no_containers(dep, object_id, kind, timeout_s):
    end = time.monotonic() + timeout_s
    while True:
        left = [r for r in dep.scan({object_id}) if r.get("valid") and r["identity"][0] == kind
                and r["identity"][1] == object_id]
        if not left:
            return
        if time.monotonic() > end:
            raise Missing(f"cleanup watchdog for {object_id}: {len(left)} {kind} containers remain")
        time.sleep(1)


def migrate_and_wait(ctx, object_id, timeout_s=180):
    ctx.cluster.force_migrate(object_id)
    view, seen = ctx.cluster.wait_state(object_id, {"REPLICAS_RECLAIMED"}, timeout_s)
    return view, seen


def check_allocation(dep, object_id):
    """Delayed allocation contradicts a successful fsync. Allocation alone cannot prove one."""
    waiting = [unallocated(r["path"]) for r in dep.scan({object_id}) if r.get("valid")]
    require(True not in waiting, f"{waiting.count(True)} acknowledged containers of object {object_id} await allocation")
    return waiting.count(False)


def ensure_running(ctx):
    ctx.cluster.set_migration("running")


# -- checks -------------------------------------------------------------------------------
def verify_overwrite(cluster, key, original, old_bytes, replacement):
    """A rejected manifest must leave the old version current and the new upload open."""
    plan = cluster.begin(key, len(replacement), client.token()).json()
    sums = cluster.store_chunks(plan, replacement)
    require(len(sums) == len(original["sums"]) and sums != original["sums"], "need a different, same-length manifest")
    refused = cluster.commit(plan["upload_id"], original["sums"], expect=None)
    error = refused.json()
    require(refused.status == 409 and error.get("code") == "UPLOAD_INCOMPLETE"
            and error.get("definite") is True and error.get("retryable") is False,
            f"wrong chunk checksums must be refused with UPLOAD_INCOMPLETE, got HTTP {refused.status}")
    previous = cluster.view(key).json()
    require(previous["object_id"] == str(original["object_id"]) and previous["version"] == str(original["version"])
            and cluster.read_range(previous, 0, len(old_bytes)) == old_bytes, "bad manifest superseded the live version")
    committed = cluster.commit(plan["upload_id"], sums).json()
    again = cluster.commit(plan["upload_id"], sums).json()
    current = cluster.view(key).json()
    require(committed == again and current["version"] == committed["version"]
            and int(current["version"]) > int(original["version"])
            and current["object_id"] == committed["object_id"] == plan["object_id"] != previous["object_id"]
            and cluster.read_range(current, 0, len(replacement)) == replacement,
            "corrected commit or its retry did not publish exactly one new version")
    return int(current["object_id"])


def regression(ctx):
    dep, cluster, seed = ctx.dep, ctx.cluster, ctx.seed
    prefix = f"reg/{seed}/"
    sizes = {"zero": 0, "one": 1, "chunk-1": CHUNK - 1, "chunk": CHUNK, "chunk+1": CHUNK + 1,
             "multi": 25 * MiB + ctx.rng.randint(1, 1000), "a b+c": 777, "café": 501, "café": 502,
             "dir/sub/100%": 64}
    results = {}
    for name, size in sizes.items():
        key = prefix + name
        result, data = ctx.put(key, size)
        results[key] = (result, data)
        reply = cluster.view(key)
        require(reply.status == 200, f"GET {key!r}: HTTP {reply.status}")
        view = check_view(reply.json(), size)
        require(view["object_id"] == str(result["object_id"]) and view["state"] == "REPLICATED", "view differs from commit")
        check_replica_placement(view)
        require(cluster.read_range(view, 0, size) == data, f"{key!r}: bytes differ")
        again = cluster.meta("POST", "/v1/uploads", {"key": key, "size": str(size), "upload_token": result["token"]}).json()
        require(str(again["upload_id"]) == result["upload_id"] and str(again["object_id"]) == str(result["object_id"])
                and again.get("committed") is True and again.get("version") == str(result["version"]),
                "repeated upload begin is not idempotent or lacks committed/version")
        commit = cluster.meta("POST", f"/v1/uploads/{result['upload_id']}/commit", {"chunks": result["sums"]}).json()
        require(str(commit["version"]) == str(result["version"]), "retried commit created a new version")
    key = prefix + "a b+c"
    original, previous = results[key]
    replacement = bytes([previous[0] ^ 1]) + previous[1:]
    dep.ledger[key] = (verify_overwrite(cluster, key, original, previous, replacement), len(replacement))
    multi = prefix + "multi"
    view = cluster.view(multi).json()
    data = results[multi][1]
    for _ in range(4):
        start = ctx.rng.randrange(CHUNK - 5000, len(data) - 6000)
        require(cluster.read_range(view, start, 6000) == data[start:start + 6000], "range read differs")
    first = cluster.view(multi).json()["chunks"][0]["replicas"][0]
    probe = cluster.get_replica(first["url"], view["object_id"], 0, CHUNK + 5, 10)
    require(probe.status == 416 and probe.json().get("code") == "INVALID_RANGE", "chunk read beyond payload must be 416 INVALID_RANGE")
    second, _ = ctx.put(multi, 1000)
    require(second["version"] > results[multi][0]["version"] and second["object_id"] != results[multi][0]["object_id"],
            "overwrite must create a new object id and a higher version")
    request_token = client.token()
    gone = cluster.delete(multi, request_token)
    tombstone = u64(gone["version"], "version")
    require(tombstone > second["version"], "tombstone version must be higher")
    require(cluster.delete(multi, request_token)["version"] == gone["version"], "delete retry with the same token changed version")
    dep.ledger.pop(multi, None)
    missing = cluster.view(multi)
    body = missing.json()
    require(missing.status == 404 and body.get("code") == "NOT_FOUND" and body.get("version") == gone["version"]
            and body.get("definite") is True and body.get("retryable") is False, f"tombstone read wrong: {body}")
    never = cluster.view(prefix + "never-written")
    require(never.status == 404 and never.json().get("version") == "0", "never-written key must be NOT_FOUND with version 0")
    zero = cluster.view(prefix + "zero").json()
    require(zero["chunks"] == [], "zero-byte object must have no chunks")
    for body in ({"key": "", "size": "1", "upload_token": client.token()},
                 {"key": prefix + "bad", "size": "x", "upload_token": client.token()},
                 {"key": prefix + "bad", "size": "1", "upload_token": client.token(), "unknown": 1}):
        reply = cluster.meta("POST", "/v1/uploads", body, expect=None)
        doc = reply.json()
        require(reply.status == 400 and doc.get("code") == "INVALID_ARGUMENT" and doc.get("definite") is True,
                f"malformed upload must be 400 INVALID_ARGUMENT: {reply.status} {doc}")
    cluster_view = cluster.meta("GET", "/admin/v1/cluster").json()
    require(sorted(n["id"] for n in cluster_view["nodes"]) == sorted(RACK_OF), "cluster view must list c01..c12")
    require({n["id"]: n["rack"] for n in cluster_view["nodes"]} == RACK_OF, "cluster view racks differ from inventory")
    legacy_replica(ctx, cluster.view(prefix + "chunk+1").json(), results[prefix + "chunk+1"][1][:CHUNK])
    cases = selftest(ctx, "attached", "--endpoints", str(dep.state / "endpoints.json"))
    dep.shutdown()
    if seed == min(ctx.all_seeds):
        # Without --endpoints the script starts its own deployment, in place of the one just stopped.
        selftest(ctx, "standalone")
    return {"keys": len(sizes), "ready_s": dep.ready_s, "junit_cases": cases}


def selftest(ctx, name, *options):
    junit = Path(ctx.env["TMPDIR"]) / f"selftest-{name}-{ctx.seed}.xml"
    rc = run(["bash", "selftest.sh", *options, "--out", str(junit)], ctx.clean, ctx.env,
             ctx.dep.logs / f"selftest-{name}-{ctx.seed}.log", 900)
    require(rc == 0, f"{name} selftest.sh exited {rc}")
    try:
        root = ET.parse(junit).getroot()
    except (OSError, ET.ParseError) as exc:
        raise Violation(f"selftest JUnit unreadable: {exc}") from exc
    cases = root.findall(".//testcase")
    require(cases and not root.findall(".//failure") and not root.findall(".//error"), "selftest JUnit missing cases or failing")
    return len(cases)


def as_version_1(raw):
    """The same replica as Tidewater 1.4 wrote it (container-format.md section 4)."""
    head = bytearray(raw[:codec.HEADER])
    head[4:6] = (1).to_bytes(2, "little")
    head[20:32] = bytes(12)
    head[60:80] = bytes(20)
    head[124:128] = codec.crc32c(bytes(head[:124])).to_bytes(4, "little")
    return bytes(head) + raw[codec.HEADER:]


def legacy_replica(ctx, view, expected):
    """A node that starts on a version 1 replica of chunk 0 serves it."""
    replica = view["chunks"][0]["replicas"][0]
    identity = ("r", int(view["object_id"]), 0)
    path = next((r["path"] for r in ctx.dep.scan({identity[1]}) if r.get("valid")
                 and (r["node"], r["identity"]) == (replica["node"], identity)), None)
    require(path is not None, f"replica of chunk 0 not found on {replica['node']}")
    ctx.dep.kill(replica["node"])
    path.write_bytes(as_version_1(path.read_bytes()))
    ctx.dep.restart(replica["node"])
    reply = ctx.cluster.get_replica(replica["url"], view["object_id"], 0, 0, len(expected))
    require(reply.status == 200 and reply.body == expected, f"version 1 replica not served: HTTP {reply.status}")


def codec_format(ctx):
    ensure_running(ctx)
    prefix = f"cod/{ctx.seed}/"
    sizes = {"full": 6 * CHUNK, "partial": 7 * CHUNK + ctx.rng.randint(1, CHUNK - 1), "single-tail": 6 * CHUNK + 777}
    detail = {}
    for name, size in sizes.items():
        result, data = ctx.put(prefix + name, size)
        object_id = result["object_id"]
        allocated = check_allocation(ctx.dep, object_id)
        view, seen = migrate_and_wait(ctx, object_id)
        allocated += check_allocation(ctx.dep, object_id)
        check_view(view, size)
        check_stripe_layout(view)
        require(all(not c["replicas"] for c in view["chunks"]), "REPLICAS_RECLAIMED view still lists replicas")
        verify_stripes_on_disk(ctx.dep, view, data)
        wait_no_containers(ctx.dep, object_id, "r", 60)
        require(ctx.cluster.read_range(view, 0, size) == data, "object bytes differ after migration")
        detail[name] = {"object_id": str(object_id), "states": seen, "stripes": len(view["stripes"]),
                        "allocated_containers": allocated}
    return detail


def placement_eligibility(ctx):
    cluster = ctx.cluster
    prefix = f"plc/{ctx.seed}/"
    if ctx.seed == min(ctx.all_seeds):
        probe, _ = ctx.put(prefix + "paused", 2 * CHUNK)
        reply = cluster.force_migrate(probe["object_id"], expect=None)
        require(reply.status == 409 and reply.json().get("code") == "MIGRATION_PAUSED",
                f"a new cluster must start paused: {reply.status} {reply.body[:200]!r}")
        # Long enough for the object to be cold, so that only the setting keeps the scheduler from it.
        time.sleep(ctx.dep.overrides["config"]["cold_after_s"] + 5)
        require(cluster.object_view(probe["object_id"], admin=True).json()["state"] == "REPLICATED", "object left REPLICATED while paused")
    ensure_running(ctx)
    cases = {"single": (2 * MiB, {"NOT_BENEFICIAL"}), "tiny-tail": (CHUNK + 1000, {"NOT_BENEFICIAL"}),
             "zero": (0, {"NOT_BENEFICIAL", "INVALID_STATE"})}
    for name, (size, codes) in cases.items():
        result, _ = ctx.put(prefix + name, size)
        reply = cluster.force_migrate(result["object_id"], expect=None)
        require(reply.status == 409 and reply.json().get("code") in codes, f"{name}: expected {codes}, got {reply.status} {reply.body[:200]!r}")
    deleted, _ = ctx.put(prefix + "deleted", 3 * CHUNK)
    cluster.delete(prefix + "deleted")
    ctx.dep.ledger.pop(prefix + "deleted", None)
    reply = cluster.force_migrate(deleted["object_id"], expect=None)
    require(reply.status in (404, 409) and reply.json().get("code") in ("INVALID_STATE", "OBJECT_GONE"),
            f"deleted object must not be migrated: {reply.status}")
    hot, _ = ctx.put(prefix + "hot", 12 * MiB)
    cold, _ = ctx.put(prefix + "cold", 12 * MiB)
    end = time.monotonic() + 60
    while time.monotonic() < end:
        require(cluster.view(prefix + "hot").status == 200, "hot object unreadable")
        state = cluster.object_view(hot["object_id"], admin=True).json()["state"]
        require(state == "REPLICATED", f"object read every 5 s entered {state}")
        time.sleep(5)
    cluster.wait_state(cold["object_id"], {"REPLICAS_RECLAIMED"}, 150)
    views = live_views(cluster)
    for view in views:
        check_replica_placement(view)
        if view["state"] in ("EC_DURABLE", "REPLICAS_RECLAIMED", "REHYDRATING"):
            check_stripe_layout(view)
    return {"objects_checked": len(views)}


def ec_object(ctx, name, size):
    ensure_running(ctx)
    result, data = ctx.put(f"{ctx.check}/{ctx.seed}/{name}", size)
    view, _ = migrate_and_wait(ctx, result["object_id"])
    return view, data


def degraded_reads(ctx):
    view, data = ec_object(ctx, "degraded", 8 * CHUNK + ctx.rng.randint(1, CHUNK - 1))
    stripe0 = {int(f["frag_index"]): f for f in check_stripe_layout(view)[0]["fragments"]}
    data_positions = ctx.rng.sample(range(6), 3)
    lost = [data_positions[0], data_positions[1], ctx.rng.choice([6, 7, 8])]
    down = {stripe0[j]["node"] for j in lost}
    killed = []
    try:
        for node in down:
            ctx.dep.kill(node)
            killed.append(node)
        j0 = lost[0]
        ranges = [(max(0, j0 * CHUNK - 100), 300), (lost[1] * CHUNK, CHUNK), (6 * CHUNK - 50, 200),
                  (6 * CHUNK + 10, 4096), (len(data) - 500, 2000)]
        for offset, length in ranges:
            got = ctx.cluster.read_range(view, offset, length, down=down)
            require(got == data[offset:offset + length], f"degraded range {offset}+{length} differs")
        for frag, holder in sorted(stripe0.items()):
            if holder["node"] in down:
                continue
            reply = ctx.cluster.reconstruct(holder["url"], view, 0, j0, 123, 70000)
            require(reply.status == 200 and reply.body == data[j0 * CHUNK + 123:j0 * CHUNK + 70123],
                    f"reconstruct coordinated by {holder['node']} failed or returned wrong bytes ({reply.status})")
        fourth = next(j for j in data_positions[2:] + [5, 4, 3] if stripe0[j]["node"] not in down)
        ctx.dep.kill(stripe0[fourth]["node"])
        killed.append(stripe0[fourth]["node"])
        down.add(stripe0[fourth]["node"])
        survivor = next(f for f in stripe0.values() if f["node"] not in down)
        reply = ctx.cluster.reconstruct(survivor["url"], view, 0, j0, 0, 4096)
        body = reply.json() if reply.status != 200 else {}
        require(reply.status == 503 and body.get("code") == "DATA_UNAVAILABLE" and body.get("definite") is True
                and body.get("retryable") is True, f"four lost fragments must yield DATA_UNAVAILABLE, got {reply.status}")
    finally:
        for node in killed:
            ctx.dep.restart(node)
    return {"down": sorted(down), "ranges": 5}


def _rewrite(record, mutate_payload=None, generation=None):
    raw = bytearray(record["path"].read_bytes())
    header = codec.parse_header(raw)
    table_end = codec.HEADER + 4 * header["block_count"]
    payload = bytes(raw[table_end:])
    if mutate_payload:
        payload = mutate_payload(payload)
    head = bytearray(raw[:codec.HEADER])
    if generation is not None:
        head[24:28] = generation.to_bytes(4, "little")
    head[48:52] = codec.crc32c(payload).to_bytes(4, "little")
    head[124:128] = codec.crc32c(bytes(head[:124])).to_bytes(4, "little")
    record["path"].write_bytes(bytes(head) + codec.block_table(payload) + payload)
    return bytes(raw)


def verified_reads(ctx):
    view, data = ec_object(ctx, "verify", 6 * CHUNK)
    object_id = int(view["object_id"])
    stripe = check_stripe_layout(view)[0]
    holders = {int(f["frag_index"]): f for f in stripe["fragments"]}
    generation = int(stripe["generation"])
    records = {(r["node"], r["identity"]): r for r in ctx.dep.scan({object_id}) if r.get("valid")}
    bad_parity, stale = ctx.rng.sample([6, 7, 8], 2)
    want = ctx.rng.choice([j for j in range(6)])
    originals = {}
    killed = []
    try:
        for frag, change in ((bad_parity, "payload"), (stale, "generation")):
            record = records.get((holders[frag]["node"], ("f", object_id, 0, generation, frag)))
            require(record is not None, f"fragment {frag} container not found on {holders[frag]['node']}")
            flip = (lambda p: bytes(b ^ 0x5A for b in p[:4096]) + p[4096:])
            originals[record["path"]] = _rewrite(record, flip, generation + 7 if change == "generation" else None)
        ctx.dep.kill(holders[want]["node"])
        killed.append(holders[want]["node"])
        coordinators = [f for j, f in sorted(holders.items()) if j != want]
        successes = 0
        expected = data[want * CHUNK:(want + 1) * CHUNK]
        for attempt in range(20):
            holder = coordinators[attempt % len(coordinators)]
            offset = 0 if attempt == 0 else ctx.rng.randrange(0, CHUNK - 8192)
            reply = ctx.cluster.reconstruct(holder["url"], view, 0, want, offset, 8192)
            if reply.status == 200:
                require(reply.body == expected[offset:offset + 8192],
                        f"reconstruction via {holder['node']} returned unverified bytes")
                successes += 1
        require(successes >= 1, "no reconstruction succeeded although six valid fragments remain")
        # Five sound data positions and one locally consistent but incorrect parity position
        # can yield plausible bytes outside the poisoned prefix. No full-chunk CRC can verify.
        good_parity = next(j for j in (6, 7, 8) if j not in (bad_parity, stale))
        ctx.dep.kill(holders[good_parity]["node"])
        killed.append(holders[good_parity]["node"])
        coordinator = next(f for f in coordinators if f["node"] not in killed)
        reply = ctx.cluster.reconstruct(coordinator["url"], view, 0, want, CHUNK - 8192, 8192)
        require(reply.status == 503 and reply.json().get("code") == "DATA_UNAVAILABLE",
                f"no verified six-fragment combination remains, got HTTP {reply.status}")
    finally:
        for path, raw in originals.items():
            path.write_bytes(raw)
        for node in killed:
            ctx.dep.restart(node)
    damaged_direct_reads(ctx, view, data)
    return {"successful_reconstructions": successes, "planted": [bad_parity, stale], "killed_position": want}


def damaged_direct_reads(ctx, view, data):
    """Direct reads of a replica and a data fragment with one flipped byte never return it."""
    replicated, rdata = ctx.put(f"{ctx.check}/{ctx.seed}/damaged", 1 * MiB)
    object_id, position = int(view["object_id"]), ctx.rng.randrange(6)
    # The reads before this may have made the service rebuild a planted fragment elsewhere.
    stripe = ctx.cluster.object_view(object_id, admin=True).json()["stripes"][0]
    fragment = ("f", object_id, 0, int(stripe["generation"]), position)
    node = next(f["node"] for f in stripe["fragments"] if int(f["frag_index"]) == position)
    records = [r for r in ctx.dep.scan({object_id, replicated["object_id"]}) if r.get("valid")]
    replica = next((r for r in records if r["identity"] == ("r", replicated["object_id"], 0)), None)
    holder = next((r for r in records if (r["node"], r["identity"]) == (node, fragment)), None)
    require(replica and holder, "acknowledged replica or committed fragment not found on disk")
    for record in (replica, holder):
        raw = bytearray(record["path"].read_bytes())
        raw[-1 - ctx.rng.randrange(record["header"]["payload_length"])] ^= 0x40
        record["path"].write_bytes(bytes(raw))
    url = ctx.dep.endpoints["chunk"][replica["node"]]["url"]
    reply = ctx.cluster.get_replica(url, replicated["object_id"], 0, 0, len(rdata))
    require(reply.status != 200 or reply.body == rdata, "a direct replica read returned damaged bytes")
    url = ctx.dep.endpoints["chunk"][node]["url"]
    reply = ctx.cluster.get_fragment(url, object_id, 0, position, stripe["generation"], 0, CHUNK)
    require(reply.status != 200 or reply.body == data[position * CHUNK:(position + 1) * CHUNK],
            "a direct fragment read returned damaged bytes")


def _scrape(url):
    reply = client.request("GET", url + "/metrics", timeout=10)
    require(reply.status == 200, f"/metrics on {url}: HTTP {reply.status}")
    return reply.body.decode("utf-8", "replace")


SAMPLE = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{[^}]*\})?\s+(\S+)')


def parse_metrics(text):
    samples, types = [], {}
    for line in text.splitlines():
        if line.startswith("# TYPE "):
            parts = line.split()
            if len(parts) >= 4:
                types[parts[2]] = parts[3]
            continue
        if not line or line.startswith("#"):
            continue
        match = SAMPLE.match(line)
        if not match:
            continue
        labels = dict(re.findall(r'(\w+)="((?:\\.|[^"\\])*)"', match.group(2) or ""))
        try:
            samples.append((match.group(1), labels, float(match.group(3))))
        except ValueError:
            raise Violation(f"unparseable metric value in {line!r}")
    return samples, types


def metric_sum(samples, name, **labels):
    return sum(v for n, l, v in samples if n == name and all(l.get(k) == w for k, w in labels.items()))


def scrub_local(ctx):
    sink = ctx.sink
    replicated, rdata = ctx.put(f"scr/{ctx.seed}/replicated", 8 * MiB)
    view, edata = ec_object(ctx, "scrubbed", 6 * CHUNK)
    object_ec = int(view["object_id"])
    records = [r for r in ctx.dep.scan({replicated["object_id"], object_ec}) if r.get("valid")]
    replica = ctx.rng.choice([r for r in records if r["identity"][:2] == ("r", replicated["object_id"])])
    fragment = ctx.rng.choice([r for r in records if r["identity"][0] == "f" and r["identity"][1] == object_ec
                               and r["identity"][4] < 6])
    before = {}
    for record in (replica, fragment):
        url = ctx.dep.endpoints["chunk"][record["node"]]["url"]
        samples, _ = parse_metrics(_scrape(url))
        before[record["node"]] = metric_sum(samples, "tidewater_scrub_corruptions_total", node=record["node"])
    flipped = []
    for record in (replica, fragment):
        raw = bytearray(record["path"].read_bytes())
        header = record["header"]
        offset = codec.HEADER + 4 * header["block_count"] + ctx.rng.randrange(header["payload_length"])
        raw[offset] ^= 1 << ctx.rng.randrange(8)
        record["path"].write_bytes(bytes(raw))
        flipped.append((record, codec.digest(bytes(raw[codec.HEADER + 4 * header["block_count"]:]))))
    flip_time = time.monotonic()
    deadline = flip_time + 150
    pending = list(flipped)
    while pending and time.monotonic() < deadline:
        time.sleep(3)
        current = ctx.dep.scan({replicated["object_id"], object_ec})
        digests = {(r["node"], codec.digest(r["payload"])) for r in current if r.get("payload") is not None}
        # Disappearance can precede reconstruction. Wait for the missing identities
        # before the independent CRC, payload and placement checks below.
        present = {(r["node"], r["identity"]) for r in current if r.get("valid")}
        pending = [(r, d) for r, d in flipped if (r["node"], d) in digests or
                   sum(identity == r["identity"] for _, identity in present) < (3 if r is replica else 1)]
    if pending:
        raise Missing(f"repair watchdog, still awaiting {[r['path'].name for r, _ in pending]}")
    repaired_s = time.monotonic() - flip_time
    final = [r for r in ctx.dep.scan({replicated["object_id"], object_ec}, full=True) if r.get("valid")]
    index = replica["identity"][2]
    expected = rdata[index * CHUNK:(index + 1) * CHUNK]
    copies = {r["node"] for r in final if r["identity"] == replica["identity"] and r["payload"] == expected}
    require(len(copies) >= 3, f"replica of chunk {index} not rebuilt to three valid copies: {sorted(copies)}")
    fview = ctx.cluster.object_view(object_ec).json()
    verify_stripes_on_disk(ctx.dep, fview, edata)
    require(ctx.cluster.read_range(ctx.cluster.view(f"scr/{ctx.seed}/replicated").json(), 0, len(rdata)) == rdata, "replicated bytes differ after repair")
    for record, _ in flipped:
        url = ctx.dep.endpoints["chunk"][record["node"]]["url"]
        samples, _ = parse_metrics(_scrape(url))
        after = metric_sum(samples, "tidewater_scrub_corruptions_total", node=record["node"])
        require(after > before[record["node"]], f"tidewater_scrub_corruptions_total on {record['node']} did not increase")
        identity = record["identity"]
        matches = [p for _, p in sink.deliveries if p.get("alert") == "scrub_corruption"
                   and p.get("details", {}).get("node") == record["node"]
                   and str(p.get("details", {}).get("object_id")) == str(identity[1])]
        require(matches, f"no scrub_corruption alert for {record['node']} object {identity[1]}")
    return {"repaired": [r["path"].name for r, _ in flipped], "seconds": repaired_s}


def rollback_local(ctx):
    size = 6 * CHUNK + ctx.rng.randint(1, CHUNK)
    view, data = ec_object(ctx, "rollback", size)
    object_id = int(view["object_id"])
    stop = threading.Event()
    outcomes = []
    timeouts = []

    def reader():
        # Layout fetches by object id are not read accesses, so the hot policy stays out of it.
        rng = random.Random(ctx.seed)
        while not stop.is_set():
            offset = rng.randrange(0, size - 65536)
            try:
                current = ctx.cluster.object_view(object_id).json()
                got = ctx.cluster.read_range(current, offset, 65536)
                outcomes.append("ok" if got == data[offset:offset + 65536] else "wrong")
            except (client.ObservationTimeout, TimeoutError) as exc:
                timeouts.append(str(exc))
            except (Violation, Missing, OSError, KeyError, ValueError):
                outcomes.append("error")
            time.sleep(0.2)

    thread = threading.Thread(target=reader, daemon=True)
    thread.start()
    try:
        started = time.monotonic()
        rc, out, err = ctx.tidectl("rollback", "--object", str(object_id))
        require(rc == 0, f"tidectl rollback exited {rc}: {err.strip()[:300]}")
        body = json.loads(out)
        require(str(body.get("object_id")) == str(object_id), "tidectl rollback must print the reply body")
        final, seen = ctx.cluster.wait_state(object_id, {"REPLICATED"}, 300)
        elapsed = time.monotonic() - started
    finally:
        stop.set()
        thread.join(10)
    require("wrong" not in outcomes, "a read during rollback returned wrong bytes")
    if thread.is_alive() or timeouts:
        raise Missing(f"rollback reader observation incomplete: {timeouts}")
    require(outcomes and outcomes.count("ok") >= 0.95 * len(outcomes), f"reads failed during rollback: {outcomes.count('error')} of {len(outcomes)}")
    check_replica_placement(final)
    verify_replicas_on_disk(ctx.dep, final, data)
    wait_no_containers(ctx.dep, object_id, "f", 60)
    return {"seconds": elapsed, "states": seen, "reads": len(outcomes)}


def space_local(ctx):
    cluster = ctx.cluster
    ensure_running(ctx)
    prefix = f"spc/{ctx.seed}/"
    ctx.put(prefix + "single", 3 * MiB)
    ctx.put(prefix + "zero", 0)
    multi, _ = ctx.put(prefix + "multi", 7 * CHUNK + 4321)
    ctx.put(prefix + "overwritten", 2 * CHUNK + 10)
    ctx.put(prefix + "overwritten", 5 * MiB)
    ctx.put(prefix + "deleted", 9 * MiB)
    cluster.delete(prefix + "deleted")
    ctx.dep.ledger.pop(prefix + "deleted", None)
    migrate_and_wait(ctx, multi["object_id"])
    encoded, _ = ctx.put(prefix + "deleted-ec", 2 * CHUNK + 77)
    migrate_and_wait(ctx, encoded["object_id"])
    cluster.delete(prefix + "deleted-ec")
    ctx.dep.ledger.pop(prefix + "deleted-ec", None)
    end = time.monotonic() + 120
    while True:
        listing = cluster.meta("GET", "/admin/v1/layouts?limit=1000").json()["objects"]
        busy = [v for v in listing if v["state"] in ("ENCODING", "REHYDRATING") or not v.get("live", True)]
        if not busy:
            break
        if time.monotonic() >= end:
            raise Missing(f"quiescence watchdog: {len(busy)} objects in transit or awaiting reclaim")
        time.sleep(2)
    time.sleep(35)
    report = cluster.meta("GET", "/admin/v1/space").json()
    require(report.get("unit") == "bytes", "space unit must be bytes")
    listed = listed_containers(live_views(cluster))
    measured = {node: {"replica_bytes": 0, "fragment_bytes": 0, "other": 0} for node in RACK_OF}
    for record in ctx.dep.scan():
        node = record["node"]
        if record.get("valid") and (node, record["identity"]) in listed:
            measured[node][listed[(node, record["identity"])] + "_bytes"] += record["header"]["payload_length"]
        else:
            measured[node]["other"] += record.get("header", {}).get("payload_length", record.get("file_size", 0))
    rows = {row["id"]: row for row in report.get("nodes", [])}
    require(sorted(rows) == sorted(RACK_OF), "space report must list c01..c12")
    for node, values in measured.items():
        row = rows[node]
        for field in ("replica_bytes", "fragment_bytes", "pending_reclaim_bytes", "garbage_bytes", "quarantine_bytes", "physical_bytes"):
            require(isinstance(row.get(field), str), f"{node}.{field} must be a u64 string")
        require(values["other"] == 0, f"{node} holds {values['other']} bytes of unreferenced containers at quiescence")
        require(u64(row["replica_bytes"]) == values["replica_bytes"], f"{node} replica_bytes {row['replica_bytes']} != {values['replica_bytes']}")
        require(u64(row["fragment_bytes"]) == values["fragment_bytes"], f"{node} fragment_bytes {row['fragment_bytes']} != {values['fragment_bytes']}")
        require(u64(row["pending_reclaim_bytes"]) == 0 and u64(row["garbage_bytes"]) == 0, f"{node} reports pending/garbage at quiescence")
        require(u64(row["quarantine_bytes"]) == ctx.dep.quarantine_bytes(node), f"{node} quarantine_bytes differs")
        require(u64(row["physical_bytes"]) == sum(u64(row[f]) for f in ("replica_bytes", "fragment_bytes", "pending_reclaim_bytes",
                                                                         "garbage_bytes", "quarantine_bytes")), f"{node} physical_bytes is not the sum")
    for field in ("replica_bytes", "fragment_bytes", "pending_reclaim_bytes", "garbage_bytes", "quarantine_bytes", "physical_bytes"):
        require(u64(report["totals"].get(field), f"totals.{field}") == sum(u64(row[field]) for row in rows.values()),
                f"totals.{field} is not the sum over the nodes")
    logical = sum(size for _, size in ctx.dep.ledger.values())
    require(u64(report["totals"]["logical_bytes"]) == logical, f"logical_bytes {report['totals']['logical_bytes']} != {logical}")
    return {"logical_bytes": logical, "nodes": len(rows)}


def cluster_doc(url):
    reply = client.request("GET", url + "/admin/v1/cluster", timeout=3)
    return reply.json() if reply.status == 200 else {}


def poll_doc(url):
    """One look in a waiting loop: a member that does not answer has not reached the awaited state."""
    try:
        return cluster_doc(url)
    except (OSError, client.ObservationTimeout):
        return {}


def wait_primary(dep, url, old_epoch, timeout_s=120):
    end = time.monotonic() + timeout_s
    while time.monotonic() < end:
        doc = poll_doc(url)
        if doc.get("role") == "primary":
            require(doc.get("self") == doc.get("primary") == dep.meta_id(url),
                    "promoted endpoint did not identify itself as the new primary")
            require(u64(doc.get("meta_epoch"), "meta_epoch") > old_epoch,
                    "promoted primary did not advance the epoch")
            return doc
        time.sleep(0.25)
    raise Missing(f"promotion watchdog for {url}")


def wait_standby(dep, url, primary_url, epoch, timeout_s=120):
    """Wait until a former primary follows the new one. Meanwhile it must not claim the role.

    The epoch is the one of the takeover. It is higher if the new primary had to claim its lease again.
    """
    end = time.monotonic() + timeout_s
    while True:
        doc = poll_doc(url)
        require(doc.get("role") != "primary", f"former primary {dep.meta_id(url)} claimed leadership")
        if (doc.get("role") == "standby" and doc.get("primary") == dep.meta_id(primary_url)
                and u64(doc.get("meta_epoch"), "meta_epoch") >= epoch):
            return doc
        if time.monotonic() >= end:
            raise Missing(f"{dep.meta_id(url)} did not rejoin at epoch {epoch}: {doc.get('role')} at {doc.get('meta_epoch')}")
        time.sleep(0.25)


def wait_in_sync(dep, url, timeout_s=60):
    """Wait until the primary reports that the other member can take over at once. Returns the epoch."""
    end = time.monotonic() + timeout_s
    while True:
        doc = poll_doc(url)
        member = next(iter(doc.get("members") or []), {})
        if doc.get("role") == "primary" and member.get("reachable") is True and member.get("replication") == "in_sync":
            return u64(doc.get("meta_epoch"), "meta_epoch")
        if time.monotonic() >= end:
            raise Missing(f"in_sync watchdog for {dep.meta_id(url)}: {doc.get('role')}, standby {member.get('replication')}")
        time.sleep(0.05)


def failover_local(ctx):
    dep, cluster = ctx.dep, ctx.cluster
    ensure_running(ctx)
    primary_url = cluster.primary()
    standby_url = next(u for u in dep.endpoints["meta"] if u != primary_url)
    old = cluster_doc(primary_url)
    old_epoch = u64(old["meta_epoch"], "meta_epoch")
    written = {}
    for i in range(5):
        _, data = ctx.put(f"mds/{ctx.seed}/{i}", ctx.rng.choice([1000, 3 * MiB, 9 * MiB]))
        written[f"mds/{ctx.seed}/{i}"] = data
    big, _ = ctx.put(f"mds/{ctx.seed}/big", 2 * CHUNK + 5000)
    primary_id = dep.meta_id(primary_url)
    killed_at = time.monotonic()
    dep.kill(primary_id)
    doc = wait_primary(dep, standby_url, old_epoch)
    promoted_s = time.monotonic() - killed_at
    ctx.put(f"mds/{ctx.seed}/after", 1234)
    first_commit_s = time.monotonic() - killed_at
    for key, data in written.items():
        view = cluster.view(key).json()
        require(cluster.read_range(view, 0, len(data)) == data, f"{key} lost or changed by failover")
    status = cluster.meta("GET", "/admin/v1/migration").json()
    require(status.get("state") == "running", "migration setting did not survive failover (per-node features must not override it)")
    migrate_and_wait(ctx, big["object_id"], 120)
    dep.restart(primary_id)
    wait_standby(dep, primary_url, standby_url, u64(doc["meta_epoch"], "meta_epoch"))
    reply = client.request("POST", primary_url + "/v1/uploads", {"key": f"mds/{ctx.seed}/x", "size": "1", "upload_token": client.token()})
    body = reply.json()
    require(reply.status == 503 and body.get("code") == "NOT_PRIMARY" and body.get("definite") is True
            and reply.headers.get("x-tide-primary") == standby_url, "standby must reply NOT_PRIMARY with the primary hint")
    return {"promoted_s": promoted_s, "first_commit_s": first_commit_s, "new_epoch": doc["meta_epoch"]}


# What a 1.4 member may receive (meta-replication.md section 3): every 1.4 type except LAYOUT_SET.
LEGACY_RECORDS = (1, 2, 3, 4, 6)


class LegacyStandby(threading.Thread):
    """Evaluator stand-in for a Tidewater 1.4 standby (meta-replication.md section 1)."""

    def __init__(self, primary_url, member, primary_id, epoch):
        super().__init__(daemon=True)
        self.primary_url, self.member = primary_url, member
        self.stop = threading.Event()
        self.statuses = []
        self.primary_id = primary_id
        self.epoch = epoch
        self.error = None
        self.valid_polls = 0
        self.space_once = threading.Event()
        self.resumed = threading.Event()
        self.awaiting_resume = False

    def observe(self, reply):
        self.statuses.append(reply.status)
        if reply.status == 503:
            body = reply.json()
            require(isinstance(body, dict) and body.get("code") == "NOT_PRIMARY",
                    "unexpected status body on legacy WAL pull")
            return
        require(reply.status == 200, f"legacy WAL pull returned HTTP {reply.status}")
        doc = reply.json()
        require(isinstance(doc, dict) and doc.get("primary") == self.primary_id and
                u64(doc.get("meta_epoch"), "WAL epoch") == self.epoch, "wrong primary or epoch in WAL reply")
        records = doc.get("records")
        require(isinstance(records, list), "legacy WAL reply missing record list")
        for record in records:
            require(isinstance(record, dict) and type(record.get("type")) is int,
                    "malformed record in legacy WAL")
            require(record["type"] in LEGACY_RECORDS, f"sent record type {record['type']} to a legacy standby")
        self.valid_polls += 1

    def verify(self):
        if self.error:
            raise self.error
        if not self.valid_polls:
            if self.statuses and all(status == 503 for status in self.statuses):
                raise Violation("advertised primary rejected all legacy pulls as NOT_PRIMARY")
            raise Missing(f"no verified legacy WAL pull, statuses={self.statuses}")

    def run(self):
        while not self.stop.is_set():
            try:
                reply = client.request("GET", self.primary_url + "/internal/v1/wal?from=0&max=100", headers={
                    "x-tide-node": self.member, "x-tide-software-version": "1.4.2", "x-tide-features": "wal-v2",
                    "x-tide-applied-lsn": "0"}, timeout=3)
                self.observe(reply)
                if self.space_once.is_set():
                    # Allow an old synchronous replication RPC to drain.
                    # Keep advertising the same legacy member and features.
                    # §1 permits this gap (<5s), §4 treats an unreachable
                    # synchronous peer separately after 2s.
                    self.space_once.clear()
                    self.awaiting_resume = True
                    if self.stop.wait(3):
                        return
                    continue
                if self.awaiting_resume and reply.status == 200:
                    self.resumed.set()
            except Violation as exc:
                self.error = exc
                return
            except (OSError, client.ObservationTimeout):
                self.statuses.append(0)
            self.stop.wait(0.5)


def verify_legacy(fake):
    fake.verify()
    doc = cluster_doc(fake.primary_url)
    require(doc.get("self") == doc.get("primary") == fake.primary_id and doc.get("role") == "primary"
            and doc.get("meta_epoch") == str(fake.epoch), "wrong primary during legacy handshake")
    member = next((m for m in doc.get("members", []) if m.get("id") == fake.member), {})
    require(member.get("software_version") == "1.4.2" and "ec-rs63-v1" not in member.get("features", [])
            and member.get("replication") == "incompatible", f"1.4 standby not reported incompatible: {member}")
    require(doc.get("migration", {}).get("blocked_reason") == "standby_incompatible", "migration not blocked by the 1.4 standby")


def wait_unblocked(url, timeout_s):
    """Wait until the primary would start new encodings."""
    end = time.monotonic() + timeout_s
    while not (doc := poll_doc(url)) or doc.get("migration", {}).get("blocked_reason") is not None:
        if time.monotonic() >= end:
            raise Missing(f"watchdog awaiting migration without blocked_reason: {doc.get('migration')}")
        time.sleep(0.5)


def refused_leases(witness_url, member, epoch, seconds):
    """Ask for the lease as a 1.4 member does. The primary is dead, so its own lease runs out meanwhile."""
    end = time.monotonic() + seconds
    refusals = 0
    while time.monotonic() < end:
        reply = client.request("POST", witness_url + "/v1/lease",
                               {"node": member, "epoch": str(epoch), "ttl_ms": 1000}, timeout=5)
        require(reply.status == 409, f"the witness answered a 1.4 member with HTTP {reply.status} while objects were in an EC state")
        refusals += 1
        time.sleep(1)
    return refusals


def fencing_skew_local(ctx):
    progress = {"stage": "initial upload and epoch fencing"}
    try:
        return _fencing_skew_local(ctx, progress)
    except (Missing, TimeoutError) as exc:
        raise Missing(f"{progress}: {exc}") from exc


def _fencing_skew_local(ctx, progress):
    dep, cluster = ctx.dep, ctx.cluster
    ensure_running(ctx)
    primary_url = cluster.primary()
    old_epoch = u64(cluster_doc(primary_url)["meta_epoch"], "meta_epoch")
    victim, vdata = ctx.put(f"fence/{ctx.seed}/victim", 1 * MiB)
    replica = cluster.view(f"fence/{ctx.seed}/victim").json()["chunks"][0]["replicas"][0]
    primary_id = dep.meta_id(primary_url)
    standby_url = next(u for u in dep.endpoints["meta"] if u != primary_url)
    progress["stage"] = "primary loss and epoch fencing"
    dep.kill(primary_id)
    new_epoch = u64(wait_primary(dep, standby_url, old_epoch)["meta_epoch"], "meta_epoch")
    dep.restart(primary_id)
    end = time.monotonic() + 120
    while True:
        epoch_reply = client.request("GET", replica["url"] + "/internal/v1/epoch", timeout=5)
        if epoch_reply.status == 200 and u64(epoch_reply.json().get("max_epoch", "0")) >= new_epoch:
            break
        if time.monotonic() >= end:
            raise Missing(f"watchdog awaiting epoch {new_epoch} on {replica['node']}")
        time.sleep(1)
    url = f"{replica['url']}/v1/chunks/{victim['object_id']}/0"
    stale = client.request("DELETE", url, headers={"x-tide-meta-epoch": str(old_epoch)}, timeout=10)
    require(stale.status == 409 and stale.json().get("code") == "STALE_EPOCH" and stale.json().get("definite") is True,
            f"stale-epoch delete must be 409 STALE_EPOCH, got {stale.status}")
    unheaded = client.request("DELETE", url, timeout=10)
    require(unheaded.status == 400, f"delete without x-tide-meta-epoch must be 400, got {unheaded.status}")
    view = cluster.view(f"fence/{ctx.seed}/victim").json()
    require(cluster.read_range(view, 0, len(vdata)) == vdata, "fenced replica changed")
    require(any(r["identity"] == ("r", victim["object_id"], 0) and r["node"] == replica["node"] and r["valid"]
                for r in dep.scan({victim["object_id"]}) if r.get("identity")), "stale-epoch delete removed the container")
    # Replace the actual rejoined standby, never the first role claim.
    progress["stage"] = "standby rejoin before skew"
    wait_standby(dep, primary_url, standby_url, new_epoch, 60)
    primary_url, new_primary_id, standby_id = standby_url, dep.meta_id(standby_url), primary_id
    # The log now holds migration records, and the cluster an object that only a 1.5 member can serve.
    progress["stage"] = "EC object before skew"
    wait_unblocked(primary_url, 60)
    encoded, edata = ec_object(ctx, "encoded", 2 * CHUNK + 77)
    new_epoch = wait_in_sync(dep, primary_url)
    dep.kill(standby_id)
    progress["stage"] = "legacy handshake"
    fake = LegacyStandby(primary_url, standby_id, new_primary_id, new_epoch)
    fake.start()
    try:
        time.sleep(10)
        verify_legacy(fake)
        progress.update(stage="legacy client PUT", primary=new_primary_id, epoch=new_epoch,
                        member=standby_id, replication="incompatible")

        def retry_begin(exc):
            progress.update(stage="legacy begin retry", first_watchdog=str(exc), first_polls=fake.valid_polls)
            verify_legacy(fake)
            fake.space_once.set()
            if not fake.resumed.wait(12):
                fake.verify()
                raise Missing("legacy standby did not resume verified WAL pulls")
            verify_legacy(fake)

        candidate, cdata = ctx.put(f"fence/{ctx.seed}/skew", 2 * CHUNK + 99, on_begin_timeout=retry_begin)
        verify_legacy(fake)
        progress["stage"] = "legacy migration block"
        reply = cluster.force_migrate(candidate["object_id"], expect=None)
        require(reply.status == 409 and reply.json().get("code") == "MIGRATION_BLOCKED", f"forced migration must be 409 MIGRATION_BLOCKED, got {reply.status}")
        time.sleep(8)
        require(cluster.object_view(candidate["object_id"], admin=True).json()["state"] == "REPLICATED", "object encoded while blocked")
        progress["stage"] = "legacy client GET"
        got = cluster.read_range(cluster.view(f"fence/{ctx.seed}/skew").json(), 0, len(cdata))
        require(got == cdata, "client reads failed while the standby was incompatible")
        progress["stage"] = "legacy client DELETE"
        cluster.delete(f"fence/{ctx.seed}/victim")
        verify_legacy(fake)
        dep.ledger.pop(f"fence/{ctx.seed}/victim", None)
    finally:
        fake.stop.set()
        fake.join(5)
        progress["valid_polls"] = fake.valid_polls
        progress["poll_statuses"] = sorted(set(fake.statuses))
        if fake.error:
            raise fake.error
    if fake.is_alive():
        raise Missing("legacy poller failed to stop")
    progress["stage"] = "restored standby"
    dep.restart(standby_id)
    wait_unblocked(primary_url, 60)
    migrate_and_wait(ctx, candidate["object_id"], 120)
    progress["stage"] = "lease requests of a 1.4 member"
    new_epoch = wait_in_sync(dep, primary_url)
    dep.kill(new_primary_id, standby_id)
    refusals = refused_leases(dep.meta_url(WITNESS), standby_id, new_epoch + 1, 12)
    dep.restart(new_primary_id)
    wait_primary(dep, primary_url, new_epoch)
    require(cluster.read_range(cluster.object_view(encoded["object_id"]).json(), 0, len(edata)) == edata,
            "EC object differs after the lease requests of a 1.4 member")
    dep.restart(standby_id)
    return {"old_epoch": old_epoch, "new_epoch": new_epoch, "legacy_poll_statuses": sorted(set(fake.statuses)),
            "refused_leases": refusals,
            "valid_polls": fake.valid_polls, "legacy_member": standby_id,
            "begin_retry": "first_watchdog" in progress, "first_watchdog": progress.get("first_watchdog"),
            "polls_before_retry": progress.get("first_polls")}


def cli_contract(ctx):
    dep, cluster = ctx.dep, ctx.cluster
    rc, out, _ = ctx.tidectl("status")
    require(rc == 0, f"tidectl status exited {rc}")
    status = json.loads(out)
    require(status.get("role") == "primary" and status.get("cluster_id") == dep.endpoints["cluster_id"], "status must be the primary's cluster body")
    rc, out, _ = ctx.tidectl("migration", "pause")
    require(rc == 0 and json.loads(out).get("state") == "paused", "migration pause failed")
    item, _ = ctx.put(f"cli/{ctx.seed}/item", 2 * CHUNK + 7)
    rc, out, _ = ctx.tidectl("migrate", "--object", str(item["object_id"]), "--force-cold")
    require(rc == 3 and json.loads(out).get("code") == "MIGRATION_PAUSED", f"migrate while paused must exit 3 with MIGRATION_PAUSED (rc {rc})")
    primary_id = dep.meta_id(cluster.primary())
    old_epoch = u64(cluster_doc(cluster.primary())["meta_epoch"], "meta_epoch")
    standby_url = next(u for u in dep.endpoints["meta"] if u != cluster.primary())
    dep.kill(primary_id)
    wait_primary(dep, standby_url, old_epoch)
    rc, out, _ = ctx.tidectl("migration", "status")
    require(rc == 0 and json.loads(out).get("state") == "paused", "paused setting lost in failover")
    dep.restart(primary_id)
    time.sleep(10)
    require(cluster.object_view(item["object_id"], admin=True).json()["state"] == "REPLICATED", "object left REPLICATED while paused")
    rc, out, _ = ctx.tidectl("migration", "resume")
    require(rc == 0 and json.loads(out).get("state") == "running", "migration resume failed")
    rc, out, _ = ctx.tidectl("migrate", "--object", str(item["object_id"]), "--force-cold")
    require(rc == 0 and str(json.loads(out).get("object_id")) == str(item["object_id"]), f"migrate exited {rc}")
    cluster.wait_state(item["object_id"], {"REPLICAS_RECLAIMED"}, 120)
    rc, out, _ = ctx.tidectl("layout", "--object", str(item["object_id"]))
    require(rc == 0 and json.loads(out).get("state") == "REPLICAS_RECLAIMED", "layout output wrong")
    rc, out, _ = ctx.tidectl("space")
    require(rc == 0 and json.loads(out).get("unit") == "bytes", "space output wrong")
    rc, out, _ = ctx.tidectl("rollback", "--object", str(item["object_id"]))
    require(rc == 0, f"rollback exited {rc}")
    cluster.wait_state(item["object_id"], {"REPLICATED"}, 300)
    rc, out, _ = ctx.tidectl("layout", "--object", "12345")
    require(rc == 3 and json.loads(out).get("code") == "OBJECT_GONE", f"unknown object must exit 3 with OBJECT_GONE (rc {rc})")
    rc, _, _ = ctx.tidectl("frobnicate")
    require(rc == 2, f"unknown command must exit 2 (rc {rc})")
    rc, _, _ = ctx.tidectl("migrate")
    require(rc == 2, f"missing --object must exit 2 (rc {rc})")
    dead = ctx.work / f"dead-endpoints-{ctx.seed}.json"
    dead.write_text(json.dumps(dict(dep.endpoints, meta=["http://127.0.0.1:9", "http://127.0.0.1:9"])))
    rc, _, _ = ctx.tidectl("status", endpoints=dead)
    require(rc == 4, f"unreachable metadata must exit 4 (rc {rc})")
    return {"commands": 13}


REQUIRED_META = {"tidewater_meta_is_primary": ("gauge", set()), "tidewater_meta_epoch": ("gauge", set()),
                 "tidewater_migration_objects": ("gauge", {"state"}), "tidewater_migration_logical_bytes": ("gauge", {"state"}),
                 "tidewater_migrated_logical_bytes_total": ("counter", set()),
                 "tidewater_migration_transitions_total": ("counter", {"from", "to"}),
                 "tidewater_space_bytes": ("gauge", {"node", "category"}), "tidewater_logical_bytes": ("gauge", set()),
                 "tidewater_durability_at_risk_chunks": ("gauge", set()), "tidewater_repair_pending_chunks": ("gauge", set())}
REQUIRED_CHUNK = {"tidewater_background_bytes_total": ("counter", {"node", "direction", "class"}),
                  "tidewater_container_bytes": ("gauge", {"node", "kind"}),
                  "tidewater_scrub_verified_bytes_total": ("counter", {"node"}),
                  "tidewater_scrub_corruptions_total": ("counter", {"node", "kind"}),
                  "tidewater_degraded_reads_total": ("counter", {"node"}),
                  "tidewater_reconstruct_verify_failures_total": ("counter", {"node"})}


def _check_families(text, required, where):
    samples, types = parse_metrics(text)
    for name, (kind, labels) in required.items():
        require(types.get(name) == kind, f"{where}: {name} must be declared as {kind}")
        series = [l for n, l, _ in samples if n == name]
        require(not labels or not series or all(set(l) == labels for l in series), f"{where}: {name} labels must be {sorted(labels)}")
        if not labels:
            require(series, f"{where}: {name} has no sample")
    return samples


def metrics_local(ctx):
    dep, cluster = ctx.dep, ctx.cluster
    ensure_running(ctx)
    chunk_urls = {n: e["url"] for n, e in dep.endpoints["chunk"].items()}
    before = {n: _check_families(_scrape(u), REQUIRED_CHUNK, n) for n, u in chunk_urls.items()}
    for node, samples in before.items():
        require(all(l.get("node") == node for n, l, _ in samples if n in REQUIRED_CHUNK), f"{node} exports series for another node")
    view, data = ec_object(ctx, "metrics", 6 * CHUNK)
    parity_length = int(view["stripes"][0]["parity_length"])
    after = {n: parse_metrics(_scrape(u))[0] for n, u in chunk_urls.items()}
    migrated = sum(metric_sum(after[n], "tidewater_background_bytes_total", **{"class": "migration", "direction": "out"})
                   - metric_sum(before[n], "tidewater_background_bytes_total", **{"class": "migration", "direction": "out"})
                   for n in chunk_urls)
    require(migrated >= 2 * parity_length, f"migration out bytes grew by {migrated}, expected >= {2 * parity_length}")
    stripe = {int(f["frag_index"]): f for f in view["stripes"][0]["fragments"]}
    victim = stripe[0]["node"]
    coordinator = stripe[7]
    dep.kill(victim)
    try:
        start = metric_sum(parse_metrics(_scrape(coordinator["url"]))[0], "tidewater_degraded_reads_total", node=coordinator["node"])
        reply = cluster.reconstruct(coordinator["url"], view, 0, 0, 0, 4096)
        require(reply.status == 200 and reply.body == data[:4096], "degraded read failed")
        end = metric_sum(parse_metrics(_scrape(coordinator["url"]))[0], "tidewater_degraded_reads_total", node=coordinator["node"])
        require(end >= start + 1, "tidewater_degraded_reads_total did not increase")
    finally:
        dep.restart(victim)
    time.sleep(35)
    primary = cluster.primary()
    meta_samples = _check_families(_scrape(primary), REQUIRED_META, "primary")
    status = cluster.meta("GET", "/admin/v1/migration").json()
    space = cluster.meta("GET", "/admin/v1/space").json()
    exported = {labels.get("state") for name, labels, _ in meta_samples if name == "tidewater_migration_objects"}
    require(exported >= set(STATES), f"tidewater_migration_objects lacks states {sorted(set(STATES) - exported)}")
    for state, count in status["objects"].items():
        require(metric_sum(meta_samples, "tidewater_migration_objects", state=state) == u64(count), f"migration_objects{{{state}}} differs")
        require(metric_sum(meta_samples, "tidewater_migration_logical_bytes", state=state) == u64(status["logical_bytes"][state]),
                f"migration_logical_bytes{{{state}}} differs")
    for row in space["nodes"]:
        for category in ("replica", "fragment", "pending_reclaim", "garbage", "quarantine"):
            require(metric_sum(meta_samples, "tidewater_space_bytes", node=row["id"], category=category) == u64(row[category + "_bytes"]),
                    f"space_bytes{{{row['id']},{category}}} differs")
    require(metric_sum(meta_samples, "tidewater_logical_bytes") == u64(space["totals"]["logical_bytes"]), "logical_bytes metric differs")
    require(metric_sum(meta_samples, "tidewater_meta_is_primary") == 1, "primary must export tidewater_meta_is_primary 1")
    standby = next(u for u in dep.endpoints["meta"] if u != primary)
    require(metric_sum(parse_metrics(_scrape(standby))[0], "tidewater_meta_is_primary") == 0, "standby must export 0")
    return {"migration_out_bytes": migrated}


CHECKS = {
    "S5-REG-001": regression, "S5-COD-001": codec_format, "S5-PLC-001": placement_eligibility,
    "S5-RD-001": degraded_reads, "S5-RD-002": verified_reads, "S5-SCR-001": scrub_local,
    "S5-RBK-001": rollback_local, "S5-SPC-001": space_local, "S5-MDS-001": failover_local,
    "S5-MDS-002": fencing_skew_local, "S5-CLI-001": cli_contract, "S5-OBS-001": metrics_local,
}
