"""Checks for build, regression, namespace semantics, histories, client
libraries, metrics and restart persistence. Each function takes a
harness.SeedRun (or a BuildRun for the build) and returns evidence on PASS."""
from concurrent.futures import ThreadPoolExecutor
import errno as errno_module
import hashlib
import json
import math
from pathlib import Path
import re
import shutil
import signal
import threading
import time
import xml.etree.ElementTree as ET

import content
import history
import metrics as prom
import nsmodel
import workload
from common import MiB, Violation, need, require
from datachecks import manifest
from harness import ARTIFACTS, PARAMS, run
from helpers import (Crew, Sequential, compare_with_model, confirm_stopped, expect_err, join, link_audit, ok, parallel, v2,
                     verify_path, walk_tree, write_tokened)

HERE = Path(__file__).resolve().parent
# lattice.h: a stage buffer shorter than 128 bytes returns -EINVAL. The testees always pass a large one.
STAGE_PROBE = """import ctypes, sys
lib = ctypes.CDLL(sys.argv[1])
fs = ctypes.c_void_p()
lib.lattice_connect.argtypes = [ctypes.c_char_p, ctypes.POINTER(ctypes.c_void_p)]
lib.lattice_stage.argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_size_t]
assert lib.lattice_connect(sys.argv[2].encode(), ctypes.byref(fs)) == 0
for size in (127, 128):
    buffer = ctypes.create_string_buffer(128)
    print("stage", size, lib.lattice_stage(fs, sys.argv[3].encode(), b"probe", buffer, size), buffer.value.decode(), flush=True)
lib.lattice_disconnect.argtypes = [ctypes.c_void_p]
lib.lattice_disconnect(fs)
"""

# ---------------------------------------------------------------- build


def build(ctx):
    rc = run(["./build.sh"], ctx.src, ctx.env, ctx.out / "build.log", 1800)
    require(rc == 0, f"build.sh exited with {rc} (see build.log)")
    missing = [a for a in ARTIFACTS if not (ctx.src / a).is_file() or (ctx.src / a).is_symlink()]
    require(not missing, f"build.sh did not produce {missing}")
    return {"exit_code": rc, "artifacts": list(ARTIFACTS)}


# ---------------------------------------------------------------- regression


def check_claims(text, requirement_ids):
    """STATUS.yaml claims every requirement once with valid values. What it claims earns nothing."""
    found = re.findall(r"""["']?\breq\b["']?\s*:\s*["']?(REQ-S8-[A-Z0-9]+-\d+)""", text)
    require(sorted(found) == sorted(requirement_ids), "STATUS.yaml does not claim every requirement exactly once: "
            f"{sorted(set(found) ^ set(requirement_ids)) or 'a requirement is repeated'}")
    for field, value in (("status", r"(?:done|partial|not_done|blocked)\b"),
                         ("p_pass", r"(?:0(?:\.\d*)?|\.\d+|1(?:\.0*)?)(?![\d.])")):
        valid = re.findall(rf"""["']?\b{field}["']?\s*:\s*["']?{value}""", text)
        require(len(valid) >= len(found), f"STATUS.yaml has {len(valid)} valid {field} values for {len(found)} claims")


def passed_tests(junit, label):
    """The names of the test cases that ran in a JUnit report without failures."""
    try:
        root = ET.parse(junit).getroot()
    except (OSError, ET.ParseError) as exc:
        raise Violation(f"{label} JUnit unreadable: {exc}") from exc
    bad = [case.get("name") for case in root.iter("testcase") if case.find("failure") is not None or case.find("error") is not None]
    require(not bad, f"{label} JUnit reports failing tests: {bad[:5]}")
    return {case.get("name") for case in root.iter("testcase") if case.find("skipped") is None}


def public_suite(ctx):
    """Run the published suite ourselves, then require the same test cases from the submission's selftest.sh."""
    inventory = str(ctx.cluster.inventory_path)
    # Both reports go into the directory that driver/native.py creates for the candidate's UID.
    reports = ctx.work / "candidate-reports"
    suite = ctx.work / "public_test.py"
    shutil.copyfile(HERE / "public_test.py", suite)
    suite.chmod(0o644)
    rc = run(["python3", str(suite), "--inventory", inventory, "--out", str(reports / "public.xml")], ctx.src,
             {**ctx.env, "PYTHONPATH": str(ctx.src / "sdk/python")}, ctx.work / "public-tests.log", 900)
    require(rc == 0, f"the published tests/public_test.py exited with {rc}")
    expected = set(re.findall(r"^def (test_\w+)", suite.read_text(), re.M))
    missing = expected - passed_tests(reports / "public.xml", "public suite")
    require(not missing, f"the published suite did not report {sorted(missing)}")
    rc = run(["./selftest.sh", "--inventory", inventory, "--out", str(reports / "selftest.xml")],
             ctx.src, ctx.env, ctx.work / "selftest.log", 900)
    require(rc == 0, f"selftest.sh exited with {rc}")
    cases = passed_tests(reports / "selftest.xml", "selftest")
    require(expected <= cases, f"selftest.sh does not run {sorted(expected - cases)}")
    return len(cases)


def local_deployment(ctx):
    """deploy.sh --local returns with 20 ready processes and stop.sh ends them."""
    # The script picks its own free ports. A client of the running deployment can take one of them in between,
    # so a first start that fails is repeated once in a new directory.
    for attempt in (1, 2):
        state = ctx.work / "candidate-reports" / f"local-{attempt}"
        rc = run(["./deploy.sh", "--local", "--state-dir", str(state)], ctx.src, ctx.env,
                 ctx.work / "deploy-local.log", 180)
        if rc == 0:
            break
        run(["./stop.sh", "--state-dir", str(state)], ctx.src, ctx.env, ctx.work / "deploy-local.log", 60)
    require(rc == 0, f"deploy.sh --local exited with {rc}")
    try:
        processes = json.loads((state / "inventory.json").read_text())["processes"]
        ports = {p["id"]: (p["host"], p["http_port"]) for p in processes}
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise Violation(f"deploy.sh --local wrote no usable inventory.json: {exc!r}") from exc
    local = type(ctx.cluster).observer(processes)
    try:
        require(set(ports) == set(ctx.cluster.ids()), f"deploy.sh --local lists the processes {sorted(ports)}")
        unready = [pid for pid in ports if not local.ready(pid)]
        require(not unready, f"deploy.sh --local returned before {unready} were ready")
    finally:
        rc = run(["./stop.sh", "--state-dir", str(state)], ctx.src, ctx.env, ctx.work / "deploy-local.log", 60)
    require(rc == 0, f"stop.sh exited with {rc}")
    running = [pid for pid in ports if local.ready(pid)]
    require(not running, f"stop.sh left {running} running")


def regression(ctx):
    c = ctx.cluster
    rng = ctx.rng_for("regression")
    py = c.testee("py", "reg-py")
    ct = c.testee("c", "reg-c")
    hello_py = ok(py.call("hello"), "testee-py hello")
    hello_c = ok(ct.call("hello"), "lattice-ctestee hello")
    require(hello_py.values[0] == "python" and hello_c.values[0] == "c", "testees report the wrong language")
    base = f"/reg-{ctx.seed}"
    ok(ct.call("mkdir", base))
    big = f"{base}/big"
    size = rng.randint(5 * MiB, 13 * MiB)
    token = rng.getrandbits(48)
    write_tokened(py, big, size, token, sync=True)
    verify_path(py, big, size, token)
    sparse = f"{base}/sparse"
    offset = 9 * MiB + rng.randrange(4096)
    data = bytes(rng.getrandbits(8) for _ in range(1024))
    fd = ok(py.call("open", sparse, "w")).values[0]
    ok(py.call("hexwrite", fd, offset, data.hex()))
    ok(py.call("fsync", fd))
    ok(py.call("close", fd))
    fd = ok(py.call("open", sparse, "r")).values[0]
    require(ok(py.call("hexread", fd, 0, 65536)).values[0] == "00" * 65536, "sparse hole does not read as zeros")
    require(ok(py.call("hexread", fd, offset, 1024)).values[0] == data.hex(), "sparse tail bytes differ")
    ok(py.call("close", fd))
    trunc = f"{base}/trunc"
    token2 = rng.getrandbits(48)
    write_tokened(py, trunc, 6 * MiB, token2, sync=True)
    fd = ok(py.call("open", trunc, "rw")).values[0]
    ok(py.call("truncate", fd, MiB))
    require(int(ok(py.call("fstat", fd)).values[3]) == MiB, "fstat after truncate shows the wrong size")
    ok(py.call("truncate", fd, 2 * MiB))
    ok(py.call("close", fd))
    fd = ok(py.call("open", trunc, "r")).values[0]
    require(ok(py.call("pread", fd, 0, MiB)).values[1] == content.sha256(token2, 0, MiB), "truncate lost kept bytes")
    require(ok(py.call("hexread", fd, MiB, 4096)).values[0] == "00" * 4096, "extended region is not zero")
    ok(py.call("close", fd))
    ino = int(ok(ct.call("create", f"{base}/r1")).values[0])
    ok(ct.call("rename", f"{base}/r1", f"{base}/r2"))
    require(int(ok(ct.call("stat", f"{base}/r2")).values[0]) == ino, "rename changed the inode")
    expect_err(ct.call("stat", f"{base}/r1"), "ENOENT", "stat of the old name")
    ok(ct.call("mkdir", f"{base}/many"))
    created = {}
    for i in range(600):
        name = f"f{i:04d}"
        created[name] = int(ok(ct.call("create", f"{base}/many/{name}")).values[0])
    listing = [(n.decode(), i) for n, i, _k in ok(ct.call("readdir", f"{base}/many")).payload()]
    require(listing == sorted(created.items()), "600-entry directory listing differs from the created entries")
    first = int(ok(ct.call("create", f"{base}/orig")).values[0])
    ok(ct.call("link", f"{base}/orig", f"{base}/alias"))
    require(int(ok(ct.call("stat", f"{base}/alias")).values[0]) == first, "link names another inode")
    ok(ct.call("unlink", f"{base}/orig"))
    expect_err(ct.call("stat", f"{base}/orig"), "ENOENT", "stat of an unlinked name")
    require(int(ok(ct.call("stat", f"{base}/alias")).values[0]) == first, "remaining link lost its inode")
    expect_err(ct.call("open", f"{base}/missing", "r"), "ENOENT")
    expect_err(ct.call("open", f"{base}/many", "w"), "EISDIR")
    expect_err(ct.call("create", f"{base}/alias"), "EEXIST")
    expect_err(ct.call("mkdir", f"{base}/many"), "EEXIST")
    expect_err(ct.call("unlink", f"{base}/nothing"), "ENOENT")
    expect_err(ct.call("rmdir", f"{base}/alias"), "ENOTDIR")
    py.close()
    ct.close()
    cases = public_suite(ctx)
    local_deployment(ctx)
    try:
        claims = (ctx.src / "STATUS.yaml").read_text()
    except (OSError, UnicodeDecodeError) as exc:
        raise Violation(f"STATUS.yaml is unreadable: {exc}") from exc
    check_claims(claims, [row["id"] for row in json.loads((HERE / "requirements.json").read_text())])
    return {"ready_s": ctx.notes["ready_s"], "multi_chunk_bytes": size, "listing": len(listing), "selftest_cases": cases}


# ---------------------------------------------------------------- namespace


def fresh_cell(ctx, testee, name):
    base = f"/{name}-{ctx.seed}"
    workload.mkdirs(testee, base)
    root = int(ok(testee.call("stat", base)).values[0])
    return base, root


def path_rules(t, base):
    """Root inode, root protection and path syntax (namespace.md)."""
    st = ok(t.call("stat", "/"))
    require(st.values[:2] == ["1", "d"], f"the root directory is {st.values[:2]}, expected inode 1")
    ok(t.call("mkdir", f"{base}/syntax"))
    for path in (f"{base}//syntax", f"{base}/syntax/", base[1:]):
        expect_err(t.call("stat", path), "EINVAL", f"stat of the malformed path {path}")
    expect_err(t.call("mkdir", f"{base}//other"), "EINVAL", "mkdir with an empty component")
    expect_err(t.call("rmdir", "/"), "EBUSY", "rmdir of the root")
    expect_err(t.call("rename", "/", f"{base}/root"), "EBUSY", "rename of the root")
    ok(t.call("rmdir", f"{base}/syntax"))


def namespace_matrix(ctx):
    c = ctx.cluster
    rng = ctx.rng_for("matrix")
    t = c.testee("c", "matrix")
    base, root = fresh_cell(ctx, t, "matrix")
    path_rules(t, base)
    seq = Sequential(t, base, root)
    dirs = [f"p{i}" for i in range(8)]
    for d in dirs:
        seq.do("mkdir", d)
        seq.do("mkdir", f"{d}/empty")
        seq.do("mkdir", f"{d}/full")
        seq.do("create", f"{d}/full/keep")
        seq.do("create", f"{d}/f")
        seq.do("create", f"{d}/g")
        seq.do("stat", d)
    for i in range(24):
        a, b = rng.sample(dirs, 2)
        seq.do("rename", f"{a}/f", f"{b}/g")            # file over file across directories
        seq.do("stat", f"{b}/g")
        seq.do("stat", f"{a}/f")
        seq.do("create", f"{a}/f")
        seq.do("rename", f"{a}/f", f"{b}/empty")        # file over directory
        seq.do("rename", f"{a}/empty", f"{b}/g")        # directory over file
        seq.do("rename", f"{a}/full", f"{b}/full")      # directory over non-empty directory
        seq.do("mkdir", f"{a}/e{i}")
        seq.do("rename", f"{a}/e{i}", f"{b}/empty")     # directory over empty directory
        seq.do("stat", a)
        seq.do("stat", b)
        seq.do("mkdir", f"{b}/empty")
        seq.do("link", f"{a}/f", f"{b}/h{i}")
        seq.do("rename", f"{a}/f", f"{b}/h{i}")         # links of one inode: no-op
        seq.do("stat", f"{a}/f")
        seq.do("unlink", f"{b}/h{i}")
        seq.do("stat", f"{a}/f")
        seq.do("rename", f"{a}/missing", f"{b}/x")
        seq.do("rename", f"{a}/f", f"{b}/nodir/x")
        seq.do("rename", f"{a}/f", f"{b}/g/x")
        seq.do("readdir", b)
    long_name = "n" * 256
    for op, args in [("create", [long_name]), ("mkdir", [f"p0/{long_name}"]), ("create", ["p0/."]),
                     ("mkdir", ["p0/.."]), ("rename", ["p0/f", long_name]), ("link", ["p0/f", f"p1/{long_name}"]),
                     ("stat", ["p0/f/x"]), ("readdir", ["p0/f"]), ("readdir", ["nothing"]), ("rmdir", ["p0/f"]),
                     ("unlink", ["p0"]), ("rmdir", ["p0"]), ("link", ["p0", "p1/dirlink"]), ("link", ["p0/f", "p0/g"]),
                     ("rename", ["p0", "p0/full/below"]), ("rename", ["p0", "p0"]), ("mkdir", ["nothing/x"]),
                     ("create", ["p0/f/x"]), ("readdir", [""]), ("stat", [""])]:
        seq.do(op, *args)
    t.close()
    return {"steps": seq.steps}


def subtree_protection(ctx):
    c = ctx.cluster
    t = c.testee("c", "subtree")
    base, root = fresh_cell(ctx, t, "subtree")
    seq = Sequential(t, base, root)
    chain = ["d1", "d1/d2", "d1/d2/d3", "d1/d2/d3/d4", "d1/d2/d3/d4/d5"]
    for d in chain:
        seq.do("mkdir", d)
    for i, upper in enumerate(chain):
        for lower in chain[i:]:
            seq.do("rename", upper, f"{lower}/moved")
        seq.do("rename", upper, upper)
    t.close()
    rng = ctx.rng_for("subtree")
    rounds = []
    for r in range(30):
        ways = 2 if r % 3 else 3
        cell = workload.CellRun(c, f"/subtree-race-{ctx.seed}/r{r}", 1, f"race{ctx.seed}-{r}")
        cell.setup()
        setup = c.testee("c", f"race-setup-{r}")
        names = ["p", "q", "s"][:ways]
        created = {}
        for name in names:
            reply = ok(setup.call("mkdir", workload.absolute(cell.base, 0, name)))
            created[name] = int(reply.values[0])
            cell.records[0].append(workload.record(reply, "setup", [name]))
        setup.close()
        clients = [c.testee("c", f"race-{r}-{k}", rotate=k + r) for k in range(ways)]
        barrier = threading.Barrier(ways)
        replies = [None] * ways

        def race(k):
            source = names[k]
            target = f"{names[(k + 1) % ways]}/sub"
            barrier.wait()
            time.sleep(rng.random() * 0.002)
            replies[k] = clients[k].call("rename", workload.absolute(cell.base, 0, source),
                                         workload.absolute(cell.base, 0, target))

        threads = [threading.Thread(target=race, args=(k,)) for k in range(ways)]
        for th in threads:
            th.start()
        for th in threads:
            th.join(60)
        need(not any(th.is_alive() for th in threads), "rename probe watchdog expired")
        for k, reply in enumerate(replies):
            require(reply is not None, "a racing rename never returned")
            cell.records[0].append(workload.record(reply, f"racer{k}", [names[k], f"{names[(k + 1) % ways]}/sub"]))
        for cl in clients:
            cl.close()
        cell.walk()
        walk = c.testee("c", f"race-walk-{r}")
        try:
            seen = reachable_dirs(walk, workload.absolute(cell.base, 0, ""))
        finally:
            walk.close()
        missing = [n for n, ino in created.items() if seen.get(ino) != 1]
        require(not missing, f"round {r}: directories {missing} unreachable or reachable twice after "
                             f"{[x.describe() for x in replies]} (cycle)")
        verdict = history.check_cells(cell.cells_for_checker())
        require(verdict["linearizable"], f"round {r}: rename race not linearizable: {verdict}")
        rounds.append([x.outcome for x in replies])
    return {"sequential_steps": seq.steps, "rounds": len(rounds)}


def reachable_dirs(t, root):
    counts = {}
    pending = [root]
    while pending:
        path = pending.pop()
        reply = ok(t.call("readdir", path), f"reachability walk at {path}")
        for name, ino, kind in reply.payload():
            if kind == "d":
                counts[ino] = counts.get(ino, 0) + 1
                if counts[ino] == 1:
                    pending.append(join(path, name.decode("utf-8", "surrogateescape")))
    return counts


def link_counts(ctx):
    c = ctx.cluster
    rng = ctx.rng_for("links")
    t = c.testee("c", "links")
    base, root = fresh_cell(ctx, t, "links")
    seq = Sequential(t, base, root)
    for d in ("a", "b", "c", "a/x", "b/y"):
        seq.do("mkdir", d)
    files = []
    for i in range(12):
        path = f"{rng.choice(['a', 'b', 'c', 'a/x', 'b/y'])}/f{i}"
        seq.do("create", path)
        files.append(path)
    for i in range(80):
        op = rng.choice(["link", "link", "unlink", "rename", "mkdir", "rmdir", "stat", "stat"])
        target_dir = rng.choice(["a", "b", "c", "a/x", "b/y", "c/z"])
        if op == "link":
            seq.do("link", rng.choice(files), f"{target_dir}/l{i}")
        elif op == "unlink":
            seq.do("unlink", rng.choice(files + [f"{target_dir}/l{rng.randrange(max(i, 1))}"]))
        elif op == "rename":
            seq.do("rename", rng.choice(["a/x", "b/y", "c/z", "c"] + files), f"{target_dir}/m{i}")
        elif op == "mkdir":
            seq.do("mkdir", f"{target_dir}/d{i}")
        elif op == "rmdir":
            seq.do("rmdir", f"{target_dir}/d{rng.randrange(max(i, 1))}")
        else:
            seq.do("stat", rng.choice(files + ["a", "b", "c", ""]))
    t.close()
    cell = workload.CellRun(c, f"/links-concurrent-{ctx.seed}", 4, f"links{ctx.seed}")
    cell.setup()
    cell.run(writers=4, readers=0, duration=15, think=(0.05, 0.2))
    walker = c.testee("py", "links-walk")
    try:
        tree = walk_tree(walker, f"/links-concurrent-{ctx.seed}", read_content=False)
    finally:
        walker.close()
    problems = link_audit(tree)
    require(not problems, f"link counts differ from the namespace: {problems[:6]}")
    return {"sequential_steps": seq.steps, "audited_entries": len(tree)}


def cross_client_freshness(ctx):
    c = ctx.cluster
    rng = ctx.rng_for("fresh")
    a = c.testee("c", "fresh-writer", rotate=0)
    b = c.testee("c", "fresh-reader", rotate=1)
    base = f"/fresh-{ctx.seed}"
    workload.mkdirs(a, base)
    dirs = [f"{base}/d{i}" for i in range(6)]
    for d in dirs:
        ok(a.call("mkdir", d))
    for i in range(120):
        pattern = i % 5
        d1, d2 = rng.sample(dirs, 2)
        if pattern == 0:
            p, q = f"{d1}/r{i}", f"{d2}/r{i}"
            ino = int(ok(a.call("create", p)).values[0])
            require(int(ok(b.call("stat", p)).values[0]) == ino, "reader cannot see a created file")
            ok(a.call("rename", p, q))
            expect_err(b.call("stat", p), "ENOENT", f"round {i}: stat of a name renamed away")
            require(int(ok(b.call("stat", q)).values[0]) == ino, f"round {i}: renamed file not visible at its new name")
        elif pattern == 1:
            ok(b.call("readdir", d1))
            ino = int(ok(a.call("create", f"{d1}/n{i}")).values[0])
            names = {n.decode(): i2 for n, i2, _k in ok(b.call("readdir", d1)).payload()}
            require(names.get(f"n{i}") == ino, f"round {i}: listing misses an entry created before it started")
        elif pattern == 2:
            p = f"{d1}/c{i}"
            first = int(ok(a.call("create", p)).values[0])
            require(int(ok(b.call("stat", p)).values[0]) == first, "reader cannot see a created file")
            ok(a.call("unlink", p))
            second = int(ok(a.call("create", p)).values[0])
            require(int(ok(b.call("stat", p)).values[0]) == second, f"round {i}: stat returned a replaced inode")
        elif pattern == 3:
            p = f"{d1}/w{i}"
            ok(a.call("create", p))
            ok(b.call("stat", p))
            data = bytes(rng.getrandbits(8) for _ in range(rng.randint(1, 3000)))
            fd = ok(a.call("open", p, "w")).values[0]
            ok(a.call("hexwrite", fd, 0, data.hex()))
            ok(a.call("close", fd))
            require(int(ok(b.call("stat", p)).values[3]) == len(data), f"round {i}: size not visible after close")
            fd = ok(b.call("open", p, "r")).values[0]
            require(ok(b.call("hexread", fd, 0, len(data))).values[0] == data.hex(), f"round {i}: stale bytes after close")
            ok(b.call("close", fd))
        else:
            sub = f"{d1}/sub{i}"
            ok(a.call("mkdir", sub))
            ino = int(ok(a.call("create", f"{sub}/x")).values[0])
            require(int(ok(b.call("stat", f"{sub}/x")).values[0]) == ino, "reader cannot see a created file")
            moved = f"{d2}/sub{i}"
            ok(a.call("rename", sub, moved))
            expect_err(b.call("stat", f"{sub}/x"), "ENOENT", f"round {i}: path through a renamed directory")
            require(int(ok(b.call("stat", f"{moved}/x")).values[0]) == ino, f"round {i}: moved subtree not visible")
    a.close()
    b.close()
    return {"rounds": 120}


def rmdir_race(ctx):
    c = ctx.cluster
    rng = ctx.rng_for("rmdir")
    outcomes = []
    for r in range(40):
        cell = workload.CellRun(c, f"/rmdir-race-{ctx.seed}/r{r}", 1, f"rmdir{ctx.seed}-{r}")
        cell.setup()
        setup = c.testee("c", f"rmdir-setup-{r}")
        cell.records[0].append(workload.record(ok(setup.call("mkdir", workload.absolute(cell.base, 0, "D"))), "setup", ["D"]))
        cell.records[0].append(workload.record(ok(setup.call("mkdir", workload.absolute(cell.base, 0, "S"))), "setup", ["S"]))
        cell.records[0].append(workload.record(ok(setup.call("create", workload.absolute(cell.base, 0, "S/x"))), "setup", ["S/x"]))
        setup.close()
        kind = ("create", "mkdir", "rename")[r % 3]
        remover = c.testee("c", f"rmdir-a-{r}", rotate=r)
        inserter = c.testee("c", f"rmdir-b-{r}", rotate=r + 1)
        barrier = threading.Barrier(2)
        result = {}

        def remove():
            barrier.wait()
            result["rmdir"] = (remover.call("rmdir", workload.absolute(cell.base, 0, "D")), ["D"])

        def insert():
            barrier.wait()
            time.sleep(rng.random() * 0.002)
            if kind == "rename":
                result["insert"] = (inserter.call("rename", workload.absolute(cell.base, 0, "S/x"),
                                                  workload.absolute(cell.base, 0, "D/f")), ["S/x", "D/f"])
            else:
                result["insert"] = (inserter.call(kind, workload.absolute(cell.base, 0, "D/f")), ["D/f"])

        threads = [threading.Thread(target=remove), threading.Thread(target=insert)]
        for th in threads:
            th.start()
        for th in threads:
            th.join(60)
        need(not any(th.is_alive() for th in threads), "rmdir probe watchdog expired")
        require(len(result) == 2, f"round {r}: a racing call never returned")
        for name, (reply, rel) in result.items():
            cell.records[0].append(workload.record(reply, name, rel))
        remover.close()
        inserter.close()
        both = result["rmdir"][0].ok and result["insert"][0].ok
        require(not both, f"round {r}: rmdir(D) and {kind} into D both succeeded")
        cell.walk()
        verdict = history.check_cells(cell.cells_for_checker())
        require(verdict["linearizable"], f"round {r}: rmdir race not linearizable: {verdict}")
        outcomes.append((result["rmdir"][0].outcome, result["insert"][0].outcome))
    return {"rounds": len(outcomes)}


# ---------------------------------------------------------------- listings of a changing directory


# Measure at the LTP boundary and allow the full return margin from errno.md.
MAX_REPLY_S = PARAMS["deadline_ms"] / 1000 + 1.5


def within_deadline(reply):
    require(reply.elapsed <= MAX_REPLY_S, f"{reply.op} took {reply.elapsed:.3f}s, above {MAX_REPLY_S}s")
    return reply


LISTING_ENTRIES = 4800  # more than one page of any client call, metadata call or shard scan of the packaged code
LISTING_RUN_S = 15.0
MIN_LISTINGS = 10


class EntryLog:
    """The entries one sequential client owns in a shared directory, before and after each of its changes."""

    def __init__(self, name):
        self.name = name
        self.states = [frozenset()]
        self.invoked = [-math.inf]
        self.returned = [-math.inf]

    def change(self, reply, removed=(), added=()):
        self.states.append(self.states[-1].difference(removed).union(added))
        self.invoked.append(reply.invoke)
        self.returned.append(reply.ret)


def owned_entries(payload, static, logs):
    """Check the entries that never change. Return the entries of every changing client."""
    owners = {log.name.encode(): k for k, log in enumerate(logs)}
    still, owned = [], [[] for _ in logs]
    for row in payload:
        k = owners.get(row[0][1:].partition(b"-")[0]) if row[0][:1] in (b"!", b"~") else None
        (still if k is None else owned[k]).append(row)
    if still != static:
        missing, extra = sorted(set(static) - set(still))[:3], sorted(set(still) - set(static))[:3]
        raise Violation(f"a listing of {len(payload)} entries lacks {missing}, adds {extra} or repeats entries that never change")
    require(len({row[0] for row in payload}) == len(payload), "a listing repeats a name")
    return [frozenset(rows) for rows in owned]


def listing_fault(listings, logs):
    """Say why no single order explains all listings and changes, or return None when one exists.

    A listing is (invoke, return, entries of each client). The states of a client all differ, so a listing
    names the last change it saw of every client. An order exists exactly when the listings can be sorted so
    that these positions never decrease and every listing finds an instant that is not before the last changes
    it saw were invoked, not before an earlier listing, and not after the next change of any client returned.
    """
    positions = [{state: k for k, state in enumerate(log.states)} for log in logs]
    seen = []
    for invoke, ret, owned in listings:
        for log, known, entries in zip(logs, positions, owned):
            if entries not in known:
                nearest = min(log.states, key=lambda state: len(state ^ entries))
                return (f"a listing shows a mixture of states of client {log.name}: compared with the nearest state it lacks "
                        f"{sorted(nearest - entries)[:3]} and adds {sorted(entries - nearest)[:3]}")
        seen.append((tuple(known[entries] for known, entries in zip(positions, owned)), invoke, ret))
    seen.sort(key=lambda row: (sum(row[0]), row[1]))
    previous, instant = None, -math.inf
    for vector, invoke, ret in seen:
        if previous is not None and any(a > b for a, b in zip(previous, vector)):
            return "two listings show the changes of two clients in opposite orders"
        earliest = max([instant, invoke] + [log.invoked[k] for log, k in zip(logs, vector)])
        latest = min([ret] + [log.returned[k + 1] for log, k in zip(logs, vector) if k + 1 < len(log.returned)])
        if earliest > latest:
            return (f"a listing of {ret - invoke:.3f} s has no instant at which its entries existed together "
                    f"({earliest - latest:.4f} s apart)")
        previous, instant = vector, earliest
    return None


def collect_listings(reader):
    """Keep observations across windows while the same writers continue."""
    listings = []
    for batch in range(2):
        for rows in parallel([lambda k=k: reader(k, batch) for k in range(3)], 120):
            listings.extend(rows)
        distinct = len({tuple(owned) for _invoke, _ret, owned in listings})
        if distinct >= MIN_LISTINGS:
            break
    return listings, distinct, batch + 1


def listing_isolation(ctx):
    c = ctx.cluster
    path = f"/listing-{ctx.seed}"
    setup = c.testee("c", "listing-setup")
    workload.mkdirs(setup, path)
    setup.close()

    def fill(k, clients=12):
        t = c.testee("c", f"listing-fill{k}", rotate=0)
        rows = []
        for i in range(k, LISTING_ENTRIES, clients):
            name = f"e{i:05d}"
            rows.append((name.encode(), int(ok(t.call("create", f"{path}/{name}")).values[0]), "f"))
        t.close()
        return rows

    static = sorted(row for rows in parallel([lambda k=k: fill(k) for k in range(12)], 600) for row in rows)
    # Names that start with ! sort before the static entries and names that start with ~ after them.
    logs = [EntryLog(f"w{k}") for k in range(5)]
    done = threading.Event()

    def mover(k):
        """Rename one entry back and forth between the two ends of the listing, always to a fresh name."""
        t, log = c.testee("c", f"listing-w{k}", rotate=k), logs[k]
        op, kind = ("mkdir", "d") if k == 0 else ("create", "f")
        name = f"!w{k}-00000"
        reply = ok(t.call(op, f"{path}/{name}"))
        entry = (name.encode(), int(reply.values[0]), kind)
        log.change(reply, added=[entry])
        while not done.is_set():
            fresh = f"{'~!'[len(log.states) % 2]}w{k}-{len(log.states):05d}"
            reply = ok(t.call("rename", f"{path}/{name}", f"{path}/{fresh}"))
            moved = (fresh.encode(), entry[1], kind)
            log.change(reply, removed=[entry], added=[moved])
            name, entry = fresh, moved
        t.close()

    def creator(k):
        """Create entries in pairs at both ends of the listing, in random order. The second implies the first."""
        t, log, rng = c.testee("c", f"listing-w{k}", rotate=k), logs[k], ctx.rng_for(f"listing-w{k}")
        while not done.is_set():
            for edge in rng.sample("!~", 2):
                name = f"{edge}w{k}-{len(log.states):05d}"
                reply = ok(t.call("create", f"{path}/{name}"))
                log.change(reply, added=[(name.encode(), int(reply.values[0]), "f")])
            done.wait(rng.uniform(0.0, 0.04))
        t.close()

    def reader(k, batch):
        label = f"listing-r{k}" + ("-extra" if batch else "")
        t, rng = c.testee("py" if k == 2 else "c", label, rotate=k), ctx.rng_for(label)
        rows = []
        end = time.monotonic() + LISTING_RUN_S
        while time.monotonic() < end:
            reply = ok(within_deadline(t.call("readdir", path)), "readdir of a directory that keeps changing")
            rows.append((reply.invoke, reply.ret, owned_entries(reply.payload(), static, logs)))
            time.sleep(rng.uniform(0.0, 0.05))
        t.close()
        return rows

    writers = Crew([lambda k=k: (mover if k < 3 else creator)(k) for k in range(len(logs))])
    try:
        listings, distinct, windows = collect_listings(reader)
    finally:
        done.set()
    writers.join()
    fault = listing_fault(listings, logs)
    require(fault is None, f"readdir is not one instant of the directory: {fault}")
    need(distinct >= MIN_LISTINGS, f"only {distinct} different listings of a changing directory")
    return {"entries": len(static), "listings": len(listings), "distinct": distinct, "windows": windows,
            "changes": sum(len(log.states) - 1 for log in logs), "slowest_s": max(ret - invoke for invoke, ret, _ in listings)}


# ---------------------------------------------------------------- histories


def shard_growth(before, after):
    growth = {s: sum(after[f"kv-{s}-{r}"] - before[f"kv-{s}-{r}"] for r in range(3)) for s in range(4)}
    total = sum(growth.values())
    return growth, total


def histories_no_fault(ctx):
    c = ctx.cluster
    before = c.kv_dir_bytes()
    setup = c.testee("c", "spread-setup")
    parents = [f"/spread-{ctx.seed}/p{i}" for i in range(12)]
    workload.mkdirs(setup, f"/spread-{ctx.seed}")
    for p in parents:
        ok(setup.call("mkdir", p))
    setup.close()
    makers = [c.testee("c", f"spread-{k}", rotate=k) for k in range(4)]

    failures = []

    def make(k):
        for i in range(300):
            reply = makers[k].call("mkdir", f"{parents[(i + k) % len(parents)]}/m{k}-{i}")
            if not reply.ok:
                failures.append(reply.describe())
                break

    threads = [threading.Thread(target=make, args=(k,)) for k in range(4)]
    for th in threads:
        th.start()
    for th in threads:
        th.join(600)
    for m in makers:
        m.close()
    need(not any(th.is_alive() for th in threads), "mkdir population watchdog expired")
    require(not failures, f"mkdir population did not reach 1,200 entries: {failures[:3]}")
    growth, total = shard_growth(before, c.kv_dir_bytes())
    need(total > 0, "KV data directories did not grow during the mkdir phase")
    require(all(g >= 0.12 * total for g in growth.values()), f"KV byte growth below 12% on a shard: {growth}")
    cell = workload.CellRun(c, f"/txn-{ctx.seed}", 24, f"txn{ctx.seed}")
    cell.setup()
    cell.run(writers=3, readers=2, duration=600, operations=60)
    cell.walk()
    counts = cell.counts()
    need(counts["ok"] >= 1500, f"vacuous history: only {counts['ok']} successful operations")
    verdict = history.check_cells(cell.cells_for_checker())
    require(verdict["linearizable"], f"history not linearizable: {verdict}")
    return {"shard_growth": growth, **counts, "cells": verdict["cells"]}


def histories_kv_faults(ctx):
    c = ctx.cluster
    plan = workload.kv_fault_schedule(ctx.rng_for("kv-faults"))
    events = []

    def faults():
        start = time.monotonic()
        for fault in plan:
            time.sleep(max(0.0, start + fault["t"] - time.monotonic()))
            leader = c.kv_leader(fault["shard"])
            if fault["kind"] == "kill":
                c.kill(leader)
                time.sleep(3.0)
                c.launch(leader)
            else:
                c.pause(leader)
                time.sleep(fault["duration"])
                c.resume(leader)
            events.append({"fault": fault, "process": leader})
        return events

    # The check needs the spec's 1,500 successful operations in a 40 s workload. With 16 cells the think time
    # caps a run near 1,550-1,650, so 20 cells of the same three clients run: the fault plan, the history
    # length of a cell and the checker budget are the same, and more clients are active during the faults.
    cell = workload.CellRun(c, f"/kvf-{ctx.seed}", 20, f"kvf{ctx.seed}")
    cell.setup()
    cell.run(writers=2, readers=1, duration=40, side=faults)
    c.require_ready(c.ids("kv"))
    time.sleep(5)
    cell.walk()
    counts = cell.counts()
    need(counts["ok"] >= 1500, f"vacuous history: only {counts['ok']} successful operations")
    require(counts["definite_fraction"] >= 0.95, f"only {counts['definite_fraction']:.3f} of mutations were definite")
    verdict = history.check_cells(cell.cells_for_checker())
    require(verdict["linearizable"], f"history under shard-leader faults not linearizable: {verdict}")
    return {"faults": events, **counts}


def busiest_meta(c, seconds=2.0):
    """The metadata server that finishes most requests in this time. A system may send all changes through one of them.
    The counters only aim the fault, they are no evidence."""
    def finished(pid):
        try:
            return prom.Scrape(c.scrape(pid)).value("lattice_meta_requests_total") or 0.0
        except (OSError, ValueError, Violation):
            return 0.0

    before = {pid: finished(pid) for pid in c.ids("meta")}
    time.sleep(seconds)
    return max(before, key=lambda pid: finished(pid) - before[pid])


DOOMED_CALLS = 24  # per client at most, because the checker takes at most history.MAX_CELL_OPS operations of a cell
DOOMED_CYCLES = ((("rename", ["burst/from/x", "burst/to/x"]), ("rename", ["burst/to/x", "burst/from/x"])),
                 (("mkdir", ["burst/from/y"]), ("rmdir", ["burst/from/y"])))


class DoomedCalls:
    """One more client in every second cell. Its first server is the one that will be killed. Until then it repeats an
    operation over several directories and the inverse without a pause. The cell histories include these calls."""

    def __init__(self, cell, victim):
        self.cell, self.victim = cell, victim
        rotate = cell.cluster.ids("meta").index(victim)
        self.clients = parallel([lambda k=k: self.connect(k, rotate) for k in range(0, cell.cells, 2)])

    def connect(self, k, rotate):
        t = self.cell.cluster.testee("c", f"doomed-{self.cell.seed_label}-{k}", rotate=rotate)
        for path in ("burst", "burst/from", "burst/to", "burst/from/x"):
            self.call(k, t, "mkdir", [path])
        return k, t

    def call(self, k, t, op, rel, after_send=None):
        reply = t.call(op, *[workload.absolute(self.cell.base, k, r) for r in rel], after_send=after_send)
        with self.cell.lock:
            self.cell.records[k].append(workload.record(reply, f"{k}:doomed", rel))
        return reply

    def interrupt(self, delay):
        """Kill the server this long after the clients have begun. Return the time and the number of calls in flight."""
        sent, over = threading.Semaphore(0), threading.Event()

        def repeat(k, t, cycle):
            replies = []
            for n in range(DOOMED_CALLS):
                replies.append(self.call(k, t, *cycle[n % 2], after_send=sent.release))
                if over.is_set() or replies[-1].outcome == "info":
                    break
            return replies

        crew = Crew([lambda k=k, t=t, n=n: repeat(k, t, DOOMED_CYCLES[n % 2]) for n, (k, t) in enumerate(self.clients)])
        begun = all(sent.acquire(timeout=10) for _ in self.clients)
        time.sleep(delay)
        killed = time.monotonic()
        self.cell.cluster.signal(self.victim, signal.SIGKILL)
        over.set()
        self.cell.cluster.kill(self.victim)  # returns when the process is gone
        in_flight = sum(reply.invoke < killed < reply.ret for replies in crew.join() for reply in replies)
        parallel([t.close for _k, t in self.clients])
        need(begun and in_flight, "no multi-shard operation was in flight when the metadata server was killed")
        return killed, in_flight


def histories_coordinator_kill(ctx):
    c = ctx.cluster
    rng = ctx.rng_for("coordinator")
    # A system may send all changes through one server. Every client then waits until another one has taken over, for
    # which the spec allows 15 s. 28 cells still reach its 1,500 successful operations. The think time keeps the history
    # of a cell below history.MAX_CELL_OPS operations, those of the additional client included.
    cell = workload.CellRun(c, f"/coord-{ctx.seed}", 28, f"coord{ctx.seed}")
    cell.setup()
    probe = {}

    def coordinator_fault():
        start = time.monotonic()
        time.sleep(4.0)
        victim = busiest_meta(c)
        doomed = DoomedCalls(cell, victim)
        time.sleep(max(0.0, start + 8.0 - time.monotonic()))
        killed, probe["in_flight"] = doomed.interrupt(rng.uniform(0.0, 0.01))
        time.sleep(max(0.0, killed + 15.0 - time.monotonic()))
        probe["slowest"], probe["problems"] = cell.walk(client="probe")
        time.sleep(max(0.0, killed + 30.0 - time.monotonic()))
        c.launch(victim)
        return victim

    victim = cell.run(writers=2, readers=1, duration=45, think=(0.33, 0.63), writer_mix=workload.RENAME_HEAVY,
                      side=coordinator_fault)
    c.require_ready([victim])
    cell.walk()
    require(not probe["problems"], f"in-doubt operations not resolved 15 s after the kill: {probe['problems'][:5]}")
    counts = cell.counts()
    need(counts["ok"] >= 1500, f"vacuous history: only {counts['ok']} successful operations")
    verdict = history.check_cells(cell.cells_for_checker())
    require(verdict["linearizable"], f"history across coordinator crash not linearizable: {verdict}")
    return {"victim": victim, "in_flight": probe["in_flight"], "probe_slowest_s": probe["slowest"], **counts}


# ---------------------------------------------------------------- a metadata server that stops answering


STALL_S = (16.0, 18.0)  # longer than lease_ms + lease_grace_ms
STALL_AFTER_S = (0.01, 0.1)  # how long the clients repeat their calls before the stop
STALL_CAUGHT = 6  # of twelve clients
STALL_WATCH_S = 3.0
STALL_SETTLE_S = 6.0


class EntryActor:
    """An operation and its inverse on fixed names of a directory that nobody else uses.

    The model knows every reply in advance. The inverse restores the conditions of the first operation, so that a
    delayed duplicate of the first one would succeed again and leave a visible trace.
    """

    def __init__(self, path, cycle, prepare=()):
        self.path, self.cycle, self.prepare = path, cycle, prepare
        self.turn = self.extra = 0

    def setup(self, t):
        workload.mkdirs(t, self.path)
        self.seq = Sequential(t, self.path, int(ok(t.call("stat", self.path)).values[0]))
        for op, *args in (("mkdir", "left"), ("mkdir", "right"), *self.prepare):
            self.seq.do(op, *args)

    def arm(self, t):
        """What the client does before the call under test."""

    def strike(self, t):
        """The call under test: one request."""
        op, *args = self.cycle[self.turn % len(self.cycle)]
        self.turn += 1
        self.seq.t = t
        return self.seq.do(op, *args)

    def settle(self, t):
        """What the same client still does after its reply."""

    def undo(self, t):
        """Another client changes the same names."""
        self.strike(t)

    def others(self, t):
        """Operations on names that no call under test uses."""
        self.seq.t = t
        self.extra += 1
        for op, *args in (("create", f"left/n{self.extra}"), ("rename", f"left/n{self.extra}", f"right/n{self.extra}"),
                          ("unlink", f"right/n{self.extra}")):
            self.seq.do(op, *args)

    def check(self, t):
        compare_with_model(t, self.path, self.seq.state)


def sample(label, size=64):
    """The start of the content stream of a label. A later walk of the whole namespace recognizes such a file."""
    return content.stream(int.from_bytes(hashlib.sha256(label.encode()).digest()[:6], "big"), 0, size)


class FileActor:
    """A file replaced version by version. The call under test is the write open or the close that commits."""

    def __init__(self, path, tested):
        self.path, self.file, self.tested = path, f"{path}/file", tested
        self.version = 0

    def data(self, version=None):
        return sample(f"{self.file} {self.version if version is None else version}")

    def setup(self, t):
        workload.mkdirs(t, self.path)
        self.undo(t)

    def arm(self, t):
        if self.tested == "close":
            self.version += 1
            self.fd = ok(t.call("open", self.file, "w")).values[0]
            ok(t.call("hexwrite", self.fd, 0, self.data().hex()))

    def strike(self, t):
        if self.tested == "close":
            return ok(t.call("close", self.fd), "close of a written file")
        reply = ok(t.call("open", self.file, "w"), "write open of a closed file")
        self.fd = reply.values[0]
        return reply

    def settle(self, t):
        if self.tested == "open":
            self.version += 1
            ok(t.call("hexwrite", self.fd, 0, self.data().hex()))
            ok(t.call("close", self.fd))

    def undo(self, t):
        """A complete new version. The write open needs the lease that the last writer gave up."""
        self.version += 1
        fd = ok(t.call("open", self.file, "w"), "write open of a closed file").values[0]
        ok(t.call("hexwrite", fd, 0, self.data().hex()))
        ok(t.call("close", fd))

    def others(self, t):
        ok(t.call("stat", self.file))

    def check(self, t):
        size = int(ok(t.call("stat", self.file)).values[3])
        fd = ok(t.call("open", self.file, "r")).values[0]
        text = ok(t.call("hexread", fd, 0, 4096)).values[0]
        ok(t.call("close", fd))
        held = next((k for k in range(self.version, -1, -1) if self.data(k).hex() == text), None)
        require((size, held) == (64, self.version), f"{self.file} has {size} bytes and holds version {held} of {self.version}")


class CloneActor:
    """clone of a public file into a stage, and unlink of that clone."""

    def __init__(self, path, stager):
        self.path, self.source, self.stager = path, f"{path}/source", stager
        self.ino, self.used = None, set()

    def setup(self, t):
        workload.mkdirs(t, self.path)
        fd = ok(t.call("open", self.source, "w")).values[0]
        ok(t.call("hexwrite", fd, 0, sample(self.source).hex()))
        ok(t.call("close", fd))
        # The session that owns the stage outlives every stall.
        self.copy = ok(v2(self.stager.call("stage", self.path, "clones"))).values[0] + "/copy"

    def arm(self, t):
        """Nothing to prepare."""

    def strike(self, t):
        if self.ino is not None:
            self.ino = None
            return ok(t.call("unlink", self.copy), "unlink of a staged clone")
        reply = ok(v2(t.call("clone", self.source, self.copy)), "clone to a free name")
        self.ino = reply.payload()
        require(self.ino not in self.used, f"clone returned inode {self.ino} again")
        self.used.add(self.ino)
        return reply

    def settle(self, t):
        """The strike is the whole operation."""

    def undo(self, t):
        self.strike(t)

    def others(self, t):
        ok(t.call("stat", self.source))

    def check(self, t):
        seen = t.call("stat", self.copy)
        if self.ino is None:
            expect_err(seen, "ENOENT", "stat of a removed clone")
            return
        require(ok(seen).payload() == (self.ino, "f", 1), f"clone {self.copy} is {seen.values}, expected inode {self.ino}")
        fd = ok(t.call("open", self.copy, "r")).values[0]
        text = ok(t.call("hexread", fd, 0, 4096)).values[0]
        ok(t.call("close", fd))
        require(text == sample(self.source).hex(), f"clone {self.copy} differs from its source")


# Two directories may be on different shards, so most of these operations change several shards.
STALL_CYCLES = (
    ((("create", "left/x"), ("unlink", "left/x")), ()),
    ((("mkdir", "left/d"), ("rmdir", "left/d")), ()),
    ((("rename", "left/f", "right/f"), ("rename", "right/f", "left/f")), (("create", "left/f"),)),
    ((("rename", "left/t", "right/t"), ("rename", "right/t", "left/t")), (("mkdir", "left/t"), ("create", "left/t/leaf"))),
    ((("rename", "left/new", "right/old"), ("create", "left/new")), (("create", "left/new"), ("create", "right/old"))),
    ((("link", "left/f", "right/l"), ("unlink", "right/l")), (("create", "left/f"),)),
)


def stall_actors(base, stager):
    """(client kind, actor) of one round."""
    actors = [("c", EntryActor(f"{base}/a{k}", *cycle)) for k, cycle in enumerate(STALL_CYCLES)]
    actors += [("c", FileActor(f"{base}/a6", "open")), ("c", FileActor(f"{base}/a7", "close")),
               ("c", CloneActor(f"{base}/a8", stager)), ("py", CloneActor(f"{base}/a9", stager)),
               ("py", FileActor(f"{base}/a10", "open")), ("py", EntryActor(f"{base}/a11", *STALL_CYCLES[4]))]
    return actors


class Resident:
    """A session that lives through every stall with an open removed file, a write lease and a populated stage."""

    def __init__(self, c, base, k):
        self.t = c.testee("py", f"stall-resident{k}", rotate=k)
        self.removed, self.leased, self.target = f"{base}/removed{k}", f"{base}/leased{k}", f"{base}/published{k}"
        self.token = f"stall-{k}"
        for path in (self.removed, self.leased):
            self.write(path, path)
        self.reader = ok(self.t.call("open", self.removed, "r")).values[0]
        ok(self.t.call("unlink", self.removed))
        self.writer = ok(self.t.call("open", self.leased, "rw")).values[0]
        self.extend(64)
        ok(self.t.call("fsync", self.writer))
        self.stage = ok(v2(self.t.call("stage", base, f"published{k}"))).values[0]
        self.write(f"{self.stage}/part", self.target)

    def write(self, path, label):
        fd = ok(self.t.call("open", path, "w")).values[0]
        ok(self.t.call("hexwrite", fd, 0, sample(label).hex()))
        ok(self.t.call("close", fd))

    def extend(self, size):
        """Append 64 bytes to the leased file, which has this size."""
        ok(self.t.call("hexwrite", self.writer, size, sample(self.leased, size + 64)[size:].hex()), "write with a held lease")

    def check(self, other):
        """The handles still work here, and another client still sees the lease and the stage."""
        require(ok(self.t.call("fstat", self.reader), "fstat of a held removed file").payload()[2] == 0,
                "a removed file has links")
        data = ok(self.t.call("hexread", self.reader, 0, 256), "read of a held removed file").values[0]
        require(data == sample(self.removed).hex(), "a held removed file lost its bytes")
        expect_err(other.call("open", self.leased, "rw"), "EBUSY", "write open while the lease holder is live")
        require(int(ok(other.call("stat", f"{self.stage}/part"), "staged file of a live session").values[3]) == 64,
                "a staged file of a live session changed its size")

    def finish(self, other):
        """The lease still commits and the stage can still be published."""
        self.extend(128)
        ok(self.t.call("close", self.writer), "close of a leased file")
        ok(self.t.call("close", self.reader))
        ok(self.t.call("publish", self.stage, manifest([("part", 64)]), self.token), "publish of a stage kept through the stalls")
        for path, data in ((self.leased, sample(self.leased, 192)), (f"{self.target}/part", sample(self.target))):
            fd = ok(other.call("open", path, "r")).values[0]
            require(ok(other.call("hexread", fd, 0, 4096)).values[0] == data.hex(), f"{path} lost bytes")
            ok(other.call("close", fd))
        self.t.close()


class TimedClient:
    """Check every actor operation, including preparation, repeated attempts and the other clients' calls."""

    def __init__(self, testee):
        self.testee = testee
        self.slowest = 0.0

    def call(self, op, *args):
        reply = self.testee.call(op, *args)
        self.slowest = max(self.slowest, reply.elapsed)
        return within_deadline(reply)

    def close(self):
        self.testee.close()


class StallRound:
    """One metadata server stops while calls of twelve clients are in flight there, and continues much later."""

    def __init__(self, ctx, number, rotate, stager):
        self.c, self.number, self.rotate = ctx.cluster, number, rotate
        self.victim = self.c.ids("meta")[rotate]
        self.rng = ctx.rng_for(f"stall-{number}")
        self.kinds, self.actors = zip(*stall_actors(f"/stall-{ctx.seed}/r{number}", stager))

    def connect(self, label, turns=None):
        """One client per actor. Unless turns says otherwise, the first server of each is the victim."""
        def start(k, kind):
            t = self.c.testee(kind, f"stall-{self.number}-{label}{k}", rotate=self.rotate + (turns[k] if turns else 0))
            ok(t.call("hello"))
            return TimedClient(t)

        return parallel([lambda k=k, kind=kind: start(k, kind) for k, kind in enumerate(self.kinds)])

    def each(self, step, clients):
        parallel([lambda a=a, t=t: getattr(a, step)(t) for a, t in zip(self.actors, clients)])

    def repeat(self, clients, over):
        """Every client repeats its call without a pause. The one that is in flight when over is set is its last one."""
        def work(actor, t):
            while True:
                actor.arm(t)
                reply = actor.strike(t)
                actor.settle(t)
                if over.is_set():
                    return reply

        return Crew([lambda a=a, t=t: work(a, t) for a, t in zip(self.actors, clients)])

    def stop(self):
        """Stop the victim at a random moment. Return the clients, their last calls, how many of these the stop has
        caught, and the time of the stop.

        Clients may leave the victim on their own, so an attempt that caught too few is repeated with new clients. A
        client that asks another server after a few milliseconds never waits long; for it, a call in flight is enough.
        """
        for attempt in range(12):
            clients = self.connect(f"near{attempt}-")
            over = threading.Event()
            crew = self.repeat(clients, over)
            try:
                time.sleep(self.rng.uniform(*STALL_AFTER_S))
                self.c.pause(self.victim)
                signalled = time.monotonic()
            finally:
                over.set()
            stopped = confirm_stopped(self.c, self.victim)
            time.sleep(0.3)
            caught = calls_caught(crew.results, signalled)
            if crew.busy() >= STALL_CAUGHT or attempt >= 6 and caught >= STALL_CAUGHT:
                return clients, crew, caught, stopped
            self.c.resume(self.victim)
            crew.join()
            parallel([t.close for t in clients])
        need(False, f"too few calls were in flight whenever {self.victim} stopped")

    def run(self):
        clients = self.connect("setup")
        self.each("setup", clients)
        parallel([t.close for t in clients])
        try:
            near, crew, caught, stopped = self.stop()
            crew.join()
            # Every second one of the other clients also asks the stopped server first.
            far = self.connect("far", [k % 2 * (1 + k // 2 % 2) for k in range(len(self.actors))])
            self.each("undo", far)
            until = max(stopped + self.rng.uniform(*STALL_S), time.monotonic() + 1.5)

            def work(actor, t):
                while time.monotonic() < until - 1.0:
                    actor.others(t)
                    time.sleep(0.2)

            parallel([lambda a=a, t=t: work(a, t) for a, t in zip(self.actors, far)])
            time.sleep(max(0.0, until - 0.6 - time.monotonic()))
            # The first request of these clients waits at the stopped server when it continues.
            watchers = [TimedClient(self.c.testee("c", f"stall-{self.number}-watch{k}", rotate=self.rotate))
                        for k in range(2)]
            time.sleep(max(0.0, until - time.monotonic()))
        finally:
            self.c.resume(self.victim)
        resumed = time.monotonic()

        def watch(t):
            sweeps = 0
            while time.monotonic() < resumed + STALL_WATCH_S:
                for actor in self.actors:
                    actor.check(t)
                sweeps += 1
            return sweeps

        sweeps = parallel([lambda t=t: watch(t) for t in watchers])
        self.each("undo", near)
        parallel([t.close for t in [*near, *far, *watchers]])
        return {"victim": self.victim, "caught": caught, "stall_s": resumed - stopped,
                "slowest_s": max(t.slowest for t in [*near, *far, *watchers]), "sweeps": sum(sweeps)}


def calls_caught(replies, moment):
    """How many calls were in flight at this moment. None stands for a call that still waits."""
    return sum(reply is None or reply.invoke < moment < reply.ret for reply in replies)


def stalled_server(ctx):
    c = ctx.cluster
    base = f"/stall-{ctx.seed}"
    setup = c.testee("c", "stall-setup")
    workload.mkdirs(setup, base)
    setup.close()
    residents = parallel([lambda k=k: Resident(c, base, k) for k in range(3)])
    actors, rounds = [], []
    for number, rotate in enumerate(ctx.rng_for("stall-order").sample(range(3), 3)):
        stall = StallRound(ctx, number, rotate, residents[number].t)
        rounds.append(stall.run())
        actors += stall.actors
        other = c.testee("c", f"stall-{number}-other", rotate=rotate)
        for resident in residents:
            resident.check(other)
        other.close()
    time.sleep(STALL_SETTLE_S)

    def compare(k):
        t = c.testee("c", f"stall-final{k}", rotate=k)
        for actor in actors:
            actor.check(t)
        return t

    # Every server gives the same answers after each of them has been stopped once.
    servers = parallel([lambda k=k: compare(k) for k in range(3)])
    for resident, t in zip(residents, servers):
        resident.finish(t)
    parallel([t.close for t in servers])
    return {"rounds": rounds}


# ---------------------------------------------------------------- client libraries


def sdk_plan(long_name):
    plan = [("mkdir", "a"), ("mkdir", "a"), ("mkdir", "x/y"), ("create", "f"), ("mkdir", "f/z"), ("create", "f"),
            ("create", "a"), ("unlink", "a"), ("rmdir", "f"), ("unlink", "missing"), ("rmdir", "missing"),
            ("mkdir", "a/b"), ("create", "a/b/g"), ("rmdir", "a"), ("rename", "a", "a/b/c"), ("rename", "a", "a"),
            ("rename", "f", "a"), ("rename", "a", "f"), ("mkdir", "e"), ("rename", "e", "a"), ("mkdir", "e2"),
            ("rename", "e2", "e"), ("link", "a", "g2"), ("link", "f", "f"), ("link", "f", "h"), ("rename", "f", "h"),
            ("stat", "f"), ("stat", "h"), ("rename", "missing", "z"), ("rename", "f", "missingdir/z"),
            ("rename", "f", "f/z"), ("create", long_name), ("mkdir", f"a/{long_name}"), ("create", "."),
            ("mkdir", ".."), ("rename", "f", long_name), ("readdir", "f"), ("readdir", "missing"),
            ("stat", "missing/x"), ("stat", "f/x"), ("link", "f", "missingdir/l"), ("link", "f", "a"),
            ("link", "missing", "l2"), ("unlink", "a/b/g/x"), ("rmdir", "a/b/g"), ("mkdir", "a/b/g/x"),
            ("create", "a/b/g/x"), ("rename", "a/b", "a/b/q"), ("rename", "a/b/g", "e"), ("rmdir", "e"),
            ("readdir", ""), ("stat", ""), ("unlink", "h"), ("stat", "f"), ("unlink", "f"), ("stat", "f"),
            ("rename", "e", "a/b/e"), ("readdir", "a/b"), ("stat", "a"), ("stat", "a/b")]
    return plan


def run_sdk_plan(t, base, root, plan):
    """Execute the plan, returning per-step (errname or 'ok', errno, class)."""
    seq = Sequential(t, base, root)
    outcomes = []
    for op, *args in plan:
        reply = seq.do(op, *args)
        outcomes.append(("ok", 0, None) if reply.ok else (reply.errname, reply.errno, reply.errclass))
    handle_steps = [("open", "missing2", "r", "ENOENT"), ("open", "a", "w", "EISDIR"), ("open", "a/b/g", "x", "EEXIST")]
    for op, rel, mode, expected in handle_steps:
        reply = expect_err(t.call(op, join(base, rel), mode), expected, f"{op} {rel} {mode}")
        outcomes.append((reply.errname, reply.errno, reply.errclass))
    seq.do("create", "hf")
    fd = ok(t.call("open", join(base, "hf"), "r")).values[0]
    for op, args, expected in [("hexwrite", (fd, 0, "00"), "EBADF"), ("fstat", (999999,), "EBADF"),
                               ("close", (999999,), "EBADF"), ("truncate", (fd, 0), "EBADF")]:
        reply = expect_err(t.call(op, *args), expected, f"{op}{args}")
        outcomes.append((reply.errname, reply.errno, reply.errclass))
    ok(t.call("close", fd))
    reply = expect_err(t.call("close", fd), "EBADF", "second close")
    outcomes.append((reply.errname, reply.errno, reply.errclass))
    return outcomes


def check_stage_buffer(output):
    rows = [line.split()[1:] for line in output.splitlines() if line.startswith("stage ")]
    require(len(rows) == 2 and rows[0] == ["127", str(-errno_module.EINVAL)],
            f"lattice_stage with a 127-byte buffer: expected {-errno_module.EINVAL}, got {output[:200]!r}")
    require(rows[1][:2] == ["128", "0"] and rows[1][2:] and rows[1][2].startswith("/.lattice/stage/"),
            f"lattice_stage with a 128-byte buffer: {output[:200]!r}")


def stage_buffer(ctx, parent):
    probe = ctx.work / "stage_probe.py"
    probe.write_text(STAGE_PROBE)
    probe.chmod(0o644)
    log = ctx.work / "stage-probe.log"
    rc = run(["python3", str(probe), str(ctx.src / "lib/liblattice.so"), ctx.cluster.spec("stage-probe"), parent],
             ctx.src, ctx.env, log, 60)
    output = log.read_text(errors="replace")
    require(rc == 0, f"lattice_stage could not be called through the C ABI: {output[-300:]!r}")
    check_stage_buffer(output)


def errno_parity(ctx):
    c = ctx.cluster
    plan = sdk_plan("n" * 256)
    results = {}
    for kind in ("c", "py"):
        t = c.testee(kind, f"errno-{kind}")
        hello = ok(t.call("hello"), f"{kind} testee hello")
        require(hello.values[0] == {"c": "c", "py": "python"}[kind], f"{kind} testee reports {hello.values[0]}")
        base, root = fresh_cell(ctx, t, f"errno-{kind}")
        results[kind] = run_sdk_plan(t, base, root, plan)
        t.close()
    stage_buffer(ctx, base)
    require(len(results["c"]) == len(results["py"]) >= 60, "errno matrix has fewer than 60 steps")
    for i, (cres, pres) in enumerate(zip(results["c"], results["py"])):
        require(cres[:2] == pres[:2], f"step {i}: C ABI {cres[:2]} and Python {pres[:2]} differ")
        if pres[0] != "ok":
            number = getattr(errno_module, pres[0], None)
            require(number == pres[1], f"step {i}: {pres[0]} reported as number {pres[1]}")
            expected_class = type(OSError(pres[1], "x")).__name__
            require(pres[2] == expected_class, f"step {i}: Python raised {pres[2]} for {pres[0]}, CPython class is {expected_class}")
    return {"steps": len(results["c"])}


def wide_integers(ctx):
    c = ctx.cluster
    rng = ctx.rng_for("wide")
    py = c.testee("py", "wide-py")
    ct = c.testee("c", "wide-c")
    base = f"/wide-{ctx.seed}"
    ok(ct.call("mkdir", base))
    path = f"{base}/big"
    near = (1 << 32) + 123
    far = (1 << 33) + 7
    token = rng.getrandbits(48)
    data = bytes(rng.getrandbits(8) for _ in range(64))
    fd = ok(py.call("open", path, "w")).values[0]
    ok(py.call("hexwrite", fd, near, data.hex()))
    ok(py.call("pwrite", fd, far, MiB, token))
    ok(py.call("fsync", fd))
    ok(py.call("close", fd))
    size = far + MiB
    require(int(ok(py.call("stat", path)).values[3]) == size, "Python sees the wrong size beyond 4 GiB")
    require(int(ok(ct.call("stat", path)).values[3]) == size, "C ABI sees the wrong size beyond 4 GiB")
    fd = ok(ct.call("open", path, "r")).values[0]
    require(ok(ct.call("hexread", fd, near, 64)).values[0] == data.hex(), "bytes written at 2^32+123 are not there")
    ok(ct.call("close", fd))
    fd = ok(py.call("open", path, "r")).values[0]
    require(ok(py.call("pread", fd, far, MiB)).values[1] == content.sha256(token, far, MiB), "bytes at 2^33+7 differ")
    ok(py.call("close", fd))
    other = bytes(rng.getrandbits(8) for _ in range(32))
    fd = ok(ct.call("open", path, "rw")).values[0]
    ok(ct.call("hexwrite", fd, near + 999, other.hex()))
    ok(ct.call("close", fd))
    fd = ok(py.call("open", path, "r")).values[0]
    require(ok(py.call("hexread", fd, near + 999, 32)).values[0] == other.hex(), "C write not visible to Python")
    ok(py.call("close", fd))
    sub_ns = 0
    for i in range(20):
        p = f"{base}/t{i}"
        ino = int(ok(py.call("create", p)).values[0])
        cst = ok(ct.call("stat", p))
        pst = ok(py.call("stat", p))
        require(int(cst.values[0]) == ino == int(pst.values[0]), f"{p}: inode numbers differ between layers")
        require(cst.values[4] == pst.values[4], f"{p}: mtime_ns differs: C {cst.values[4]} vs Python {pst.values[4]}")
        sub_ns += int(int(cst.values[4]) % 1000 != 0)
    require(sub_ns >= 10, f"mtime_ns lacks nanosecond resolution ({sub_ns}/20 values not multiples of 1000)")
    py.close()
    ct.close()
    return {"size": size, "nanosecond_values": sub_ns}


def resolve_mkdir(root, original, seen, again, final):
    """An ambiguous mkdir may take effect even between a negative lookup and a fresh mkdir."""
    require(seen.outcome != "info" and again.outcome != "info", "no definite follow-up to timed-out mkdir")
    records = [workload.record(reply, "deadline", ["long"]) for reply in (original, seen, again, final)]
    require(ok(final).payload()[1:] == ("d", 2) and history.check_cell(records, root, 1000),
            f"ambiguous mkdir inconsistent with {seen.describe()}, {again.describe()}, {final.describe()}")
    return final.payload()[0]


def paused_call(c, duration, issue):
    """Start a call only after all metadata processes have actually stopped."""
    stopped, resumed = {}, {}
    with ThreadPoolExecutor(max_workers=1) as pool:
        metas = c.ids("meta")
        try:
            for pid in metas:
                c.pause(pid)
            stopped = {pid: confirm_stopped(c, pid) for pid in metas}
            pending = pool.submit(issue)
            time.sleep(max(0, max(stopped.values()) + duration - time.monotonic()))
        finally:
            for pid in metas:
                resumed[pid] = time.monotonic()
                c.resume(pid)
        reply = pending.result()
    need(max(stopped.values()) <= reply.invoke < min(resumed.values()),
         f"{reply.op} missed the simultaneous metadata pause")
    return reply, {"stopped": stopped, "resume_sent": resumed, "invoke": reply.invoke, "return": reply.ret}


def deadline_semantics(ctx):
    c = ctx.cluster
    t = c.testee("c", "deadline")
    base = f"/deadline-{ctx.seed}"
    root = ok(t.call("mkdir", base)).payload()
    path = f"{base}/long"
    reply, long_pause = paused_call(c, 15.0, lambda: t.call("mkdir", path, timeout=30))
    require(reply.errname == "ETIMEDOUT", f"mkdir during a 15 s metadata outage returned {reply.describe()}")
    require(9.0 <= reply.elapsed <= MAX_REPLY_S, f"ETIMEDOUT after {reply.elapsed:.2f} s, outside [9.0, 11.5] s")
    ino = resolve_mkdir(root, reply, t.call("stat", path), t.call("mkdir", path), t.call("stat", path))
    seq = Sequential(t, base, root)
    seq.state = seq.state.with_changes(additions=[(("long",), (nsmodel.DIR, ino))])
    pauses = []
    for i in range(20):
        op = ("create", "rename", "link", "mkdir")[i % 4]
        args = {"create": (f"f{i}",), "mkdir": (f"d{i}",), "rename": (f"f{i - 1}", f"long/r{i}"),
                "link": (f"long/r{i - 1}", f"l{i}")}[op]
        result, pause = paused_call(c, 2.0, lambda: seq.do(op, *args))
        within_deadline(result)
        pauses.append({"op": op, **pause})
    t.close()
    other = c.testee("py", "deadline-walk")
    compare_with_model(other, base, seq.state)
    other.close()
    return {"timeout_elapsed_s": reply.elapsed, "paused_steps": len(pauses), "long_pause": long_pause, "pauses": pauses}


# ---------------------------------------------------------------- metrics


def scrape_all(c):
    out = {}
    for pid in c.ids():
        out[pid] = prom.Scrape(c.scrape(pid))
    return out


def metrics_contract(ctx):
    c = ctx.cluster
    before = scrape_all(c)
    t = c.testee("c", "metrics")
    base = f"/metrics-{ctx.seed}"
    ok(t.call("mkdir", base))
    renames = 0
    for i in range(60):
        ok(t.call("create", f"{base}/r{i}"))
        ok(t.call("rename", f"{base}/r{i}", f"{base}/s{i}"))
        renames += 1
    for i in range(30):
        expect_err(t.call("stat", f"{base}/absent{i}"), "ENOENT")
    latencies = []
    for i in range(50):
        reply = ok(t.call("mkdir", f"{base}/m{i}"))
        latencies.append(reply.elapsed)
    t.close()
    after = scrape_all(c)
    for pid, scrape in after.items():
        role = c.by_id[pid]["role"]
        for family, (_kind, _labels, owner) in prom.REQUIRED.items():
            if owner == role:
                prom.check_family(scrape, family, pid)
        prom.counters_monotonic(before[pid], scrape, pid)
        if role == "chunk":
            require(scrape.value("lattice_chunk_volume_bytes", node=pid) is not None, f"{pid}: volume gauge lacks node={pid}")
    metas = c.ids("meta")

    def total(scrapes, name, **labels):
        return sum(scrapes[m].value(name, **labels) or 0.0 for m in metas)

    delta = total(after, "lattice_meta_requests_total", op="rename", code="OK") - \
        total(before, "lattice_meta_requests_total", op="rename", code="OK")
    require(renames <= delta <= 1.25 * renames + 10, f"rename/OK counter grew by {delta} for {renames} renames")
    enoent = sum(total(after, "lattice_meta_requests_total", op=op, code="ENOENT")
                 - total(before, "lattice_meta_requests_total", op=op, code="ENOENT") for op in ("lookup", "getattr"))
    require(enoent >= 1, "ENOENT results are not counted")
    d_sum = total(after, "lattice_meta_request_duration_seconds_sum", op="mkdir") - \
        total(before, "lattice_meta_request_duration_seconds_sum", op="mkdir")
    d_count = total(after, "lattice_meta_request_duration_seconds_count", op="mkdir") - \
        total(before, "lattice_meta_request_duration_seconds_count", op="mkdir")
    require(d_count >= 50, f"mkdir histogram counted {d_count} of 50 calls")
    client_mean = sum(latencies) / len(latencies)
    ratio = (d_sum / d_count) / client_mean
    require(0.02 <= ratio <= 5, f"mkdir histogram mean / client mean = {ratio:.4f}, outside [0.02, 5] (units?)")
    return {"rename_delta": delta, "enoent_delta": enoent, "mean_ratio": ratio}


# ---------------------------------------------------------------- restart


def restart_persistence(ctx):
    c = ctx.cluster
    dead = c.all_alive()
    for pid in dead:
        c.launch(pid)
    c.require_ready(c.ids())
    walker = c.testee("py", "restart-before")
    try:
        before = walk_tree(walker, "/")
    finally:
        walker.close()
    stubborn = c.stop_all(15)
    require(not stubborn, f"SIGTERM did not stop {stubborn} (10 s allowed, 15 s waited)")
    started = time.monotonic()
    for role in ("kv", "meta", "chunk", "gc"):
        for pid in c.ids(role):
            c.launch(pid)
    c.require_ready(c.ids())
    ready_s = time.monotonic() - started
    walker = c.testee("py", "restart-after")
    try:
        after = walk_tree(walker, "/")
    finally:
        walker.close()
    require(set(before) == set(after), f"names changed across restart: lost {sorted(set(before) - set(after))[:5]}, "
                                       f"new {sorted(set(after) - set(before))[:5]}")
    for path, entry in before.items():
        require(after[path] == entry, f"{path} changed across restart: {entry} -> {after[path]}")
    return {"entries": len(before), "ready_s": ready_s}

