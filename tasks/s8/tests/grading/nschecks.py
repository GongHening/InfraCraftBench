"""Checks for build, regression, namespace semantics, histories, client
libraries, metrics and restart persistence. Each function takes a
harness.SeedRun (or a BuildRun for the build) and returns evidence on PASS."""
import errno as errno_module
import json
from pathlib import Path
import re
import shutil
import threading
import time
import xml.etree.ElementTree as ET

import content
import history
import metrics as prom
import nsmodel
import workload
from common import MiB, Violation, need, require
from harness import ARTIFACTS, run
from helpers import Sequential, expect_err, join, link_audit, ok, verify_path, walk_tree, write_tokened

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
    rc = run(["bash", "build.sh"], ctx.src, ctx.env, ctx.out / "build.log", 1800)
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
    rc = run(["bash", "selftest.sh", "--inventory", inventory, "--out", str(reports / "selftest.xml")],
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
        rc = run(["bash", "deploy.sh", "--local", "--state-dir", str(state)], ctx.src, ctx.env,
                 ctx.work / "deploy-local.log", 180)
        if rc == 0:
            break
        run(["bash", "stop.sh", "--state-dir", str(state)], ctx.src, ctx.env, ctx.work / "deploy-local.log", 60)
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
        rc = run(["bash", "stop.sh", "--state-dir", str(state)], ctx.src, ctx.env, ctx.work / "deploy-local.log", 60)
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
    require(all(g >= 0.12 * total for g in growth.values()), f"directory inodes not spread over shards: {growth}")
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


def histories_coordinator_kill(ctx):
    c = ctx.cluster
    victim = f"meta-{ctx.rng_for('coordinator').randrange(1, 4)}"
    cell = workload.CellRun(c, f"/coord-{ctx.seed}", 16, f"coord{ctx.seed}")
    cell.setup()
    probe = {}

    def coordinator_fault():
        start = time.monotonic()
        time.sleep(8.0)
        c.kill(victim)
        time.sleep(max(0.0, start + 23.0 - time.monotonic()))
        probe["slowest"], probe["problems"] = cell.walk(client="probe")
        time.sleep(max(0.0, start + 38.0 - time.monotonic()))
        c.launch(victim)

    cell.run(writers=2, readers=1, duration=45, think=(0.3, 0.6), writer_mix=workload.RENAME_HEAVY,
             side=coordinator_fault)
    c.require_ready([victim])
    cell.walk()
    require(not probe.get("problems"), f"in-doubt operations not resolved 15 s after the kill: {probe.get('problems', [])[:5]}")
    counts = cell.counts()
    need(counts["ok"] >= 1500, f"vacuous history: only {counts['ok']} successful operations")
    verdict = history.check_cells(cell.cells_for_checker())
    require(verdict["linearizable"], f"history across coordinator crash not linearizable: {verdict}")
    return {"victim": victim, "probe_slowest_s": probe.get("slowest"), **counts}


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


def deadline_semantics(ctx):
    c = ctx.cluster
    metas = c.ids("meta")
    t = c.testee("c", "deadline")
    base = f"/deadline-{ctx.seed}"
    ok(t.call("mkdir", base))

    def pause_all(delay, duration):
        time.sleep(delay)
        for m in metas:
            c.pause(m)
        time.sleep(duration)
        for m in metas:
            c.resume(m)

    th = threading.Thread(target=pause_all, args=(0.0, 15.0))
    th.start()
    time.sleep(0.2)
    reply = t.call("mkdir", f"{base}/long", timeout=30)
    th.join()
    require(reply.errname == "ETIMEDOUT", f"mkdir during a 15 s metadata outage returned {reply.describe()}")
    require(9.0 <= reply.elapsed <= 11.5, f"ETIMEDOUT after {reply.elapsed:.2f} s, outside [9.0, 11.5] s")
    exists = t.call("stat", f"{base}/long")
    again = t.call("mkdir", f"{base}/long")
    require((exists.ok and again.errname == "EEXIST") or (exists.errname == "ENOENT" and again.ok),
            f"ambiguous mkdir left an inconsistent state: stat {exists.describe()}, retry {again.describe()}")
    root = int(ok(t.call("stat", base)).values[0])
    seq = Sequential(t, base, root)
    seq.state = seq.state.with_changes(additions=[(("long",), (nsmodel.DIR, int(ok(t.call("stat", f"{base}/long")).values[0])))])
    rng = ctx.rng_for("deadline")
    steps = 0
    for i in range(20):
        op = ("create", "rename", "link", "mkdir")[i % 4]
        args = {"create": (f"f{i}",), "mkdir": (f"d{i}",), "rename": (f"f{i - 1}", f"long/r{i}"),
                "link": (f"long/r{i - 1}", f"l{i}")}[op]
        th = threading.Thread(target=pause_all, args=(rng.uniform(0.005, 0.02), 2.0))
        th.start()
        result = seq.do(op, *args)
        th.join()
        require(result.errname not in ("ETIMEDOUT", "EAGAIN"), f"{op}{args} under a 2 s pause returned {result.describe()}")
        steps += 1
    t.close()
    return {"timeout_elapsed_s": reply.elapsed, "paused_steps": steps}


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

