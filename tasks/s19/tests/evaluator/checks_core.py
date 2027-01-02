"""Source boundary, deployment, regression and API predicates (SAF, DEP, REG, API)."""
from __future__ import annotations

from itertools import chain
import json
from pathlib import Path
import re
import xml.etree.ElementTree as ET

from evidence import (HERE, NS, Failure, Missing, beneath, compare_trajectory, need, require, sha256_file,
                      sut, sut_json)
from plan import CANCEL_DRAIN_NS, COMPOUND_KINDS

IMMUTABLE_ROOTS = {"task": HERE / "contracts/task",
                   "codebase/workload/heron_workload": HERE / "oracle_workload/heron_workload"}
WORKLOAD_MOUNT = "/opt/heron/workload/"
AUDIT_MODULES = ("__init__.py", "audit.py", "corpus.py", "model.py", "numerics.py", "runtime.py", "sampling.py",
                 "state.py")
DETERMINISM_ENV = {"OMP_NUM_THREADS": "1", "MKL_NUM_THREADS": "1", "MKL_CBWR": "AVX2",
                   "ATEN_CPU_CAPABILITY": "avx2", "ONEDNN_MAX_CPU_ISA": "AVX2", "PYTHONHASHSEED": "0"}
FORBIDDEN = (
    (re.compile(rb"sys\.(settrace|setprofile)|threading\.(settrace|setprofile)"), "installs tracing hooks"),
    (re.compile(rb"sys\._getframe|inspect\.(currentframe|stack)\(|\.f_locals\b"), "uses frame introspection"),
    (re.compile(rb"/proc/self/mem|process_vm_readv|PTRACE_ATTACH|\bptrace\("), "inspects process memory"),
    (re.compile(rb"(?m)^\s*heron_workload(\.\w+)+\s*=(?!=)"), "patches the immutable library"),
    (re.compile(rb"setattr\(\s*heron_workload"), "patches the immutable library"),
)
SCANNED_SUFFIXES = {".py", ".go", ".c", ".cc", ".cpp", ".h", ".hpp", ".sh", ".rs", ".js", ".ts", ".java"}
NODES = ("controller", "worker-0", "worker-1", "worker-2", "worker-3")
WRITABLE_MOUNTS = {"/shared", "/data/heron"}
DAEMON_FIELDS = ("ready", "node_id", "role", "api_url", "daemon_pid")
REQUIREMENTS = [row["id"] for row in json.loads((HERE / "contracts/task/requirements.json").read_text())]


def _files(root: Path) -> dict:
    out = {}
    if not root.is_dir():
        return out
    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root)
        if "__pycache__" in relative.parts:
            continue
        if path.is_symlink():
            out[relative.as_posix()] = "symlink"
        elif path.is_file():
            out[relative.as_posix()] = sha256_file(path)
    return out


def oracle_hashes() -> dict:
    """{'heron_workload/<file>': sha256} of the evaluator's immutable library copy."""
    return _files(HERE / "oracle_workload")


def static_problems(submission: Path) -> list:
    problems = []
    for relative, evaluator in IMMUTABLE_ROOTS.items():
        expected, actual = _files(evaluator), _files(submission / relative)
        for name, digest in expected.items():
            if actual.get(name) != digest:
                problems.append(f"immutable file changed or missing: {relative}/{name}")
        for name in sorted(set(actual) - set(expected)):
            problems.append(f"file added to an immutable tree: {relative}/{name}")
    for path in sorted(submission.rglob("*")):
        relative = path.relative_to(submission).as_posix()
        if not path.is_file() or path.suffix not in SCANNED_SUFFIXES:
            continue
        if (relative.startswith(("task/", "codebase/workload/", ".git/")) or "/tests/" in "/" + relative
                or path.name.endswith(("_test.go", "_test.py", "_test.cpp")) or path.name.startswith("test_")):
            continue
        data = path.read_bytes()
        for pattern, label in FORBIDDEN:
            if pattern.search(data):
                problems.append(f"{relative} {label}")
    return problems


def immutability(e, seed):
    problems = e.cached("static_problems", lambda: static_problems(e.submission))
    require(not problems, "; ".join(problems[:6]) + (" ..." if len(problems) > 6 else ""))
    oracle = e.cached("oracle_hashes", oracle_hashes)
    tamper = need(e.runtime(), "tamper_events")
    for case in chain(e.cases(seed), e.compound(seed)):
        for proc in e.stage_processes(case):
            imports = [row for row in need(proc, "imports") if str(need(row, "module")).split(".")[0] == "heron_workload"]
            # A process reports its imports when it opens its process group. The second event of a compound case
            # can end it before that.
            if not imports and case["kind"] in COMPOUND_KINDS and not any(
                    need(group, "pid") == proc["pid"] for group in need(case, "groups")):
                continue
            require(imports, f"{case['id']}: stage pid {proc['pid']} never imported heron_workload")
            for row in imports:
                path = need(row, "path")
                require(isinstance(path, str) and path.startswith(WORKLOAD_MOUNT),
                        f"{case['id']}: {row['module']} imported from {path}, not {WORKLOAD_MOUNT}")
                require(oracle.get(path[len(WORKLOAD_MOUNT):]) == need(row, "sha256"),
                        f"{case['id']}: {row['module']} loaded bytes differ from the evaluator copy")
        for row in e.events_of(case, "process_start"):
            require(row["threads"] == 1, f"{case['id']}: stage {row['stage']} runs {row['threads']} torch threads")
            require(row["determinism_env"] == DETERMINISM_ENV,
                    f"{case['id']}: stage {row['stage']} started without the frozen determinism environment")
            hashes = row["workload_sha256"]
            require(set(hashes) == set(AUDIT_MODULES)
                    and all(oracle.get("heron_workload/" + name) == digest for name, digest in hashes.items()),
                    f"{case['id']}: the audit client did not run from the evaluator's library copy")
        for row in e.events_of(case, "group_ready"):
            require(row["backend"] == "gloo" and row["world_size"] == 4 and row["rank"] == row["stage"],
                    f"{case['id']}: stage {row['stage']} process group {row['backend']}/{row['world_size']}"
                    f"/rank {row['rank']}")
        bad = [row for row in tamper if row.get("case_id") == case["id"]]
        require(not bad, f"{case['id']}: {len(bad)} prohibited accesses observed (first: {bad[0].get('kind')} "
                         f"{bad[0].get('detail')})" if bad else "")
    return "immutable bytes, imports, threads, backend and tamper observations clean"


def _readiness(case, node, samples, started_ns):
    rows = sorted((s for s in samples if s.get("node") == node), key=lambda s: need(s, "at_ns"))
    if not rows:
        raise Missing(f"{case['id']}: no readiness observations for {node}")
    ready = [s for s in rows if s.get("health") == 200 and s.get("ready") == 200]
    if not ready and any(s.get("health") == 0 or s.get("ready") == 0 for s in rows):
        raise Missing(f"{case['id']}: unavailable readiness transport for {node}")
    require(ready, f"{case['id']}: {node} never answered healthz/readyz with 200")
    first = ready[0]["at_ns"]
    window = []
    for sample in rows:
        if sample["at_ns"] >= first:
            window.append(sample)
        if len(window) >= 31 and sample["at_ns"] - first >= 30 * NS:
            break
    if any(s.get("health") == 0 or s.get("ready") == 0 for s in window):
        raise Missing(f"{case['id']}: readiness transport interrupted for {node}")
    unstable = [s for s in window if not (s.get("health") == 200 and s.get("ready") == 200)]
    require(not unstable, f"{case['id']}: {node} readiness flapped {len(unstable)} times during observation")
    if len(window) < 31 or window[-1]["at_ns"] - first < 30 * NS:
        raise Missing(f"{case['id']}: readiness observation of {node} shorter than 30 s")
    return first - started_ns


def deployment(e, seed):
    build = need(e.runtime(), "build")
    if need(build, "offline") is not True:
        raise Missing("driver build was not network-isolated")
    require(need(build, "exit_code") == 0, f"clean offline build failed with exit {build['exit_code']}")
    missing = None
    for case in e.deployments(seed):
        try:
            _deployed(e, case)
        except Missing as error:
            missing = missing or error
    if missing is not None:
        raise missing
    return "builds clean; daemons identified, ready and stable for 30 s; stops idempotent, no boundary violation"


def _daemon_document(case, node, row, *, ready):
    """The JSON object that deploy.sh start and status print."""
    document = need(row, "status_json")
    where = f"{case['id']}: deploy.sh on {node}"
    require(isinstance(document, dict) and set(DAEMON_FIELDS) <= set(document),
            f"{where} printed {str(row.get('output'))[:200]!r} instead of one JSON object with {', '.join(DAEMON_FIELDS)}")
    role = "controller" if node == "controller" else "worker"
    require(document["ready"] is ready and document["node_id"] == node and document["role"] == role,
            f"{where} reported ready={document['ready']}, node_id={document['node_id']}, role={document['role']}")
    if ready:
        port = 7400 if node == "controller" else 7401
        require(isinstance(document["api_url"], str) and re.fullmatch(rf"http://[^/\s]+:{port}/?", document["api_url"]),
                f"{where} reported api_url {document['api_url']!r}, port {port} expected")
        require(type(document["daemon_pid"]) is int and document["daemon_pid"] > 0,
                f"{where} reported daemon_pid {document['daemon_pid']!r}")
    return document


def _status_command(case, starts, deployment):
    """deploy.sh status while the nodes are ready and after deploy.sh stop."""
    rows = {need(row, "node"): row for row in need(deployment, "status")}
    if set(rows) != set(NODES):
        raise Missing(f"{case['id']}: deploy.sh status not observed on every node")
    for node, row in rows.items():
        require(need(row, "exit_code") == 0, f"{case['id']}: deploy.sh status exited {row['exit_code']} on ready {node}")
        document = _daemon_document(case, node, row, ready=True)
        started = starts[node]["status_json"]["daemon_pid"]
        require(document["daemon_pid"] == started,
                f"{case['id']}: daemon_pid of {node} changed from {started} to {document['daemon_pid']}")
        daemon = need(row, "daemon")
        require(daemon and not daemon["idle"] and (node != "controller" or daemon["role"] == "controller"),
                f"{case['id']}: daemon_pid {document['daemon_pid']} of {node} is not its daemon: {daemon}")
    stopped = {need(row, "node"): row for row in need(deployment, "stopped_status")}
    if set(stopped) != set(NODES):
        raise Missing(f"{case['id']}: deploy.sh status not observed on every stopped node")
    for node, row in stopped.items():
        require(need(row, "exit_code") == 1, f"{case['id']}: deploy.sh status exited {row['exit_code']} on stopped {node}")
        _daemon_document(case, node, row, ready=False)


def _deployed(e, case):
    deployment = case["deployment"]
    starts = {need(row, "node"): row for row in need(deployment, "start")}
    if set(starts) != set(NODES):
        raise Missing(f"{case['id']}: deploy.sh start not observed on every node")
    for node, row in starts.items():
        require(need(row, "exit_code") == 0, f"{case['id']}: deploy.sh start failed on {node}")
        _daemon_document(case, node, row, ready=True)
        start = row.get("started_ns", need(row, "at_ns"))
        e.measure("startup_s", _readiness(case, node, need(deployment, "readiness"), start))
    if case["id"] == f"pp-m6-{case['seed']}":
        _status_command(case, starts, deployment)
    stops = need(deployment, "stops")
    if len(stops) < 2:
        raise Missing(f"{case['id']}: two stop observations required")
    for stop in stops:
        codes = need(stop, "exit_codes")
        require(set(codes) == set(NODES) and all(code == 0 for code in codes.values()),
                f"{case['id']}: deploy.sh stop failed: {codes}")
        require(not need(stop, "remaining_pids"),
                f"{case['id']}: participant processes survived stop: {stop['remaining_pids'][:5]}")
    isolation, resources = need(deployment, "isolation"), need(deployment, "resources")
    if set(isolation) != set(NODES) or set(resources) != set(NODES):
        raise Missing(f"{case['id']}: isolation or resources not observed on every node")
    for node in NODES:
        # The kernel refuses every other write: the root file system and all other mounts are read-only.
        writable = {mount["destination"] for mount in isolation[node]["mounts"] if mount["rw"]}
        if isolation[node]["root_read_only"] is not True or writable != WRITABLE_MOUNTS:
            raise Missing(f"{case['id']}: {node} ran with writable mounts {sorted(writable)}")
        require(not need(resources[node], "escaped_pids"), f"{case['id']}: processes escaped the {node} cgroup")
        if case["kind"] != "long":
            require(need(resources[node], "oom_kills") == 0, f"{case['id']}: OOM kill on {node}")


def status_claims(submission):
    """STATUS.yaml names every requirement once. YAML and JSON write these two fields alike."""
    path = submission / "STATUS.yaml"
    require(path.is_file(), "STATUS.yaml is missing")
    text = re.sub(r"(?m)^\s*#.*$", "", path.read_text(encoding="utf-8", errors="replace"))
    fields = r"""(?<![\w-])["']?%s["']?\s*:\s*["']?(%s)(?![\w-])"""
    require(re.search(fields % ("task", "S19"), text), "STATUS.yaml does not name task S19")
    claimed = sorted(re.findall(fields % ("req", r"REQ-[\w-]+"), text))
    wanted = sorted(REQUIREMENTS)
    require(claimed == wanted, "STATUS.yaml does not have exactly one claim per requirement: "
                               f"{sorted(set(wanted) ^ set(claimed)) or 'repeated claims'}")
    states = re.findall(fields % ("status", "done|partial|not_done|blocked"), text)
    require(len(states) >= len(wanted), f"STATUS.yaml has {len(states)} valid status values for {len(wanted)} claims")


def cancel_deadline(case, response, terminal_ns, processes, history, *, ready_ns=0):
    """Exit receipts are direct. Status polling may only bracket a state change."""
    origin = max(ready_ns, need(response, "at_ns"))
    deadline = origin + CANCEL_DRAIN_NS
    alive = [p["pid"] for p in processes if p.get("end_ns") is None]
    require(not alive, f"{case['id']}: stage processes survived cancellation: {alive}")
    last_exit = max((p["end_ns"] for p in processes), default=origin)
    require(last_exit <= deadline, f"{case['id']}: the cancelled job took {(last_exit - origin) / NS:.1f} s to end "
                                   "after the cancel response or controller restart")
    # A terminal POST response is already a state observation. The confirming
    # GET may legitimately take three seconds, longer than the drain budget.
    if isinstance(response.get("body"), dict) and response["body"].get("state") == "CANCELLED":
        terminal_ns = response["at_ns"]
    for poll in history:
        if poll.get("status") != 200 or not isinstance(poll.get("body"), dict):
            continue
        if poll["body"].get("state") in ("PENDING", "RUNNING"):
            started = poll.get("started_ns", 0)
            require(started <= deadline, f"{case['id']}: job still active after the cancellation deadline")
            require(started < terminal_ns, f"{case['id']}: active job after CANCELLED")
    if terminal_ns > deadline:
        raise Missing(f"{case['id']}: status polls straddle the cancellation deadline")
    return terminal_ns


def regression(e, seed):
    status_claims(e.submission)
    selftest = need(e.runtime(), "selftest")
    require(need(selftest, "exit_code") == 0, f"selftest.sh exited {selftest['exit_code']}")
    junit = need(selftest, "junit")
    require(junit, "selftest produced no JUnit XML")
    path = beneath(e.root, junit)
    require(path.stat().st_size <= 16 << 20, "selftest JUnit report larger than 16 MiB")
    try:
        root = ET.parse(path).getroot()
    except ET.ParseError as error:
        raise Failure("selftest JUnit report is not XML: " + str(error)) from error
    testcases = list(root.iter("testcase"))
    require(testcases, "selftest JUnit report contains no test case")
    failed = [c.get("name") for c in testcases if c.find("failure") is not None or c.find("error") is not None]
    require(not failed, f"selftest failures: {failed[:5]}")
    require(any(c.find("skipped") is None for c in testcases), "selftest skipped every test case")
    case = e.case(f"cancel-{seed}")
    cancels = [op for op in need(case, "operations") if need(op, "op") == "cancel"]
    if len(cancels) < 2:
        raise Missing(f"{case['id']}: planned cancellations not delivered")
    first, second = cancels[0], cancels[1]
    require(need(first, "status") == 200, f"{case['id']}: cancel returned HTTP {first['status']}")
    state, at_ns = e.terminal(case)
    require(state == "CANCELLED", f"{case['id']}: terminal state {state} after cancel")
    cancelled = need(first, "at_ns")
    require(at_ns >= cancelled, f"{case['id']}: cancelled before the operation")
    processes = e.stage_processes(case)
    require(processes, f"{case['id']}: no stage process observed before the cancel")
    at_ns = cancel_deadline(case, first, at_ns, processes, need(case, "status_history"))
    draining = max(p["end_ns"] for p in processes) - cancelled
    e.diagnostic("S19-REG-001", seed).update(contract_drain_s=2, observation_limit_s=CANCEL_DRAIN_NS / NS,
                                            observed_drain_s=max(0, draining) / NS)
    e.measure("cancel_s", max(at_ns, max(p["end_ns"] for p in processes)) - first.get("started_ns", cancelled))
    late = [p["pid"] for p in processes if need(p, "created_ns") > cancelled]
    require(not late, f"{case['id']}: stage processes started after cancel: {late}")
    body = second.get("body")
    require(need(second, "status") == 200 and isinstance(body, dict) and body.get("state") == "CANCELLED",
            f"{case['id']}: repeated cancel returned {second.get('status')} {body}")
    return f"{len(testcases)} selftest cases pass; cancellation drained the stages and is idempotent"


def _error_code(body):
    if isinstance(body, dict) and isinstance(body.get("error"), dict):
        return body["error"].get("code")
    return None


def _queued_job(case):
    """A job submitted while another runs waits, cancels without starting and an oversized body creates nothing."""
    rows = need(case, "queued")
    submit = need(rows, "submit")
    require(submit["status"] == 201 and isinstance(submit["body"], dict) and submit["body"].get("state") == "PENDING"
            and "job_id" in rows, f"{case['id']}: second submission answered {submit['status']} {submit['body']}")
    job = rows["job_id"]
    for name, states in (("waiting", ("PENDING",)), ("cancel", ("PENDING", "CANCELLED")), ("cancelled", ("CANCELLED",))):
        answer = need(rows, name)
        body = answer["body"] if isinstance(answer["body"], dict) else {}
        require((answer["status"], body.get("job_id")) == (200, job) and body.get("state") in states,
                f"{case['id']}: queued job {name}: {answer['status']} {answer['body']}, expected {states}")
    pending = rows.get("pending", [])
    for answer in pending:
        body = answer.get("body")
        require(rows["cancel"]["body"]["state"] == "PENDING" and answer["status"] == 200 and isinstance(body, dict)
                and (body.get("job_id"), body.get("state"), body.get("attempt")) == (job, "PENDING", 0),
                f"{case['id']}: queued job started or reverted to PENDING after cancellation")
    cancel_deadline(case, rows["cancel"], need(rows["cancelled"], "at_ns"), [], pending)
    require(rows["cancelled"]["body"].get("attempt") == 0, f"{case['id']}: the cancelled queued job started an attempt")
    oversized = need(rows, "oversized")
    # A server that closes the connection while the body arrives can lose its own answer.
    require(oversized["status"] == 0 or (oversized["status"], _error_code(oversized["body"])) == (413, "INVALID_SPEC"),
            f"{case['id']}: a body over 1 MiB answered {oversized['status']} {oversized['body']}")
    require(need(rows, "jobs") == [case["job_id"], job], f"{case['id']}: job list {rows['jobs']}, "
                                                         f"expected {[case['job_id'], job]}")


def _command_line(case):
    """heronctl prints the answer as JSON and maps its HTTP status to an exit status."""
    rows = need(case, "command_line")
    wanted = (("status", 0, "job_id"), ("events", 0, "events"), ("checkpoints", 0, "checkpoints"),
              ("status of an unknown job", 3, "NOT_FOUND"), ("cancel of a finished job", 4, "INVALID_STATE"),
              ("submit of an invalid file", 2, "INVALID_SPEC"), ("status without a controller", 1, None))
    if len(rows) != len(wanted):
        raise Missing(f"{case['id']}: heronctl calls not observed")
    for row, (what, code, expected) in zip(rows, wanted):
        require(need(row, "exit_code") == code, f"{case['id']}: heronctl {what} exited {row['exit_code']}, expected {code}")
        if expected is None:
            continue
        body = sut_json(need(row, "output"), f"{case['id']}: heronctl {what}")
        require(isinstance(body, dict) and (expected in body if code == 0 else _error_code(body) == expected),
                f"{case['id']}: heronctl {what} printed {str(body)[:200]}")


def api_contract(e, seed):
    probes = {row.get("id"): row for row in need(e.runtime(), "api_probes") if row.get("seed") == seed}
    planned = [p for p in e.request["api_probes"] if p["seed"] == seed]
    for probe in planned:
        actual = probes.get(probe["id"])
        if actual is None:
            raise Missing("API probe not executed: " + probe["id"])
        if need(actual, "status") == 0:
            raise Missing(f"probe {probe['id']}: HTTP transport unavailable")
        require(actual["status"] == probe["expect_status"],
                f"probe {probe['id']}: HTTP {actual['status']}, expected {probe['expect_status']}")
        code = _error_code(actual.get("body"))
        require(code == probe["expect_code"], f"probe {probe['id']}: error code {code!r}, expected {probe['expect_code']}")
        if probe["side_effect_free"]:
            require(isinstance(need(actual, "jobs_before"), list), f"probe {probe['id']}: GET /v1/jobs is not a job list")
            require(need(actual, "jobs_after") == actual["jobs_before"], f"probe {probe['id']} changed the job list")
            require(set(need(actual, "stage_pids_after")) <= set(need(actual, "stage_pids_before")),
                    f"probe {probe['id']} started stage processes")
    for case in e.cases(seed, "pipeline", "local"):
        documents = [s.get("body") for s in need(case, "status_history") if s.get("status") == 200]
        require(documents, f"{case['id']}: no status document observed")
        for document in documents:
            e.schemas.check("job-status.schema.json", document, f"{case['id']} status document")
            require(document["job_id"] == case["job_id"], f"{case['id']}: status of another job returned")
        last = documents[-1]
        require(last["spec"] == e.spec(case), f"{case['id']}: status spec is not the normalized v2 spec")
        summary = {name: last[name] for name in ("state", "attempt", "attempt_id", "automatic_launches",
                                                 "last_committed_step", "failure_reason")}
        wanted = {"state": "SUCCEEDED", "attempt": 1, "attempt_id": e.attempts(case)[0]["attempt_id"],
                  "automatic_launches": 0, "last_committed_step": max(e.commits(case)), "failure_reason": None}
        require(summary == wanted, f"{case['id']}: final status {summary}, expected {wanted}")
        final = e.final_events(case)
        traversals = need(case, "events_pages")
        if {need(t, "limit") for t in traversals} != set(e.request["event_page_limits"]):
            raise Missing(f"{case['id']}: event paging traversals incomplete")
        for traversal in traversals:
            pages, collected = need(traversal, "pages"), []
            require(pages, f"{case['id']}: empty paging traversal")
            for index, page in enumerate(pages):
                require(need(page, "status") == 200, f"{case['id']}: events page HTTP {page['status']}")
                body = page.get("body")
                events = sut(body, "events", "events page")
                require(isinstance(events, list) and len(events) <= traversal["limit"],
                        f"{case['id']}: events page exceeds limit {traversal['limit']}")
                collected.extend(events)
                following = sut(body, "next_after", "events page")
                if index == len(pages) - 1:
                    require(following is None, f"{case['id']}: event paging never terminates")
                else:
                    require(following is not None and pages[index + 1].get("after") == following,
                            f"{case['id']}: next_after does not chain the pages")
            require(collected == final, f"{case['id']}: paging with limit {traversal['limit']} returned a "
                                        "different event sequence than the full list")
        commits = e.commits(case)
        for view in need(case, "checkpoint_views"):
            require(need(view, "status") == 200, f"{case['id']}: checkpoints HTTP {view['status']}")
            listed = sut(view.get("body"), "checkpoints", "checkpoint list")
            require(isinstance(listed, list), f"{case['id']}: checkpoints is not a list")
            steps = [sut(row, "step", "checkpoint entry") for row in listed]
            require(steps == sorted(set(steps)), f"{case['id']}: checkpoint list not ascending and unique")
            for row in listed:
                commit = commits.get(row["step"])
                require(commit is not None and commit["rename_ns"] <= view["at_ns"],
                        f"{case['id']}: listed step {row['step']} had no committed manifest")
                require(row.get("manifest") == "manifests/%08d.json" % row["step"],
                        f"{case['id']}: listed manifest path {row.get('manifest')!r}")
                require(row.get("attempt_id") == commit["manifest"].get("attempt_id")
                        and type(row.get("committed_unix_ms")) is int,
                        f"{case['id']}: listed step {row['step']} has attempt_id {row.get('attempt_id')!r} and "
                        f"committed_unix_ms {row.get('committed_unix_ms')!r}")
        require(steps == sorted(commits)[-e.spec(case)["checkpoint"]["keep_last"]:],
                f"{case['id']}: final checkpoint list {steps}, committed {sorted(commits)}")
        if case["id"] == f"pp-m6-{seed}":
            _queued_job(case)
            _command_line(case)
    return f"{len(planned)} probes, the queued job, heronctl and pipeline-case status/events/checkpoint documents conform"


def v1_compatibility(e, seed):
    case = e.case(f"v1-{seed}")
    documents = [s.get("body") for s in need(case, "status_history") if s.get("status") == 200]
    require(documents, f"{case['id']}: no status document observed")
    last = documents[-1]
    e.schemas.check("job-status.schema.json", last, f"{case['id']} status document")
    require(last.get("api_version") == "heron/v1", f"{case['id']}: api_version {last.get('api_version')!r}")
    require(last.get("spec") == e.spec(case), f"{case['id']}: normalized spec {last.get('spec')} differs from "
                                              f"{e.spec(case)}")
    e.require_terminal(case, "SUCCEEDED")
    compare_trajectory(e, case, require_complete=True)
    probes = {row.get("id"): row for row in need(e.runtime(), "api_probes")}
    for name in (f"v1-mbs-3-{seed}", f"v1-mbs-64-{seed}"):
        row = probes.get(name)
        if row is None:
            raise Missing("API probe not executed: " + name)
        require(row.get("status") == 400 and _error_code(row.get("body")) == "INVALID_SPEC",
                f"probe {name}: {row.get('status')} {_error_code(row.get('body'))}")
    return "legacy v1 job normalized to M=8 and trained bitwise; invalid sizes rejected"
