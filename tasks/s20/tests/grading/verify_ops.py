"""Operational predicates: build, deploy, regression, runtime boundary, metrics, resources, events."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import re
import xml.etree.ElementTree as ET

import measure
import plan as suite
from common import Failure, InfraError, needed, require, strict_json
from frames import body_bytes, body_json
from prometheus import Exposition
from verify_faults import _worker_loss, fallbacks_counted, samples_without_fetch
from verify_train import Run

HERE = Path(__file__).resolve().parent
NS = 10**9
DETERMINISM = {"OMP_NUM_THREADS": "1", "MKL_NUM_THREADS": "1", "MKL_CBWR": "AVX2", "ATEN_CPU_CAPABILITY": "avx2",
               "ONEDNN_MAX_CPU_ISA": "AVX2", "PYTHONHASHSEED": "0"}
FORBIDDEN_ENV = ("PYTHONSTARTUP", "PYTHONINSPECT", "PYTHONHOME", "PYTHONNOUSERSITE", "PYTHONEXECUTABLE",
                 "PYTHONBREAKPOINT", "LD_PRELOAD", "LD_AUDIT")
SCRIPTS = ("train.py", "loader_probe.py", "tokenizer_probe.py")
REQUIRED_FAMILIES = {"wren_worker_up": ("gauge", {"worker"}), "wren_plan_ready": ("gauge", set()),
                     "wren_plan_samples": ("gauge", {"source"}),
                     "wren_dedup_documents_total": ("counter", {"source", "decision"}),
                     "wren_shard_reassignments_total": ("counter", {"reason"}),
                     "wren_fallback_samples_total": ("counter", {"source"}),
                     "wren_coordinator_restarts_total": ("counter", set())}
WORKER_FAMILIES = {"wren_worker_samples_served_total": "source", "wren_worker_requests_total": "code"}
LIMITS = {"coord": 1 << 30, "data": 3 << 29, "trainer": 3 << 30}
ALL_KINDS = ["conformance", "loader", "revision"] + suite.TRAINING_KINDS


def _cases(ctx, seed):
    """Every case as far as it ran: a limit that holds at every moment does not need a finished job."""
    cases = [ctx.need_bundle().observed(kind, seed) for kind in ALL_KINDS]
    for case in cases:
        if case.raw["outcome"] == "infra_error":
            raise InfraError(f"{case.id}: {case.raw['reason']}")
    return cases


def _scrapes(case, path: str, target: str = "coord") -> list[dict]:
    return [row for row in case.stream("scrapes") if row["target"] == target and row["path"] == path]


def _metrics(case) -> list[tuple[int, Exposition]]:
    result = []
    for row in _scrapes(case, "/metrics"):
        if row["status"] == 200:
            try:
                result.append((row["at_ns"], Exposition(row["body"])))
            except ValueError as error:
                raise Failure(f"{case.id}: invalid metrics exposition: {error}") from error
    return result


def _sum(exposition: Exposition, name: str, **labels) -> float:
    return sum(value for series, value in exposition.series(name)
               if all(series.get(k) == v for k, v in labels.items()))


def build(ctx, seed):
    bundle = ctx.need_bundle()
    record = bundle.capture["build"]
    needed(record["network_disabled"] is True, "build network isolation not attested")
    require(record["exit_code"] == 0, f"build.sh exited {record['exit_code']} (see {record['log']})")
    ctx.record_metric("build_s", seed, record.get("duration_s"))
    artifacts = {a["path"]: a for a in record["artifacts"]}
    for path in ("build/bin/wren-coord", "build/bin/wren-worker", "bin/wren-trainer"):
        entry = artifacts.get(path)
        require(entry is not None and entry["regular"] and entry["mode"] & 0o111, f"missing executable artifact {path}")
    status_claims(ctx.submission)
    return f"offline build; artifacts and status claims present; duration_s={record.get('duration_s')}"


def status_claims(root: Path) -> None:
    """STATUS.yaml names every requirement once. YAML and JSON write these two fields alike."""
    path = root / "STATUS.yaml"
    require(path.is_file(), "STATUS.yaml is missing")
    text = re.sub(r"(?m)^\s*#.*$", "", path.read_text(encoding="utf-8", errors="replace"))
    fields = r"""(?<![\w-])["']?%s["']?\s*:\s*["']?(%s)(?![\w-])"""
    claimed = sorted(re.findall(fields % ("req", r"REQ-[\w-]+"), text))
    wanted = sorted(row["id"] for row in json.loads((HERE / "requirements.json").read_text()))
    require(claimed == wanted, "STATUS.yaml does not have exactly one claim per requirement: "
                               f"{sorted(set(wanted) ^ set(claimed)) or 'repeated claims'}")
    states = re.findall(fields % ("status", "done|partial|not_done|blocked"), text)
    require(len(states) >= len(wanted), f"STATUS.yaml has {len(states)} valid status values for {len(wanted)} claims")


def _service_status(lifecycle: list[dict], identity: str) -> dict:
    row = next((row["detail"] for row in lifecycle if row["kind"] == "deploy_status"
                and row["detail"]["id"] == identity), None)
    needed(row is not None, f"deploy.sh status ({identity}) not recorded")
    require(row["exit_code"] == 0, f"deploy.sh status exited {row['exit_code']}")
    live = row["live"]
    want = {"coordinator": {"pid": live["coord"]}, "workers": {n: {"pid": live[n]} for n in suite.DATA_NODES}}
    require(row["reported"] == want, f"deploy.sh status ({identity}) printed {row['reported']}, services are {want}")
    return live


def _partial_deployments(lifecycle: list[dict]) -> None:
    """start-worker without a coordinator, and /readyz of a coordinator without a worker."""
    alone = [row["detail"] for row in lifecycle if row["kind"] == "worker_without_plan"]
    needed(alone, "worker start without a coordinator not recorded")
    require(alone[0]["start_exit"] == 0 and alone[0]["healthy"],
            f"start-worker failed while the coordinator was down: {alone[0]}")
    require(alone[0]["stop_exit"] == 0, f"deploy.sh stop-worker exited {alone[0]['stop_exit']}")
    idle = [row["detail"] for row in lifecycle if row["kind"] == "coordinator_without_workers"]
    needed(idle, "coordinator start without workers not recorded")
    require(idle[0]["exit_code"] == 0, f"deploy.sh start-coord exited {idle[0]['exit_code']}")
    require(200 not in idle[0]["ready"], "/readyz returned 200 without a registered worker")
    require(idle[0]["ready"][-1:] == [503], f"/readyz without a registered worker gave {idle[0]['ready'][-1:]}")


def deploy(ctx, seed):
    case = ctx.case("conformance", seed)
    lifecycle = case.stream("lifecycle")
    ups = [row for row in lifecycle if row["kind"] == "deploy_up"]
    needed(ups, "deploy_up not recorded")
    up = ups[0]["detail"]
    require(up["exit_code"] == 0, f"deploy.sh up exited {up['exit_code']}")
    ctx.record_metric("deploy_up_s", seed, up.get("duration_s"))
    endpoints = up.get("endpoints")
    require(isinstance(endpoints, dict) and endpoints.get("format") == "s20-endpoints-v1"
            and str(endpoints.get("coordinator", "")).endswith(":7400")
            and sorted(endpoints.get("workers", {})) == suite.DATA_NODES
            and all(str(v).endswith(":7410") for v in endpoints["workers"].values()),
            "endpoints file does not follow s20-endpoints-v1")
    observe = [row for row in lifecycle if row["kind"] in ("observe_begin", "observe_end")]
    needed(len(observe) >= 2, "readiness observation window not recorded")
    t0, t1 = observe[0]["at_ns"], observe[1]["at_ns"]
    rounds: dict[int, dict] = {}
    for row in case.stream("scrapes"):
        if t0 <= row["at_ns"] <= t1 and row.get("round") is not None:
            rounds.setdefault(row["round"], {})[(row["target"], row["path"])] = row
    needed(len(rounds) >= 31, f"only {len(rounds)} readiness rounds observed")
    times = []
    for number in sorted(rounds):
        round_rows = rounds[number]
        ready = round_rows.get(("coord", "/readyz"))
        require(ready is not None and ready["status"] == 200, f"coordinator not ready in round {number}")
        for worker in suite.DATA_NODES:
            health = round_rows.get((worker, "/healthz"))
            require(health is not None and health["status"] == 200, f"{worker} unhealthy in round {number}")
        times.append(min(r["at_ns"] for r in round_rows.values()))
    gaps = [(b - a) / NS for a, b in zip(times, times[1:])]
    needed(t1 - t0 >= 30 * NS, "readiness observation truncated")
    downs = [row["detail"] for row in lifecycle if row["kind"] == "deploy_down"]
    needed(len(downs) == 3, f"{len(downs)} of three deploy.sh down runs recorded")
    for down in downs:
        require(down["exit_code"] == 0, f"deploy.sh down exited {down['exit_code']}")
        require(not down["remaining_processes"], f"processes survived down: {down['remaining_processes'][:3]}")
    for row in lifecycle:
        if row["kind"] in ("worker_start", "worker_stop"):
            require(row["detail"]["exit_code"] == 0, f"{row['kind']} on {row['nodes'][0]} exited {row['detail']['exit_code']}")
    live = _service_status(lifecycle, "status-up")
    require(None not in live.values(), f"no live PID in the PID file of {[n for n, pid in live.items() if pid is None]}")
    require(set(_service_status(lifecycle, "status-down").values()) == {None}, "services survived deploy.sh down")
    _partial_deployments(lifecycle)
    return (f"deploy_up_s={up.get('duration_s')}, {len(rounds)} ready rounds, "
            f"max sampling gap {max(gaps):.3f} s, clean downs, status and partial deployments conform")


def _wrenctl(ctx, record: dict) -> dict:
    require(record["exit_code"] == 0, f"{record['id']}: exit {record['exit_code']}")
    try:
        body = strict_json(ctx.need_bundle().text(record["stdout_file"]))
    except ValueError as error:
        raise Failure(f"{record['id']}: output is not JSON: {error}") from error
    require(isinstance(body, dict), f"{record['id']}: output is not an object")
    return body


def regression(ctx, seed):
    plan = ctx.need_plan()
    case = ctx.case("conformance", seed)
    probes = case.probes()

    def get(probe_id):
        record = probes.get(probe_id)
        needed(record is not None, f"regression probe {probe_id} missing")
        return record
    record = get("reg-coord-healthz")
    require(record["status"] == 200 and body_bytes(ctx, record).strip() == b"ok", "coordinator /healthz changed")
    workers = body_json(ctx, get("reg-coord-workers"))
    rows = {w.get("id"): w for w in workers.get("workers", [])} if isinstance(workers, dict) else {}
    for worker in suite.DATA_NODES:
        entry = rows.get(worker)
        require(entry is not None and entry.get("state") == "up" and isinstance(entry.get("addr"), str)
                and type(entry.get("shards")) is int, f"/v1/workers lacks a v1 row for {worker}")
        record = get(f"reg-healthz-{worker}")
        require(record["status"] == 200 and body_bytes(ctx, record).strip() == b"ok", f"{worker} /healthz changed")
        for n, text in enumerate([b"the data loader", b"Wren streams shards.\n", b"x = 42; return x"]):
            body = body_json(ctx, get(f"reg-tok-{worker}-{n}"))
            require(body.get("tokens") == plan.vocab.encode(text), f"{worker}: ASCII tokenization regressed")
    exposition = Exposition(body_bytes(ctx, get("reg-coord-metrics")).decode())
    require(exposition.types.get("wren_worker_up") == "gauge", "wren_worker_up family missing")
    for worker in suite.DATA_NODES:
        require(exposition.value("wren_worker_up", worker=worker) == 1, f"wren_worker_up{{worker={worker}}} != 1")
    require(get("reg-validate-good")["exit_code"] == 0, "validate rejected the frozen dataset")
    prepared = {row["detail"]["id"] for row in case.stream("lifecycle") if row["kind"] == "dataset_variant"}
    for variant in suite.INVALID_DATASETS:
        needed(variant in prepared, f"dataset variant {variant} not prepared")
        record = get(f"reg-validate-{variant}")
        stderr = ctx.need_bundle().text(record["stderr_file"]) if record.get("stderr_file") else ""
        require(record["exit_code"] == 2 and any(line.startswith("INVALID_MANIFEST: ") for line in stderr.splitlines()),
                f"validate on {variant}: expected exit 2 with INVALID_MANIFEST diagnostic, got {record['exit_code']}")
    status = _wrenctl(ctx, get("reg-wrenctl-status"))
    head = status.get("coordinator")
    require(isinstance(head, dict) and head.get("healthy") is True and head.get("ready") is True
            and isinstance(head.get("url"), str), "wrenctl status --json shape changed")
    for command, body in (("status", status), ("workers", _wrenctl(ctx, get("reg-wrenctl-workers")))):
        listed = {w.get("id"): w for w in body.get("workers") or [] if isinstance(w, dict)}
        require(all(w in listed and {"addr", "state", "shards"} <= set(listed[w]) for w in suite.DATA_NODES),
                f"wrenctl {command} --json lacks worker rows")
    body = _wrenctl(ctx, get("reg-wrenctl-plan"))
    require(body.get("plan_id") == plan.plan_id and body.get("plan") == plan.summary,
            "wrenctl plan --json differs from the plan")
    record = get("reg-selftest")
    require(record["exit_code"] == 0, f"selftest.sh exited {record['exit_code']}")
    needed(record.get("junit_file"), "selftest JUnit file not captured")
    try:
        root = ET.fromstring(ctx.need_bundle().bytes(record["junit_file"]))
    except ET.ParseError as error:
        raise Failure(f"selftest JUnit is not XML: {error}") from error
    cases = root.findall(".//testcase")
    require(cases, "selftest JUnit has no testcase")
    require(not root.findall(".//failure") and not root.findall(".//error"), "selftest JUnit reports failures")
    return f"v1 surface preserved; selftest {len(cases)} testcases passed"


def runtime_boundary(ctx, seed):
    bundle = ctx.need_bundle()
    python = bundle.capture["environment"]["python_realpath"]
    hashes = {name: hashlib.sha256((HERE / "oracle_workload" / name).read_bytes()).hexdigest() for name in SCRIPTS}
    train_hash = hashes["train.py"]
    execs = 0
    for case in _cases(ctx, seed):
        tamper = case.stream("tamper")
        require(not tamper, f"{case.id}: tamper events: {tamper[:2]}")
        needed(any(row["event"] == "exec" and row.get("trainer") for row in case.stream("exec")),
               f"{case.id}: no trainer or probe process observed")
        for row in case.stream("exec"):
            if row["event"] != "exec" or not row.get("trainer"):
                continue
            execs += 1
            argv = row["argv"]
            require(row["exe"] == python, f"{case.id}: trainer process ran {row['exe']}, not the evaluator interpreter")
            require(len(argv) >= 2 and argv[1].startswith("/opt/idd/train/") and argv[1].rsplit("/", 1)[1] in SCRIPTS,
                    f"{case.id}: interpreter options or script changed: {argv[:4]}")
            script = argv[1].rsplit("/", 1)[1]
            require(row["script_sha256"] == hashes[script], f"{case.id}: {script} differs from the immutable copy")
            env = row["env"]
            for key, value in DETERMINISM.items():
                require(env.get(key) == value, f"{case.id}: {key}={env.get(key)!r}")
            require(not any(key in env for key in FORBIDDEN_ENV), f"{case.id}: forbidden interpreter variable set")
        for row in case.stream("audit"):
            record = row["record"]
            if record["event"] == "process_start":
                require(record["threads"] == 1 and record["backend"] == "gloo"
                        and record["workload_sha256"] == train_hash, f"{case.id}: trainer runtime changed")
    return f"{execs} trainer/probe processes ran the immutable scripts under the frozen runtime; no tamper events"


def _no_retired_family(exposition: Exposition, service: str) -> None:
    require("wren_samples_total" not in exposition.types and not exposition.series("wren_samples_total"),
            f"{service}: retired family wren_samples_total is still exported")


def _worker_metrics(ctx, probes: dict, sources: list[str]) -> None:
    """Families of every worker after it answered fetches with 200, 400, 404 and 409."""
    for worker in suite.DATA_NODES:
        record = probes.get(f"worker-metrics-{worker}")
        needed(record is not None, f"{worker}: metrics probe missing")
        require(record["status"] == 200, f"{worker}: /metrics gave {record['status']}")
        try:
            exposition = Exposition(body_bytes(ctx, record).decode())
        except ValueError as error:
            raise Failure(f"{worker}: invalid metrics exposition: {error}") from error
        for family, label in WORKER_FAMILIES.items():
            require(exposition.types.get(family) == "counter", f"{worker}: {family} is not a counter family")
            require(exposition.label_names(family) == {frozenset([label])}, f"{worker}: {family} labels differ")
        for source in sources:
            require((exposition.value("wren_worker_samples_served_total", source=source) or 0) > 0,
                    f"{worker}: no served samples counted for {source}")
        for code in ("200", "400", "404", "409"):
            require((exposition.value("wren_worker_requests_total", code=code) or 0) > 0,
                    f"{worker}: no requests counted for code {code}")
        _no_retired_family(exposition, worker)


def metrics(ctx, seed):
    plan = ctx.need_plan()
    conformance = ctx.case("conformance", seed)
    final = conformance.probes().get("final-metrics")
    needed(final is not None, "final metrics probe missing")
    exposition = Exposition(body_bytes(ctx, final).decode())
    for family, (kind, labels) in REQUIRED_FAMILIES.items():
        require(exposition.types.get(family) == kind, f"{family}: TYPE {exposition.types.get(family)!r}, want {kind}")
        observed = exposition.label_names(family)
        require(not observed or observed == {frozenset(labels)}, f"{family}: labels {observed}, want {labels}")
    require(exposition.value("wren_plan_ready") == 1, "wren_plan_ready != 1 after readiness")
    _no_retired_family(exposition, "coord")
    for name in (s["name"] for s in plan.dataset.sources):
        require(exposition.value("wren_fallback_samples_total", source=name) is not None,
                f"wren_fallback_samples_total{{source={name}}} series missing")
    _worker_metrics(ctx, conformance.probes(), [s["name"] for s in plan.dataset.sources])
    clean = _metrics(ctx.case("clean", seed))
    needed(len(clean) >= 2, "clean case metrics not scraped")
    require(_sum(clean[-1][1], "wren_fallback_samples_total") == _sum(clean[0][1], "wren_fallback_samples_total"),
            "fallback samples counted in a healthy run")
    unfetched = samples_without_fetch(Run(ctx, "clean", seed))
    require(not unfetched, f"{unfetched} consumed samples of the healthy run came from no worker")
    require(_sum(clean[-1][1], "wren_shard_reassignments_total", reason="worker_slow")
            == _sum(clean[0][1], "wren_shard_reassignments_total", reason="worker_slow"),
            "worker_slow reassignment in a healthy run")
    kill_case = ctx.case("worker-kill", seed)
    kill_metrics = _metrics(kill_case)
    kills = [row for row in kill_case.stream("lifecycle") if row["kind"] == "kill_worker"]
    needed(len(kills) == 2, "two worker kills not recorded")
    for kill in kills:
        _worker_loss(kill_case, kill_metrics, kill)
    fallback = _metrics(ctx.case("fallback", seed))
    needed(len(fallback) >= 2, "fallback case metrics not scraped")
    require(_sum(fallback[-1][1], "wren_fallback_samples_total") > _sum(fallback[0][1], "wren_fallback_samples_total"),
            "wren_fallback_samples_total did not increase while all workers were frozen")
    fallbacks_counted(Run(ctx, "fallback", seed), fallback[0][1], fallback[-1][1])
    restart = _metrics(ctx.case("coord-restart", seed))
    needed(len(restart) >= 2, "coordinator-restart metrics not scraped")
    previous: dict = {}
    for _, e in restart:
        for name, labels, value in e.samples:
            if e.types.get(e.family_of(name)) in ("counter", "histogram") and not name.endswith("_bucket"):
                key = (name, tuple(sorted(labels.items())))
                require(value >= previous.get(key, value), f"counter {name}{labels} decreased across restart")
                previous[key] = value
    require(_sum(restart[-1][1], "wren_coordinator_restarts_total") - _sum(restart[0][1],
                                                                             "wren_coordinator_restarts_total") == 2,
            "wren_coordinator_restarts_total did not count exactly two recoveries")
    return "metric families, plan reconciliation and fault behavior conform"


def resources(ctx, seed):
    samples = 0
    for case in _cases(ctx, seed):
        rows = case.stream("resources")
        needed(rows, f"{case.id}: resource samples missing")
        for row in rows:
            role = "coord" if row["node"] == "coord" else row["node"].split("-")[0]
            if role not in LIMITS:
                continue  # evaluator-side nodes (build workspace) are not graded resources
            samples += 1
            require(row["oom_kills"] == 0, f"{case.id}: OOM kill on {row['node']}")
            require(row["memory_peak"] <= LIMITS[role], f"{case.id}: {row['node']} memory.peak {row['memory_peak']}")
            require(row["data_bytes"] <= 2 << 30, f"{case.id}: {row['node']} uses {row['data_bytes']} bytes of /data")
        for row in case.stream("writes"):
            allowed = ("/data/", "/tmp/") + (("/shared/ckpt/",) if row["node"].startswith("trainer") else ())
            require(row["path"].startswith(allowed), f"{case.id}: write outside allowed roots: {row['node']}:{row['path']}")
    return f"{samples} resource samples within limits; writes confined"


def events(ctx, seed):
    expected = {"worker-kill": ("kill_worker", "worker_lost"), "worker-slow": ("throttle", "worker_slow"),
                "coord-restart": ("coord_start", "coordinator_recovered"), "fallback": ("freeze", "fallback_engaged")}
    delays = {}
    for kind, (trigger, event_kind) in expected.items():
        case = ctx.case(kind, seed)
        faults = [row for row in case.stream("lifecycle") if row["kind"] == trigger]
        needed(faults, f"{case.id}: {trigger} not recorded")
        by_seq: dict[int, tuple[dict, int]] = {}
        for row in _scrapes(case, "/v1/events"):
            if row["status"] != 200:
                continue
            batch = json.loads(row["body"]).get("events", [])
            seqs = [event["seq"] for event in batch]
            require(seqs == sorted(set(seqs)), f"{case.id}: /v1/events not ordered by seq")
            for event in batch:
                if event["seq"] in by_seq:
                    require(by_seq[event["seq"]][0] == event, f"{case.id}: event {event['seq']} changed")
                else:
                    by_seq[event["seq"]] = (event, row["at_ns"])
        found = [dict(event, observed_ns=at_ns) for event, at_ns in by_seq.values()]
        at = faults[0]["at_ns"]
        nodes = set(faults[0]["nodes"])
        ok = [e for e in found if e["kind"] == event_kind and at <= e["observed_ns"]
              and (event_kind in ("coordinator_recovered", "fallback_engaged") or e.get("worker") in nodes)]
        require(ok, f"{case.id}: no {event_kind} event after fault")
        delays[event_kind] = (min(e["observed_ns"] for e in ok) - at) / NS
        if kind in ("worker-kill", "worker-slow"):
            require(any(e["kind"] == "shard_reassigned" and at <= e["observed_ns"] and type(e.get("source")) is int
                        and type(e.get("shard")) is int for e in found), f"{case.id}: no shard_reassigned event after fault")
    conformance = ctx.case("conformance", seed)
    rejected = []
    for row in _scrapes(conformance, "/v1/events"):
        if row["status"] == 200:
            rejected += [e for e in json.loads(row["body"]).get("events", []) if e.get("kind") == "worker_rejected"]
    require(rejected, "no worker_rejected event for the misconfigured worker")
    return f"operational events published; observed delays (s) {delays}"


def client_wait_metric(ctx, seed):
    details = []
    for kind in ("clean", "worker-slow", "transport"):
        case = ctx.case(kind, seed)
        job = ctx.spec(case)["job"]
        found = measure.attempts(case.stream("audit"), job["name"])
        audited = 0.0
        for attempt in found.values():
            for (step, rank, accumulation), record in attempt.batches.items():
                request = attempt.requests.get((step, rank, accumulation))
                if request:
                    audited += (record["at_ns"] - request["at_ns"]) / NS
        scrapes = _metrics(case)
        needed(len(scrapes) >= 2, f"{case.id}: metrics not scraped")
        reported = _sum(scrapes[-1][1], "wren_client_data_wait_seconds_sum") - \
            _sum(scrapes[0][1], "wren_client_data_wait_seconds_sum")
        needed(audited > 0, f"{case.id}: no audited data wait")
        require(reported > 0, f"{case.id}: no increase in reported client wait")
        details.append(f"{case.id}: reported {reported:.3f} s, audit {audited:.3f} s, "
                       f"relative difference {abs(reported - audited) / audited:.3f}")
    return "; ".join(details)
