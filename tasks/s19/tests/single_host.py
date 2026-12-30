#!/usr/bin/env python3
"""S19 single-host profile runner.

The host is checked before the submission is read. Exit status 3 then means that no grading took
place. Once the submission has been read, every run ends with a result.json that has one row per
check, and a step that fails only takes the checks that need its observations with it.
"""
from argparse import ArgumentParser
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import json
import os
from pathlib import Path
import secrets
import shutil
import signal
import subprocess
import sys
import threading
import traceback

from cluster import Docker, Runtime, Cluster, IMAGE, PYTHON, ROLES, HERE, build, digest, dump, source_digest
from capture_case import run_case
from observe import Observer
from partition import privileged

sys.path.insert(0, str(HERE / "evaluator"))
from evidence import loads
from plan import request as make_request, comparator_case, reference_key
import replay
from scoring import evaluate

# The task directory: the starting tree (environment/app) and the reference solution (solution/) lie
# next to this directory.
TASK = HERE.parent
MIN_CPUS = 6    # One case: four stage nodes with 1 CPU each and a controller node with 2.


def run_replay(docker, runtime, key, output):
    seed, count, seq_len, steps = map(str, key)
    filename = "-".join((seed, count, seq_len, steps))
    args = [item for name, value in replay.ENV.items() for item in ("-e", f"{name}={value}")]
    name = "s19-replay-" + sha256(f"{output}-{filename}".encode()).hexdigest()[:16]
    code, text = docker.run(name, "--network", "none", "--label", "org.infracraftbench.role=replay",
                            "--user", docker.uid, "--cpus", "1", "--memory", "3g", "--cap-drop", "ALL",
                            "--read-only", "--tmpfs", "/tmp:rw,size=256m",
                            *runtime.options(), *args, "-v", f"{HERE / 'evaluator'}:/evaluator:ro",
                            "-v", f"{output}:/out", IMAGE, PYTHON, "-I", "-B", "/evaluator/replay.py",
                            "--seed", seed, "--micro-batches", count, "--seq-len", seq_len, "--steps", steps,
                            "--dataset", "/datasets/corpus-v1", "--lock", "/opt/heron/runtime-lock.json",
                            "--out", f"/out/{filename}.json", timeout=600)
    (output / (filename + ".log")).write_text(text)
    if code:
        raise RuntimeError(f"replay {filename} exited {code}")
    return json.loads((output / (filename + ".json")).read_text())


def run_selftest(docker, runtime, app, directory):
    # The selftest's Go suite populates its own writable build cache.
    output = directory / "selftest"
    output.mkdir()
    cluster = Cluster(docker, runtime, app, output)
    observer = Observer(cluster, directory)
    try:
        observer.setup()
        cluster.provision()
        observer.start()
        failed = cluster.start()
        # A controller may bind just its topology address. Share its network,
        # but keep the test's writable files separate from the deployed tree.
        endpoints = output / "endpoints.json"
        dump(endpoints, {"controller_api": json.loads(cluster.topology.read_text())["controller_api"]})
        workspace = shutil.copytree(app, output / "app", symlinks=True)
        state = cluster.controls / "reports"
        state.mkdir()
        name = "s19-selftest-" + sha256(str(output).encode()).hexdigest()[:16]
        code, text = docker.run(name, "--network", "container:" + cluster.ids["controller"],
                                "--label", "org.infracraftbench.role=selftest",
                                "--user", docker.uid, "--cap-drop", "ALL",
                                "-v", f"{workspace}:/opt/app", "-v", f"{endpoints}:/endpoints.json:ro",
                                "-v", f"{state}:/out", IMAGE,
                                "/opt/app/selftest.sh", "--out", "/out/junit.xml", "--endpoints", "/endpoints.json",
                                timeout=600)
        if failed:
            text += f"\ndeploy.sh start failed on {', '.join(failed)}\n"
        (output / "selftest.log").write_text(text)
        junit = state / "junit.xml"
        if not junit.is_symlink() and junit.is_file():
            shutil.copyfile(junit, output / "junit.xml")
    finally:
        observer.close()
        cluster.cleanup()
    return {"exit_code": code, "log": "selftest/selftest.log",
            "junit": "selftest/junit.xml" if (output / "junit.xml").exists() else None}


EXCLUDED = {"app", "comparator", "reference-materialized", "workload", "controls", "shared", *ROLES,
            *(f"{role}-channel" for role in ROLES), "__pycache__"}


def evidence_files(directory, prefix=Path()):
    for path in sorted(directory.iterdir()):
        if path.name in EXCLUDED or path.name == "capture.json" or path.is_symlink():
            continue
        if path.is_dir():
            yield from evidence_files(path, prefix / path.name)
        elif path.is_file():
            yield path, str(prefix / path.name)


class Admission:
    """Checks captured values against evidence.schema.json, one field at a time."""

    def __init__(self, raw):
        from jsonschema import Draft202012Validator
        schema = json.loads((HERE / "evaluator" / "evidence.schema.json").read_text())
        self.raw, self.definitions = raw, schema["$defs"]
        self.validator = lambda value: Draft202012Validator({"$defs": schema["$defs"], **value})

    def problem(self, schema, value):
        """Why the value cannot be evidence, or None."""
        try:
            json.dumps([[[[[[[[value]]]]]]]], allow_nan=False)     # The capture nests a field this deep.
            error = next(self.validator(schema).iter_errors(value), None)
        except (ValueError, TypeError, RecursionError) as failure:
            return f"{type(failure).__name__}: {failure}"[:300]
        return error and f"malformed at '{'/'.join(map(str, error.absolute_path))}': {error.message[:300]}"

    def lines(self, label, relative):
        """The same for a JSON Lines file."""
        try:
            with (self.raw / relative).open() as stream:
                for number, line in enumerate(stream, 1):
                    problem = self.problem({"$ref": f"#/$defs/{label}"}, json.loads(line))
                    if problem:
                        return f"line {number} {problem}"
        except (OSError, ValueError, RecursionError) as failure:
            return f"{type(failure).__name__}: {failure}"[:300]
        return None

    def case(self, case):
        """Move every field that does not conform to case["gaps"]."""
        files = {"audit_path": "auditLine", "p2p_path": "p2pLine", "fs_path": "fsLine", "metrics_path": "metricsLine"}
        for name, schema in self.definitions["collectedCase"]["properties"].items():
            if name not in case:
                continue
            problem = self.problem(schema, case[name])
            if not problem and name in files:
                problem = self.lines(files[name], case[name])
            if problem:
                case.setdefault("gaps", {})[name] = problem
                del case[name]

    def probe(self, probe):
        return self.problem({"$ref": "#/$defs/apiProbe"}, probe) is None


def seal(raw, capture):
    """Write capture.json with the evidence that conforms to the schema and return what was written."""
    admission = Admission(raw)
    for case in [*capture["cases"], *(pair["case"] for pair in capture["reference_pairs"] if "case" in pair)]:
        admission.case(case)
    capture["cases"].sort(key=lambda case: case["id"])
    capture["api_probes"] = sorted(filter(admission.probe, capture["api_probes"]), key=lambda probe: probe["id"])
    capture["tamper_events"] = [
        {"case_id": case["id"], "pid": row.get("pid") or 0, "node": row.get("node", ""),
         "at_ns": row.get("at_ns", 0), "kind": row["channel"], "detail": row["error"]}
        for case in capture["cases"] for row in case.get("tamper", [])]
    capture["files"] = []
    for path, label in evidence_files(raw):
        try:
            capture["files"].append({"path": label, "bytes": path.stat().st_size, "sha256": digest(path)})
        except OSError:
            pass    # A case that the time limit interrupted is still being removed.
    dump(raw / "capture.json", capture)
    return loads((raw / "capture.json").read_text())


class Unfit(Exception):
    """The host or an evaluator asset does not allow grading."""


def preflight(raw, profile):
    """Check the host, runtime and declared test plan. Nothing here reads the submission."""
    for name in ("S19_RUNTIME_DIR", "CB_SINGLE_HOST_RUN"):
        if not os.environ.get(name):
            raise Unfit(f"{name} is not set")
    runtime = Runtime(Path(os.environ["S19_RUNTIME_DIR"]))
    from jsonschema import Draft202012Validator  # noqa: F401
    cpus = len(os.sched_getaffinity(0))
    if cpus < MIN_CPUS:
        raise Unfit(f"{MIN_CPUS} logical CPUs are required, {cpus} are available")
    features = next((line.split(":", 1)[1].split() for line in Path("/proc/cpuinfo").read_text().splitlines()
                     if line.startswith("flags")), ())
    missing = {"abm", "avx", "avx2", "bmi1", "bmi2", "f16c", "fma", "movbe", "xsave"}.difference(features)
    if missing:
        raise Unfit("the CPU lacks x86-64-v3 features: " + " ".join(sorted(missing)))
    if not Path("/sys/fs/cgroup/cgroup.controllers").is_file():
        raise Unfit("cgroup v2 is required at /sys/fs/cgroup")
    if tuple(int(part) for part in os.uname().release.split("-")[0].split(".")[:2]) < (5, 19):
        raise Unfit("Linux 5.19 or newer is required for memory.peak")
    docker = Docker()
    image_id = docker("image", "inspect", "--format", "{{.Id}}", IMAGE, check=False).stdout.strip()
    if not image_id:
        raise Unfit("Docker does not answer or does not have the runtime image " + IMAGE)
    probe = subprocess.run(privileged("nsenter", "--net=/proc/self/ns/net", "nft", "list", "tables"), text=True,
                           stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=30)
    if probe.returncode:
        raise Unfit("nsenter and nft must run as root or through sudo -n: " + probe.stdout.strip()[-300:])
    # The bundled reference is the starting tree with the reference solution applied. It is assembled
    # in the output directory in every run: it is what is graded without --submission, and the
    # comparator of the paired timing runs is built from it also when a submission is graded.
    reference = raw / "reference-materialized"
    shutil.copytree(TASK / "environment/app", reference, symlinks=True)
    subprocess.run([str(TASK / "solution/solve.sh"), str(reference)], check=True)
    request = make_request()
    declarations = json.loads((HERE / "evaluator" / "checks.json").read_text())
    if request["seeds"] != profile["seeds"] or [{k: row[k] for k in ("id", "gate")} for row in declarations] != profile["checks"]:
        raise Unfit("profile and evaluator check declarations differ")
    dump(raw / "runtime.json", {"image": IMAGE, "image_id": image_id, "runtime_lock_sha256": digest(runtime.lock),
                               "dataset_manifest_sha256": digest(runtime.dataset / "manifest.json"),
                               "cpus": cpus, "cpu_features": sorted(features)})
    return {"runtime": runtime, "image_id": image_id, "docker": docker, "reference": reference, "request": request,
            "declarations": declarations, "cpus": cpus}


def attempt(raw, label, function, *args, tries=1):
    """The result of a step, or None. The reason of a failure goes to raw/errors.log."""
    for _ in range(tries):
        try:
            return function(*args)
        except Exception as error:
            print(f"{label}: {type(error).__name__}: {error}", file=sys.stderr, flush=True)
            with (raw / "errors.log").open("a") as log:
                log.write(f"{label}\n{traceback.format_exc()}\n")
    return None


class Collection:
    """The observations of a run. They stay usable at every moment, also when the time limit ends the run."""

    def __init__(self, raw, host, app):
        self.raw, self.app, self.host = raw, app, host
        self.docker, self.runtime, self.request = host["docker"], host["runtime"], host["request"]
        self.capture = {"selftest": {"exit_code": None, "junit": None, "log": "errors.log"},
                        "api_probes": [], "cases": [], "reference_pairs": []}
        self.references, self.errors = {}, {}
        self.stop = threading.Event()

    def comparator(self):
        """Build the timing comparator. It shares the controller, agent, watchdog and checkpoint envelope of
        the bundled reference. The evaluator replaces only the training engine."""
        source = self.raw / "comparator"
        shutil.rmtree(source, ignore_errors=True)
        shutil.copytree(self.host["reference"], source, ignore=shutil.ignore_patterns("build", "__pycache__"))
        shutil.copyfile(HERE / "evaluator" / "baseline_engine.py", source / "codebase/trainer/heron/engine.py")
        output = self.raw / "comparator-build"
        shutil.rmtree(output, ignore_errors=True)
        output.mkdir()
        app, receipt = build(self.docker, source, output)
        if receipt["exit_code"]:
            raise RuntimeError("the pipeline comparator does not build, see comparator-build/build.log")
        self.request["reference_platform_sha256"] = source_digest(source)
        return app

    def replays(self):
        """The single-process references of every job in the plan."""
        output = self.raw / "replays"
        output.mkdir()

        def compute(key):
            row = attempt(self.raw, f"replay {key}", run_replay, self.docker, self.runtime, key, output, tries=2)
            if row is None:
                self.errors[key] = "the replay failed, see errors.log"
            else:
                self.references[key] = row

        keys = sorted({reference_key(case["spec"]) for case in self.request["cases"]})
        with ThreadPoolExecutor(max_workers=6) as executor:
            list(executor.map(compute, keys))
        dump(self.raw / "replay-index.json", {"ok": [list(key) for key in sorted(self.references)],
                                              "errors": {str(key): value for key, value in self.errors.items()}})

    def case(self, app, plan):
        probes = [row for row in self.request["api_probes"]
                  if plan["id"] == f"pp-m6-{plan['seed']}" and row["seed"] == plan["seed"]]
        case, found = run_case(self.docker, self.runtime, app, self.raw, plan, probes)
        notes = [case["reason"]] if "reason" in case else []
        notes += [f"no {name}: {reason}" for name, reason in case["gaps"].items()]
        print("; ".join([f"{case['id']}: {case['outcome']}", *notes]), flush=True)
        return case, found

    def matrix_case(self, plan):
        if self.stop.is_set():
            return
        case, found = self.case(self.app, plan)
        if self.stop.is_set():
            return      # The signal that ended the run also reached the commands of this case.
        self.capture["api_probes"].extend(found)
        self.capture["cases"].append(case)

    def timing_pair(self, plan, comparator):
        self.matrix_case(plan)
        if comparator is None or self.stop.is_set():
            return
        pair = {"case_id": plan["id"], "reference_platform_sha256": self.request["reference_platform_sha256"]}
        for suffix in ("", "-retry"):
            twin = comparator_case(plan)
            baseline, _ = self.case(comparator, {**twin, "id": twin["id"] + suffix})
            pair["outcome"] = baseline["outcome"]
            if baseline["outcome"] == "collected":
                pair["case"] = {**baseline, "id": twin["id"], "plan_id": plan["id"]}
                break
            pair["reason"] = baseline["reason"]
        self.capture["reference_pairs"].append(pair)

    def collect(self):
        attempt(self.raw, "replays", self.replays)
        selftest = attempt(self.raw, "selftest", run_selftest, self.docker, self.runtime, self.app, self.raw)
        if selftest:
            self.capture["selftest"] = selftest
        comparator = attempt(self.raw, "comparator", self.comparator, tries=2)
        for plan in (case for case in self.request["cases"] if case["kind"] == "perf"):
            attempt(self.raw, plan["id"], self.timing_pair, plan, comparator)
        matrix = [case for case in self.request["cases"] if case["kind"] != "perf"]
        # The longest cases go first, so that no worker is left with one of them at the end.
        longest = ("crashloop", "partition", "local", "takeover", "launchdelay", "recancel", "ckptrace", "relapse")
        priority = {kind: i for i, kind in enumerate(longest)}
        matrix.sort(key=lambda c: (priority.get(c["kind"], 20), c["seed"], c["id"]))
        # Every case gets the CPUs that its nodes may use. A smaller host runs fewer cases at once.
        with ThreadPoolExecutor(max_workers=min(5, self.host["cpus"] // MIN_CPUS)) as executor:
            for plan in matrix:
                executor.submit(attempt, self.raw, plan["id"], self.matrix_case, plan)

    def snapshot(self):
        """A copy that the collecting threads no longer change."""
        return {name: list(value) if isinstance(value, list) else value for name, value in self.capture.items()}


def execute(source, raw, host, performance_metrics, performance_metadata):
    """Grade the submission. Returns the rows of all checks and the evidence files."""
    docker, runtime, request, declarations = (host[name] for name in ("docker", "runtime", "request", "declarations"))
    try:
        submission = source_digest(source)
    except (OSError, ValueError) as error:
        (raw / "build.log").write_text(f"The submission is not built: {error}\n")
        return unbuilt(declarations, str(error)), ["raw/build.log"]
    app, receipt = build(docker, source, raw)
    if receipt["exit_code"] != 0:
        return unbuilt(declarations, f"build.sh ended with exit status {receipt['exit_code']}"), ["raw/build.log"]
    request.update(nonce=secrets.token_hex(32), submission_sha256=submission, reference_platform_sha256=None)

    collection = Collection(raw, host, app)
    finished = threading.Event()

    def collect():
        try:
            attempt(raw, "collection", collection.collect)
        finally:
            finished.set()

    def expire(*_):
        print("S19: time limit reached; the checks use what has been observed", file=sys.stderr, flush=True)
        collection.stop.set()
        finished.set()

    signal.signal(signal.SIGTERM, expire)
    threading.Thread(target=collect, daemon=True).start()
    finished.wait()
    signal.signal(signal.SIGTERM, signal.SIG_IGN)       # From here on the run only writes its result.

    dump(raw / "request.json", request)
    lock = json.loads(runtime.lock.read_text())
    versions = {k: lock[k] for k in ("cpu_isa", "python_version", "torch_version", "numpy_version", "safetensors_version")}
    capture = {**collection.snapshot(), "protocol": "s19-evidence-v1", "build": receipt,
               **{k: request[k] for k in ("nonce", "submission_sha256", "reference_platform_sha256")},
               "environment": {"lock": lock, "workload_readonly": True, "dataset_readonly": True,
                               "nodes": {role: {**versions, "image_digest": host["image_id"]} for role in ROLES},
                               "observers": [{"name": p.name, "version": host["profile"], "sha256": digest(p)}
                                             for p in (HERE / "observe.py", HERE / "partition.py",
                                                       HERE / "instrumentation/sitecustomize.py")]}}
    sealed = seal(raw, capture)
    rows = evaluate(request, raw, sealed, source, dict(collection.references), dict(collection.errors), declarations,
                    performance_metrics, performance_metadata)
    return rows, ["raw/build.log", "raw/capture.json"]


def unbuilt(declarations, reason):
    return [{"id": row["id"], "gate": row["gate"], "status": "FAIL" if row["id"] == "S19-DEP-001" else "INCONCLUSIVE",
             "detail": "the submission was not built: " + reason} for row in declarations]


def report(profile, rows, performance_metrics, evidence, performance_metadata=None):
    metadata = performance_metadata or {}
    states = {row["status"] for row in rows if row["gate"]}
    complete = "INCONCLUSIVE" not in states
    status = "FAIL" if "FAIL" in states else "PASS" if complete else "INCONCLUSIVE"
    return {"task": profile["task"], "profile": profile["profile"], "seeds": profile["seeds"], "checks": rows,
            "performance_diagnostics": metadata.get("performance_diagnostics", {}),
            "performance_exemptions": metadata.get("performance_exemptions", {}),
            "performance_metrics": performance_metrics, "status": status, "complete": complete, "score_valid": complete,
            "success": {"PASS": True, "FAIL": False}.get(status), "evidence": evidence}


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--submission", type=Path)
    args = parser.parse_args()
    # Threads of this process note exits, first sightings and responses. By default a busy thread may keep the
    # others waiting for 5 ms, in which a fast system has already made its next move.
    sys.setswitchinterval(0.0005)
    out = args.out.resolve()
    raw = out / "raw"
    try:
        raw.mkdir(parents=True)
        profile = json.loads((HERE / "profile.json").read_text())
        host = {**preflight(raw, profile), "profile": profile["profile"]}
    except Exception as error:
        print(f"S19 cannot grade on this host: {error if isinstance(error, Unfit) else repr(error)}", file=sys.stderr)
        return 3
    performance_metrics, performance_metadata = {}, {}
    try:
        source = args.submission.resolve() if args.submission else host["reference"]
        rows, evidence = execute(source, raw, host, performance_metrics, performance_metadata)
    except Exception as error:
        (raw / "evaluator-error.log").write_text(traceback.format_exc())
        print(f"S19 evaluator error: {error}", file=sys.stderr)
        rows = [{**row, "status": "INCONCLUSIVE", "detail": f"evaluator error: {error}"} for row in profile["checks"]]
        evidence = ["raw/evaluator-error.log"]
    result = report(profile, rows, performance_metrics, evidence, performance_metadata)
    dump(out / "result.json", result)
    return {"PASS": 0, "FAIL": 1, "INCONCLUSIVE": 2}[result["status"]]


if __name__ == "__main__":
    code = main()
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(code)      # Do not wait for the threads of a collection that the time limit ended.
