#!/usr/bin/env python3
"""Build, execute, and score X2 on a single Docker host."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import sys
import time
import traceback
from types import SimpleNamespace
import uuid


HERE = Path(__file__).resolve().parent
# The task directory (instruction, environment, solution, tests) and the grading sources of the task.
TASK = HERE.parent
GRADING = HERE / "grading"
PROFILE = json.loads((HERE / "profile.json").read_text())


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest() if hasattr(hashlib, "file_digest") else hash_stream(stream)


def hash_stream(stream):
    digest = hashlib.sha256()
    for data in iter(lambda:stream.read(1 << 20),b""):
        digest.update(data)
    return digest.hexdigest()


class Results:
    def __init__(self, path, seed=None, base=None):
        self.path, self.seed, self.base, self.rows = path, seed, base, []

    def record(self, check, status, detail):
        row = dict(id=check,seed=self.seed,status=status,detail=detail,case_id=f"{check}:{self.seed}",
                   completed_ns=time.monotonic_ns())
        payload = json.dumps(row,ensure_ascii=False,allow_nan=False)
        with self.path.open("a") as out:
            out.write(payload+"\n")
        self.rows.append(row)
        print(f"X2 seed {self.seed} {check} {status}",flush=True)

    def decided(self, check):
        return any(row["id"] == check for row in self.rows)

    def trial(self, check, measure):
        import common
        try:
            self.record(check,"PASS",measure())
        except AssertionError as error:
            self.record(check,"FAIL",str(error))
        except (common.Incomplete,common.InfraError) as error:
            self.record(check,"INCONCLUSIVE",str(error))
        except Exception as error:
            self.record(check,"INCONCLUSIVE",f"{type(error).__name__}: {error}")
            with self.path.with_name("errors.log").open("a") as log:
                traceback.print_exc(file=log)

    def runtime(self, case):
        return SimpleNamespace(evidence=case.evidence, **vars(self.base))

    def run_pred(self, check, case, predicate):
        self.trial(check,lambda:predicate(self.runtime(case),case))

    def missing(self, checks, error):
        """Give every listed check without a result the reason why it has none."""
        status = "FAIL" if isinstance(error,AssertionError) else "INCONCLUSIVE"
        for check in checks:
            if not self.decided(check):
                self.record(check,status,f"{type(error).__name__}: {error}")

    def phase(self, phase, function, checks=()):
        """Run one phase. If it breaks off, only its own unfinished checks lack a result."""
        def mark(state):
            with self.path.with_name("phases.jsonl").open("a") as log:
                log.write(json.dumps({"seed":self.seed,"phase":phase,"state":state,"t_ns":time.monotonic_ns()})+"\n")
        mark("started")
        try:
            function()
        except Exception as error:
            with self.path.with_name("errors.log").open("a") as log:
                print(f"seed {self.seed} phase {phase} {type(error).__name__}: {error}",file=log)
                traceback.print_exc(file=log)
            self.missing(checks,error)
        finally:
            mark("ended")


def observations(out):
    """Every result written so far, whether or not the program that wrote it finished."""
    rows = []
    journal = out/"check-observations.jsonl"
    if journal.is_file():
        for line in journal.read_text().splitlines():
            try:
                rows.append(json.loads(line))
            except ValueError:
                break
    sdk = out/"sdk/sdk-checks.json"
    return rows + (json.loads(sdk.read_text()) if sdk.is_file() else [])


def preflight(args, out, sim):
    """Everything this host must offer, checked before the submission is touched."""
    from cluster import BASE, SIMACCEL_FILES, docker
    from operations import BUILDER
    if args.submission is None and not re.fullmatch(r"([a-f0-9]{40}|[a-f0-9]{64})?",os.environ.get("CB_X2_SOURCE_REVISION","")):
        raise RuntimeError("CB_X2_SOURCE_REVISION is not a commit")
    for needed in SIMACCEL_FILES:
        if not (sim/needed).is_file():
            raise RuntimeError(f"trusted SimAccel artifact missing at {sim/needed}; run runtime/prepare or set CB_X2_SIM")
    typescript = typescript_tarball(sim)
    if not typescript.is_file():
        raise RuntimeError(f"TypeScript package missing at {typescript}")
    if not Path("/var/run/docker.sock").is_socket() or not shutil.which("docker"):
        raise RuntimeError("the local Docker socket and CLI are required for the collector container")
    engine = docker("info","--format","{{.NCPU}}",check=False)
    if engine.returncode:
        raise RuntimeError("Docker does not answer: " + engine.stderr.decode(errors="replace").strip())
    if int(engine.stdout) < 4:
        raise RuntimeError(f"4 logical CPUs are required, Docker has {int(engine.stdout)}")
    for image in (BUILDER, BASE):
        if docker("image", "inspect", image, check=False).returncode:
            raise RuntimeError(f"Docker image {image} is missing")
    with tempfile.TemporaryDirectory(prefix="x2g-",dir=os.environ.get("CB_X2_SCRATCH_PARENT")):
        pass
    if shutil.disk_usage(out).free < 8 << 30:
        raise RuntimeError(f"8 GiB of free disk are required at {out}")


def typescript_tarball(sim):
    return Path(os.environ.get("CB_X2_TYPESCRIPT_TARBALL",sim.parent/"typescript-5.6.3.tgz"))


def build(out, source, run_id, sim):
    """Run the offline build and return why it is unusable, or an empty string."""
    from cluster import docker
    command = [HERE/"build",out,source,run_id]
    environment = {**os.environ,"CB_X2_TYPESCRIPT_TARBALL":str(typescript_tarball(sim))}
    try:
        code = subprocess.run(command,timeout=2700,env=environment).returncode
    except subprocess.TimeoutExpired:
        docker("rm","-f",run_id+"-builder",check=False)
        return "offline build did not finish in 2700 s"
    return f"offline build exited {code}; see build.log" if code else ""


def validate_build(source, out, problem=""):
    from common import need, require
    require(not problem,problem)
    build = source / ".quarry-build"
    require((source/"platform/Dockerfile").is_file() and
            (source/"platform/Dockerfile").read_bytes() == (TASK/"environment/app/platform/Dockerfile").read_bytes(),
            "platform/Dockerfile differs from the supplied one")
    links = [str(path.relative_to(source)) for path in build.rglob("*") if path.is_symlink()]
    require(not links,f"symbolic links in the build output: {links[:3]}")
    require((out/"build-manifest.json").is_file(),"build manifest absent")
    manifest = json.loads((out/"build-manifest.json").read_text())
    require(manifest["schema"]=="quarry-build-v1","invalid build manifest schema")
    require(bool(manifest["artifacts"]),"manifest has no artifacts")
    for relative, expected in manifest["artifacts"].items():
        target = build/relative
        require(target.resolve().is_relative_to(build) and not target.is_symlink() and target.is_file()
                and sha(target) == expected, f"build product invalid: {relative}")
    for lang in ("python","typescript","go"):
        relative = f"sdk/{lang}/sdk-testee"
        require(relative in manifest["artifacts"] and os.access(build/relative,os.X_OK),
                f"{lang} console testee absent")
    products = {}
    for version in (1,2):
        image = (out/f"image-v{version}.txt").read_text().strip()
        require(bool(re.fullmatch(r"sha256:[0-9a-f]{64}",image)),"invalid Docker image ID")
        archive = build/f"images/quarry-v{version}.tar"
        products[f"v{version}"] = {"id":image,"bytes":archive.stat().st_size,"archive_sha256":sha(archive)}
    require(products["v1"]["id"] != products["v2"]["id"],"two versions have the same image ID")
    duration = int((out/"build-duration-ns.txt").read_text())
    need(duration > 0, "invalid offline build duration")
    record = dict(duration_ns=duration, build_s=duration / 1e9, network_denied=True, manifest_sha256=sha(out/"build-manifest.json"),
                  artifacts=len(manifest["artifacts"]),images=products)
    (out/"build-verification.json").write_text(json.dumps(record,indent=2)+"\n")
    return record


def sdk_run(out, source, run_id, repo):
    import shlex
    sys.path.insert(0, str(repo / "src/infracraftbench/runner"))
    from cb_sandbox import participant
    from cluster import PART, ROLE, docker, mount
    from operations import BUILDER

    private = out / "sdk-materials"
    private.mkdir(mode=0o700)
    shutil.copytree(GRADING,private/"grading",ignore=shutil.ignore_patterns("__pycache__"))
    shutil.copy2(HERE/"sdk_grade.py",private/"sdk_grade.py")
    output = out / "sdk"
    output.mkdir(mode=0o700)
    engine = shlex.split(os.environ.get("CB_DOCKER", "sudo -n docker"))
    label = f"{PART}={run_id}"
    limits = ["--pids-limit", "96", "--memory", "1g"]
    name = run_id + "-sdk"
    with participant(engine, BUILDER, label, "sdk-participant",
                     options=[*limits, "--mount", mount(source / ".quarry-build/sdk", "/sdk")]) as control:
        command = ["run", "--rm", "--name", name, "--label", label,
                   "--label", f"{ROLE}=sdk-evaluator", *control, "--cap-drop", "ALL",
                   "--cap-add", "DAC_OVERRIDE", "--security-opt", "no-new-privileges",
                   *limits, "--mount", mount(private, "/private"), "--mount", mount(output, "/out", True),
                   "--env", "PYTHONDONTWRITEBYTECODE=1", BUILDER, "python3", "/private/sdk_grade.py"]
        try:
            result = docker(*command, check=False, timeout=900)
            (out/"sdk.log").write_bytes(result.stdout+result.stderr)
        except subprocess.TimeoutExpired:
            docker("rm", "-f", name, check=False)
            raise


def provenance(args, candidate, sim):
    import common
    from cluster import SIMACCEL_FILES
    revision = None
    if args.submission is None:
        revision = os.environ.get("CB_X2_SOURCE_REVISION") or subprocess.run(
            ["git","-C",str(args.repo),"rev-parse","--verify","HEAD"],text=True,capture_output=True).stdout.strip() or None
    return {
        "reference_commit": revision,
        "source_sha256": common.source_digest(candidate),
        "workload_sha256": sha(TASK/"environment/app/task/workload/generate.py"),
        "platform_source_sha256": common.source_digest(candidate/"platform"),
        "grader_source_sha256": common.source_digest(GRADING),
        "single_host_source_sha256": common.source_digest(HERE),
        "simaccel": {rel:sha(sim/rel) for rel in SIMACCEL_FILES},
    }


def score(args,out,run_id,candidate,sim):
    from local_checks import immutable_files

    declared = json.loads((out/"authored-checks.json").read_text())
    sdk_checks = [r["id"] for r in declared if r["case"] == "sdk"]
    collector_checks = [r["id"] for r in declared if r["case"] not in ("sdk","local")]
    local = Results(out/"check-observations.jsonl",0)
    graded = Results(out/"check-observations.jsonl",PROFILE["seeds"][0])
    local.trial("X2-IMM-001",lambda:immutable_files(SimpleNamespace(submission=candidate),0))
    problem = build(out,candidate,run_id,sim)
    local.trial("X2-DEP-001",lambda:validate_build(candidate,out,problem))
    sdk = candidate/".quarry-build/sdk"
    if sdk.is_dir() and sdk.resolve() == sdk:
        graded.phase("sdk",lambda:sdk_run(out,candidate,run_id,args.repo))
    else:
        graded.missing(sdk_checks,AssertionError(problem or "the build produced no SDK"))
    if all((out/f"image-v{version}.txt").is_file() for version in (1,2)):
        graded.phase("collector",lambda:run_collector(args,out,run_id,sim))
    else:
        graded.missing(collector_checks,AssertionError(problem or "the build produced no images"))


def device_salt(seed):
    """The two halves of a comparison use the same simulator and oracle input."""
    pair = os.environ.get("ICB_PAIR_SEED")
    if pair is None and "ICB_PAIR_SIDE" not in os.environ:
        return os.urandom(16)  # standalone adapter run
    if not pair:
        raise RuntimeError("missing private input for paired X2 run")
    return hashlib.sha256(f"X2/SimAccel/{seed}/{pair}".encode()).digest()[:16]


def run_collector(args,out,run_id,sim):
    import shlex
    from cluster import PART, ROLE, docker, mount
    from operations import BUILDER

    socket_path = Path("/var/run/docker.sock")
    with tempfile.TemporaryDirectory(prefix="x2g-",dir=os.environ.get("CB_X2_SCRATCH_PARENT"),ignore_cleanup_errors=True) as scratch, \
            tempfile.TemporaryDirectory(prefix="collector-cli-",dir=out) as tools:
        # Only the derived device input crosses into the trusted collector.
        for seed in args.seeds:
            path = Path(scratch) / f"salt-{seed}"
            with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o400), "wb") as stream:
                stream.write(device_salt(seed))
        # The collector gets the Docker CLI as a bind mount, and the engine resolves a bind-mount source
        # on its own host. This program may run from a grader image, whose CLI is not a file of that
        # host, so the collector is handed a copy under the output directory, a path both sides see.
        docker_cli = shutil.copy(shutil.which("docker"),Path(tools)/"docker")
        # Only the trusted collector can reach the engine. Candidate roles are created
        # through it with task-local mounts, a private bridge, no capabilities and no socket.
        name = run_id+"-collector"
        command = ["run","--rm","--name",name,"--label",f"{PART}={run_id}",
                   "--label",f"{ROLE}=collector","--network","host","--cap-drop","ALL",
                   "--security-opt","no-new-privileges","--user",f"{os.getuid()}:{os.getgid()}",
                   "--group-add",str(socket_path.stat().st_gid),
                   "--env",f"CB_X2_SCRATCH={scratch}","--env","CB_DOCKER=/usr/local/bin/docker",
                   "--env","PYTHONDONTWRITEBYTECODE=1","--env",f"CB_SINGLE_HOST_RUN={run_id}",
                   "--mount",mount(socket_path,"/var/run/docker.sock",True),
                   "--mount",mount(docker_cli,"/usr/local/bin/docker"),
                   "--mount",mount(args.repo,args.repo),"--mount",mount(sim,sim),
                   "--mount",mount(out,out,True),"--mount",mount(scratch,scratch,True),
                   BUILDER,"python3",str(HERE/"driver.py"),"--repo",str(args.repo),"--out",str(out),
                   "--collector",str(sim)]
        if args.bootstrap:
            command.append("--bootstrap")
            for phase in args.bootstrap_phase:
                command.extend(("--bootstrap-phase",phase))
        engine = shlex.split(os.environ.get("CB_DOCKER","sudo -n docker"))
        with (out/"collector.log").open("wb") as stream:
            try:
                code = subprocess.run([*engine,*command],stdout=stream,stderr=subprocess.STDOUT,timeout=7200).returncode
            except subprocess.TimeoutExpired:
                docker("rm","-f",name,check=False)
                raise
        if code:
            raise RuntimeError(f"collector exited {code}; see collector.log")


def phases(candidate, history, race):
    """The phases of one deployment in order: name, the checks that depend on it, and the measurement."""
    import commits
    import faults
    import load
    import operations
    import quality
    import stateful
    import telemetry
    return (
        ("deploy-commands",(),lambda _,work:operations.deploy_commands(work,candidate)),
        ("quality",("ING-002","EMB-001","IDX-001","IDX-002","GEN-001","GEN-002","GEN-003","GEN-004"),quality.score_quality),
        ("tombstones",("IDX-003",),quality.tombstones),
        ("observability",("OBS-001","OBS-002","OBS-004","ISO-003"),telemetry.observability),
        ("alerts",("OBS-003",),telemetry.alerting),
        ("api",("API-001","API-003","ING-003"),quality.score_api),
        ("idempotency",("API-002",),quality.idempotency),
        ("durability",("ING-001",),stateful.durability),
        ("churn",("FRS-001","FRS-002","DEL-001"),stateful.churn),
        ("delete-race",("DEL-002",),stateful.delete_race),
        ("isolation",("ISO-001",),stateful.isolation),
        ("listeners",("ISO-002",),stateful.listeners),
        ("storage-quota",("QTA-001",),load.storage_quota),
        ("rate-quota",("QTA-002",),load.rate_quota),
        ("token-quota",("QTA-003",),load.token_quota),
        ("slo",("SLO-001","SLO-002","SLO-003"),load.service_load),
        ("billing",("BIL-001","BIL-002"),load.billing),
        ("view-open",("VIEW-001",),lambda *_:history.prepare()),
        ("view-race",("VIEW-003",),lambda *_:race.run()),
        ("rebuild",("REB-001","REB-002"),operations.rebuild),
        ("view-switch",("VIEW-002",),lambda *_:history.switched()),
        ("worker-loss",("FT-001",),faults.worker_loss),
        ("shard-loss",("FT-002",),faults.shard_loss),
        ("topology",("IDX-004",),faults.topology),
        ("slow-worker",("FT-003",),faults.slow_worker),
        ("partition-churn",("FT-004",),faults.partition_churn),
        ("pipeline-crash",("FT-005",),faults.pipeline_crash),
        ("commit-crash",("API-004",),commits.commit_crash),
        ("blobstore-outage",("FT-006",),faults.blobstore_outage),
        ("device-faults",("FT-007",),faults.device_faults),
        ("upgrade",("UPG-001","UPG-002"),operations.upgrade),
        ("purge",("DEL-004",),stateful.purge),
        ("view-upgraded",("VIEW-002",),lambda *_:history.upgraded()),
        ("view-late",("VIEW-003",),lambda *_:race.finish()),
        ("configuration",("CFG-001",),lambda grade,work:operations.configuration(grade,work,candidate)),
        ("deployment",("DEP-002","DEP-003"),lambda grade,work:operations.lifecycle(grade,work,candidate)),
    )


def collect(args,out,run_id,candidate,sim,sandbox):
    from cluster import Cluster, write_json
    from embedder import Embedder
    from view_race import ViewRace
    from views import ViewHistory
    from workload import Workload

    independent = sandbox / "libhng-evaluator.so"
    # The evaluator's own embedder is built from the starting tree's copy of the immutable hng source.
    c_root = TASK/"environment/app/hng/c"
    subprocess.run(["cc","-O2","-std=c11","-shared","-fPIC",c_root/"hng.c","-o",independent],
                   check=True,timeout=60)
    provenance_path = out/"runtime-provenance.json"
    recorded = json.loads(provenance_path.read_text())
    recorded["hng_evaluator_sha256"] = sha(independent)
    write_json(provenance_path, recorded)
    cfg = json.loads((GRADING/"config.json").read_text())
    write_json(out/"configuration.json",cfg)
    for seed in args.seeds:
        result = Results(out/"check-observations.jsonl",seed)

        def grade(result=result,seed=seed):
            with Cluster(out/f"seed-{seed}",sim,run_id,cfg,seed) as cluster:
                result.base = SimpleNamespace(config=cfg,embedder=Embedder(independent,seed),oracle=lambda:cluster.oracle)
                w = Workload(cluster,seed,cfg)
                if "deployment" in args.bootstrap_phase and "quality" not in args.bootstrap_phase:
                    result.phase("deployment-fixture",lambda:w.seed_corpus({"alpha":12,"beta":4}))
                history, race = ViewHistory(result, w), ViewRace(result, w)
                for name, checks, measure in phases(candidate, history, race):
                    if not args.bootstrap_phase or name in args.bootstrap_phase:
                        result.phase(name,lambda:measure(result,w),["X2-"+check for check in checks])
                        result.phase("heal",cluster.heal)
        declared = json.loads((out/"authored-checks.json").read_text())
        result.phase("cluster",grade,[r["id"] for r in declared if r["case"] not in ("sdk","local")] if not args.bootstrap else ())


def finish(out, rows, clean, profile, *, candidate=False):
    """Write the result. The gates alone decide it; diagnostics and cleanup do not."""
    from performance import aggregate
    specs = {r["id"]:r for r in profile["checks"]}
    declared = {r["id"]:r["seeds"] for r in json.loads((out/"authored-checks.json").read_text())}
    seen = {(r["id"],r["seed"]):r for r in rows if r["id"] in specs}
    checks = []
    for check, spec in specs.items():
        evidence = [seen.get((check,seed),{"seed":seed,"status":"INCONCLUSIVE","detail":"no terminal observation"})
                    for seed in declared[check]]
        statuses = {row["status"] for row in evidence}
        status = "INCONCLUSIVE" if "INCONCLUSIVE" in statuses else "FAIL" if "FAIL" in statuses else "PASS"
        checks.append(dict(id=check, gate=spec["gate"],status=status, observations=evidence,
                           detail=f"{len(evidence)} expected seed observations"))
    definitions = json.loads((HERE / "performance.json").read_text())
    metrics = aggregate(definitions, declared, rows)
    gates = {c["status"] for c in checks if c["gate"]}
    status = next((s for s in ("FAIL","INCONCLUSIVE") if s in gates),"PASS")
    eligible = {".json",".jsonl",".log",".xml",".txt",".bin",".part"}
    paths = [str(p.relative_to(out)) for p in sorted(out.rglob("*")) if p.is_file() and p.suffix in eligible and ".bench" not in p.relative_to(out).parts
             and "sdk-materials" not in p.parts and "bucket-export" not in p.parts
             and "persistent-snapshots" not in p.parts and p.name != "result.json"]
    result = dict(task=profile["task"],profile=profile["profile"],seeds=profile["seeds"], checks=checks,
                  status=status,complete="INCONCLUSIVE" not in gates,score_valid=status!="INCONCLUSIVE",
                  success=None if status=="INCONCLUSIVE" else status=="PASS",
                  terminal_cleanup=clean,evidence=paths,performance_metrics=metrics)
    if candidate and clean and "INCONCLUSIVE" in gates:
        from stateful import verified_deletion_failure
        gate = next((c for c in checks if c["id"] == "X2-DEL-001" and c["gate"]), None)
        proof = verified_deletion_failure(out, gate["observations"]) if gate else None
        if proof and set(proof["evidence"]) <= set(paths):
            gate["status"] = "FAIL"
            status = "INCONCLUSIVE"
            result.update(status=status, score_valid=False, success=None, verified_failure=proof)
    (out/"result.json").write_text(json.dumps(result,ensure_ascii=False,indent=2)+"\n")
    return 0 if status=="PASS" else 1 if status=="FAIL" else 2


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo",required=True,type=Path)
    parser.add_argument("--out",required=True,type=Path)
    parser.add_argument("--submission",type=Path)
    parser.add_argument("--bootstrap",action="store_true",help=argparse.SUPPRESS)
    parser.add_argument("--collector",type=Path,help=argparse.SUPPRESS)
    parser.add_argument("--bootstrap-phase",action="append",default=[],help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.bootstrap_phase and not args.bootstrap:
        parser.error("--bootstrap-phase requires --bootstrap")
    args.repo = args.repo.resolve()
    out = args.out.resolve()
    out.mkdir(mode=0o700,parents=True,exist_ok=True)
    out.chmod(0o700)
    # The grading modules; the adapter's own modules are found next to this program.
    sys.path[0:0] = [str(GRADING)]
    import common
    run_id = os.environ.get("CB_SINGLE_HOST_RUN","x2-"+uuid.uuid4().hex[:12])
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,62}",run_id):
        print("CB_SINGLE_HOST_RUN must be a Docker-compatible run identifier",file=sys.stderr)
        return 3
    sim = Path(os.environ.get("CB_X2_SIM",str(args.repo/"infrastructure/simaccel"))).resolve()
    args.seeds = [PROFILE["seeds"][0]] if args.bootstrap else PROFILE["seeds"]
    if args.collector:
        collect(args,out,run_id,out/"build-work/submission",args.collector,out/"build-work")
        return 0
    try:
        preflight(args,out,sim)
    except Exception as exc:  # noqa: BLE001 - every reason belongs in the refusal
        print(f"X2 cannot be graded here: {exc}",file=sys.stderr)
        return 3
    (out/"authored-checks.json").write_bytes((GRADING/"checks.json").read_bytes())
    sandbox = out/"build-work"
    candidate = sandbox/"submission"
    try:
        sandbox.mkdir(mode=0o700)
        if args.submission:
            shutil.copytree(args.submission.resolve(),candidate,ignore=shutil.ignore_patterns(*common.IGNORED_SOURCE_PARTS))
        else:
            # The bundled reference is the starting tree with the reference solution applied.
            shutil.copytree(TASK/"environment/app",candidate,symlinks=True)
            subprocess.run([TASK/"solution/solve.sh",candidate],check=True)
        (out/"runtime-provenance.json").write_text(json.dumps(provenance(args,candidate,sim),indent=2)+"\n")
        score(args,out,run_id,candidate,sim)
    except Exception as exc:
        with (out/"errors.log").open("a") as log:
            traceback.print_exc(file=log)
        print(f"X2 collection interrupted: {type(exc).__name__}: {exc}",file=sys.stderr)
    try:
        clean = teardown(out,run_id)
    except (OSError,subprocess.SubprocessError) as exc:
        clean = False
        print(f"X2 cleanup failed: {type(exc).__name__}: {exc}",file=sys.stderr)
    if not args.bootstrap:
        # Keep archive identity receipts and clean build output from this invocation only.
        shutil.rmtree(sandbox,ignore_errors=True)
        shutil.rmtree(out/"sdk-materials",ignore_errors=True)
    return finish(out,observations(out),clean,PROFILE, candidate=bool(args.submission) and not args.bootstrap)


def teardown(out,run_id):
    """Remove what this run left in Docker; true if nothing was left."""
    from cluster import PART,docker
    label = f"label={PART}={run_id}"
    deadline = time.monotonic() + 2
    while True:
        active = docker("ps","-aq","--filter",label).stdout.split()
        networks = docker("network","ls","-q","--filter",label).stdout.split()
        if not (active or networks) or time.monotonic() >= deadline:
            break
        time.sleep(.1)
    (out/"teardown.json").write_text(json.dumps(
        {"run_id":run_id,"resources_present_before_automatic_cleanup":len(active)+len(networks)}))
    for container in active:
        docker("rm","-f",container.decode(),check=False)
    for network in networks:
        docker("network","rm",network.decode(),check=False)
    return not active and not networks


if __name__ == "__main__":
    raise SystemExit(main())
