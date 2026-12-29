"""Grade one submission against a materialized task package on an isolated Linux grading host.

    python -m cbtools.grader.run --task build/tasks/F1-D2/p000 --submission DIR --out runs/X
        [--suites leaf,comp] [--tests ID,ID] [--quick] [--sut-cpus 0-3] [--grader-cpus 4-11] [--build docker]

The grader re-executes itself inside a private user + network + mount
namespace: the build and every test run without any outside network, node
addresses are loopback IPs private to the run, and concurrent runs cannot
collide. Stages follow spec §10.2: 0 static, 2 build, 3 provision,
4 deploy + readiness gate, 5 suites, 7 summary (6 STM and 8/9 are not part of
the P1a slice).

With --backend containers the grader instead runs as root on the grading host, and every node is a
container (cbtools.runtime.containers), with a locally available Docker daemon.

With --build docker, stage 2 runs before
the namespace is entered, in a fresh container of the agent image (spec §19.2)
on the grading host: unprivileged, read-only root, empty caches and offline by default.
CB_BUILD_IMAGE selects the build image; CB_BUILD_NETWORK can select a separately
configured registry allowlist network. VM provisioning and agent orchestration are external.
"""

from __future__ import annotations

import argparse
import fcntl
import hashlib
import importlib.util
import json
import os
import resource
import shutil
import signal
import subprocess
import sys
import threading
import time
import traceback
import uuid
import zlib
from pathlib import Path
from typing import Any

import jsonschema
import yaml

from cbtools.protocols import kvp
from cbtools.grader import results
from cbtools.runtime import canary
from cbtools.runtime.namespace import LocalCluster, parse_cpus
from cbtools.runtime.containers import BASE, ContainerCluster
from cbtools.validation import submission as static
from cbtools.grader.context import Inconclusive, InfraError, TestContext, TestFailure
from cbtools.paths import IMPORT_ROOT, PACKAGE_ROOT, repository_root

REPO = repository_root()
TOOLCHAINS = Path(os.environ.get("CB_TOOLCHAINS", "/usr/local"))
SUITE_ORDER = ["leaf", "comp", "sub", "e2e", "flt", "slo", "ops", "sdk", "pub"]
LIMITS = {"build": 45 * 60, "up": 10 * 60, "status": 10, "down": 5 * 60}
BUILD_IMAGE = os.environ.get("CB_BUILD_IMAGE", "infracraftbench-build:dev")
BUILD_NETWORK = os.environ.get("CB_BUILD_NETWORK", "none")
COPY_IGNORE = shutil.ignore_patterns(".git", ".idd-build")


def log(fp, msg: str) -> None:
    line = f"[{time.strftime('%H:%M:%S')}] {msg}"
    print(line, flush=True)
    fp.write(line + "\n")
    fp.flush()


def run_in_namespace(cmd: list[str], env: dict[str, str], cwd: Path) -> int:
    """Run `unshare ... python -m X` and pass SIGTERM/SIGINT on to the process inside.

    unshare --fork ignores SIGTERM while it waits for its child, so a signal sent
    to unshare alone never reaches the grader; signal the child's process group."""
    child = subprocess.Popen(cmd, env=env, cwd=str(cwd), start_new_session=True)

    def forward(*_: Any) -> None:
        try:
            os.killpg(child.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass

    signal.signal(signal.SIGTERM, forward)
    signal.signal(signal.SIGINT, forward)
    return child.wait()


def docker_build(sub: Path, out: Path, app_mount: str | None = None, shared: Path | None = None, *,
                 engine=("docker",), labels=(), tmpfs_size="16g", pids_limit=8192) -> dict[str, Any]:
    """Build in local Docker before entering the grader namespace.

    The copied work tree is mounted at the same path the selected node backend uses.
    Root invokes the build as the node service user; other callers keep their uid/gid.
    """
    app = out / "app"
    where = app_mount or str(app)
    shutil.copytree(sub, app, symlinks=True, ignore=COPY_IGNORE)
    uid, gid = (1000, 1000) if os.geteuid() == 0 else (os.getuid(), os.getgid())
    if os.geteuid() == 0:
        for path in [app, *app.rglob("*")]:
            os.chown(path, uid, gid, follow_symlinks=False)
    name = f"cb-build-{uuid.uuid4().hex[:12]}"
    home = "/tmp/home"
    env = {"HOME": home, "TMPDIR": "/tmp", "LANG": "C.UTF-8", "IDD_APP_DIR": where,
           "CARGO_HOME": f"{home}/.cargo", "GOPATH": f"{home}/go", "GOMODCACHE": f"{home}/go/pkg/mod",
           "GOCACHE": f"{home}/.cache/go-build", "GOFLAGS": "-mod=readonly", "npm_config_cache": f"{home}/.npm",
           "UV_CACHE_DIR": f"{home}/.cache/uv", "PIP_CACHE_DIR": f"{home}/.cache/pip",
           "GRADLE_USER_HOME": f"{home}/.gradle", "MAVEN_OPTS": f"-Dmaven.repo.local={home}/.m2/repository"}
    args = [*engine, "run", "--rm", "--name", name]
    for label in labels:
        args += ["--label", label]
    args += ["--network", BUILD_NETWORK, "--user", f"{uid}:{gid}", "--read-only",
             "--tmpfs", f"/tmp:rw,exec,size={tmpfs_size}", "--cpus", "8", "--memory", "16g",
             "--pids-limit", str(pids_limit), "-v", f"{app}:{where}", "-w", where]
    for k, v in env.items():
        args += ["-e", f"{k}={v}"]
    if shared is not None:
        args += ['-v',f'{shared}:/opt/infracraftbench:ro','-e','LD_LIBRARY_PATH=/opt/infracraftbench/lib',
                 '-e','PYTHONPATH=/opt/infracraftbench/python']
    args += [BUILD_IMAGE, "bash", "-c", 'mkdir -p "$HOME" && exec bash ./deploy.sh build']
    image_id = subprocess.run([*engine, "image", "inspect", "-f", "{{.Id}}", BUILD_IMAGE], capture_output=True,
                              text=True, stdin=subprocess.DEVNULL, timeout=60).stdout.strip()
    t0 = time.monotonic()
    rc, timed_out = None, False
    with open(out / "build.log", "wb") as bl:
        try:
            rc = subprocess.run(args, stdout=bl,
                                stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, timeout=LIMITS["build"]).returncode
        except subprocess.TimeoutExpired:
            timed_out = True
            subprocess.run([*engine, "kill", name], capture_output=True, stdin=subprocess.DEVNULL, timeout=60)
    res = {"backend": "docker", "image": BUILD_IMAGE, "image_id": image_id, "exit": rc, "timeout": timed_out,
           "secs": round(time.monotonic() - t0, 1), "app_mount": where}
    (out / "build.json").write_text(json.dumps(res, indent=2))
    return res


class DeployFailed(Exception):
    pass


class TestTimeout(BaseException):
    """Raised in the main thread (SIGALRM from the watchdog) when the running test passes its limit or
    the grader passes its RSS limit. A BaseException, so a test's `except Exception` cannot swallow
    it; the test's own cleanup runs. A test that ran past its limit is a FAIL of the submission and grading goes on
    (spec §14.1: verifier timeouts are not retried); the grader's RSS limit, or a cleanup that does not end either,
    stops grading as an infrastructure error."""


CLEANUP_S = 120   # after the first alarm a test's cleanup (its finally blocks) gets this long, then another


def run_limit(t: dict[str, Any]) -> float:
    """Wall-clock limit of one run of a test. Generous against tests.yaml timeout_s, which nothing
    enforced before P1b: it stops hung or runaway tests (a P1b test once ran 19 h), it does not grade
    speed. The slowest normal run seen so far took 1.6 x timeout_s."""
    s = float(t.get("timeout_s") or 1200)
    return max(3 * s, s + 600)


def _load_phase(notes: Any) -> str:
    """'; load phase N s' when a load tool's summary in the notes says how long its load phase took."""
    stack = [notes]
    while stack:
        x = stack.pop()
        if isinstance(x, dict):
            if isinstance(x.get("load_phase_s"), (int, float)):
                return f"; load phase {x['load_phase_s']:.0f} s"
            stack.extend(x.values())
        elif isinstance(x, list):
            stack.extend(x)
    return ""


def rss_bytes() -> int:
    for line in Path("/proc/self/status").read_text().splitlines():
        if line.startswith("VmRSS:"):
            return int(line.split()[1]) * 1024
    return 0


def default_rss_limit() -> int:
    """Half of the machine's memory, at most 24 GiB (the grader's own RSS is normally far below 1 GiB)."""
    for line in Path("/proc/meminfo").read_text().splitlines():
        if line.startswith("MemTotal:"):
            return min(int(line.split()[1]) * 1024 // 2, 24 << 30)
    return 24 << 30


class Grader:
    engine = ("docker",)
    host_commands = ("docker", "nsenter", "iptables-restore", "nft", "mount", "umount", "mkfs.ext4")
    inference_cluster = None
    redeploy_stability_s = 3
    all_seeds = False
    verifier_manifest = None

    @property
    def initial_stability_s(self):
        return 5 if self.a.quick else 30

    def __init__(self, a: argparse.Namespace):
        self.a = a
        self.pkg = Path(a.task).resolve()
        self.sub = Path(a.submission).resolve()
        self.out = Path(a.out).resolve()
        self.prebuilt = getattr(a, "prebuilt", False) or os.environ.get("CB_PREBUILT") == "1"
        self.backend = a.backend
        if not self.prebuilt:
            if self.out.exists() and any(self.out.iterdir()):
                raise ValueError('--out must be empty; previous grading evidence is not overwritten')
            self.out.mkdir(parents=True, exist_ok=True)
        self.logf = open(self.out / "grader.log", "a" if self.prebuilt else "w")
        self.hidden = json.loads((self.pkg / "tests" / "params.json").read_text())
        self.family = self.hidden.get('family', self.hidden['task'].split('-')[0])
        self.schema = kvp.Schema.load(self.pkg / "tests" / "kvp.json") if self.family == 'F1' else None
        self.constants = yaml.safe_load((self.pkg / "hidden" / "contract_constants.yaml").read_text())
        self.tests = yaml.safe_load((self.pkg / "tests" / "tests.yaml").read_text())
        self.reqs = yaml.safe_load((self.pkg / "task" / "reqs.yaml").read_text())
        self.topology = yaml.safe_load((self.pkg / "task" / "topology.yaml").read_text())
        self.tools_bin = Path(a.tools_bin).resolve() if a.tools_bin else REPO / "shared" / "build" / "bin"
        self.sut_cpus = parse_cpus(a.sut_cpus)
        self.grader_cpus = a.grader_cpus
        self.app = self.out / "app"
        self.deploy_n = 0
        self.cluster: LocalCluster | None = None
        self.inventory_path: Path | None = None
        self.endpoints: dict[str, Any] | None = None
        self.shared = False
        self.task = {"id": self.hidden["task"], "depth": self.hidden["depth"]}
        # Watchdog state (see _watchdog): the running test's deadline, why grading must stop.
        self.deadline: float | None = None
        self.abort: str | None = None
        self.rss_reason: str | None = None
        self.rss_limit = int(a.rss_limit_gib * (1 << 30)) if a.rss_limit_gib else default_rss_limit()
        self.finished = threading.Event()
        self.deployment_prefix = uuid.uuid4().hex[:10]

    # ------------------------------------------------------------ stage 2: build
    def build_container(self, shared):
        docker_build(self.sub, self.out, app_mount="/opt/app", shared=shared, engine=self.engine)

    def build(self) -> bool:
        if self.backend == 'containers' and not self.prebuilt:
            if self.a.build != 'docker':
                raise InfraError('containers require --build docker')
            shared = Path(os.environ.get('CB_F2_RUNTIME',str(REPO/'build/f2-runtime')))/'shared' if self.family == 'F2' else None
            self.build_container(shared)
            self.prebuilt = True
        if self.prebuilt:
            res = json.loads((self.out / "build.json").read_text())
            log(self.logf, f"stage 2: deploy.sh build in {res['image']} ({res['image_id'][:19]}): "
                           f"exit {res['exit']}, {res['secs']} s{' (timeout)' if res['timeout'] else ''}")
            if res["exit"] != 0:
                log(self.logf, "build failed (see build.log)")
                return False
            if self.backend == "namespace":
                subprocess.run(["mount", "--bind", str(self.app), str(self.app)], check=False)
                subprocess.run(["mount", "-o", "remount,ro,bind", str(self.app)], check=False)
            return True
        if self.backend == "containers":
            log(self.logf, "stage 2: the container backend needs --build docker or a prebuilt work tree")
            return False
        shutil.copytree(self.sub, self.app, symlinks=True, ignore=COPY_IGNORE)
        home = self.out / "build-env" / "home"
        tmp = self.out / "build-env" / "tmp"
        cache = self.out / "build-env" / "cache"
        for d in (home, tmp, cache):
            d.mkdir(parents=True, exist_ok=True)
        go_mirror = REPO / "mirror" / "go"
        env = {
            "PATH": f"{TOOLCHAINS / 'go' / 'bin'}:{TOOLCHAINS / 'uv' / 'bin'}:/usr/local/bin:/usr/bin:/bin",
            "HOME": str(home), "TMPDIR": str(tmp), "LANG": "C.UTF-8",
            "IDD_APP_DIR": str(self.app),
            "GOTOOLCHAIN": "local", "GOSUMDB": "off", "GOFLAGS": "-mod=readonly",
            "GOPROXY": f"file://{go_mirror}" if go_mirror.exists() else "off",
            "GOCACHE": str(cache / "go-build"), "GOMODCACHE": str(cache / "gomod"), "GOPATH": str(cache / "gopath"),
            "UV_PYTHON_DOWNLOADS": "never", "UV_CACHE_DIR": str(cache / "uv"),
            "PIP_NO_INDEX": "1",
        }
        log(self.logf, "stage 2: deploy.sh build")
        if not (self.app / "deploy.sh").exists():
            log(self.logf, "build failed: deploy.sh missing")
            return False
        with open(self.out / "build.log", "wb") as bl:
            try:
                p = subprocess.run(["bash", "./deploy.sh", "build"], cwd=self.app, env=env, stdout=bl,
                                   stderr=subprocess.STDOUT, timeout=LIMITS["build"])
            except subprocess.TimeoutExpired:
                log(self.logf, "build failed: timeout")
                return False
        if p.returncode != 0:
            log(self.logf, f"build failed: exit code {p.returncode} (see build.log)")
            return False
        # Nodes see the post-build work tree read-only (deploy.md Section 2).
        subprocess.run(["mount", "--bind", str(self.app), str(self.app)], check=False)
        subprocess.run(["mount", "-o", "remount,ro,bind", str(self.app)], check=False)
        return True

    # ------------------------------------------------------------ deployer
    def deployer(self, args: list[str], timeout: float) -> subprocess.CompletedProcess:
        if self.backend == "containers":
            assert self.cluster is not None
            return self.cluster.deployer(args, timeout)
        env = {"PATH": "/usr/local/bin:/usr/bin:/bin", "HOME": str(self.out / "deployer-home"), "LANG": "C.UTF-8",
               "IDD_APP_DIR": str(self.app)}
        (self.out / "deployer-home").mkdir(exist_ok=True)
        return subprocess.run(["bash", "./deploy.sh", *args], cwd=self.app, env=env, capture_output=True,
                              timeout=timeout)

    def provision(self) -> None:
        self.deploy_n += 1
        root = self.out / "nodes" / f"deploy-{self.deploy_n:03d}"
        cls = ContainerCluster if self.backend == "containers" else LocalCluster
        kwargs = {}
        if self.family == 'F2':
            from cbtools.runtime.inference import InferenceCluster
            if self.backend != 'containers':
                raise InfraError('F2 requires the containers backend to isolate device sockets and per-node files')
            cls = self.inference_cluster or InferenceCluster
            kwargs = dict(hidden=self.hidden, grader_cpus=self.grader_cpus)
        self.cluster = cls(root, self.topology, self.app, self.tools_bin, self.sut_cpus,
                           int(self.hidden["params"]["reserved"]["node_agent_port"]),
                           f'{self.deployment_prefix}-{self.deploy_n:03d}', **kwargs)
        try:
            self.cluster.start()
        except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
            raise InfraError(f'cannot provision grading runtime: {exc}') from exc

    def teardown(self) -> None:
        if self.cluster is None:
            return
        if self.inventory_path is not None:
            try:
                self.deployer(["down", "--inventory", str(self.inventory_path)], LIMITS["down"])
            except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
                log(self.logf, f'deploy.sh down: {exc}')
        try:
            self.cluster.stop()
            self.cluster.discard_data()
        finally:
            self.cluster = None
            self.inventory_path = None
            self.endpoints = None

    def deploy(self, config: dict[str, Any], stability_s: float) -> dict[str, Any]:
        """Provision fresh nodes and run deploy.sh up/status; raise DeployFailed."""
        self.teardown()
        self.provision()
        assert self.cluster is not None
        cfg: dict[str, Any] = ({'capacity_bytes': int(self.hidden['calibration']['capacity_bytes'])}
                               if self.family == 'F1' else {})
        if self.topology.get("initial_members"):
            cfg["members"] = list(self.topology["initial_members"])   # F1-D4: config.members
        cfg.update(config)
        inv = self.cluster.inventory(self.task["id"], self.hidden["variant"], cfg)
        jsonschema.validate(inv, json.loads((self.pkg/'task/interfaces/inventory.schema.json').read_text()))
        self.inventory_path = self.cluster.deploy_dir / "inventory.json"
        self.inventory_path.write_text(json.dumps(inv, indent=2))
        eps_path = self.cluster.deploy_dir / "endpoints.json"
        t0 = time.monotonic()
        try:
            p = self.deployer(["up", "--inventory", str(self.inventory_path), "--out", str(eps_path)], LIMITS["up"])
        except subprocess.TimeoutExpired:
            raise DeployFailed("deploy.sh up timed out") from None
        (self.cluster.deploy_dir / "up.log").write_bytes(p.stdout + p.stderr)
        if p.returncode != 0:
            raise DeployFailed(f"deploy.sh up exited {p.returncode}: {p.stderr[-300:]!r}")
        try:
            eps = json.loads(eps_path.read_text())
            jsonschema.validate(eps, json.loads((self.pkg / "task" / "interfaces" / "endpoints.schema.json").read_text()))
        except Exception as e:  # noqa: BLE001
            raise DeployFailed(f"invalid endpoints file: {str(e).splitlines()[0][:200]}") from None
        addresses = {n["address"] for n in inv["nodes"]}
        order = [n["address"] for n in inv["nodes"]]
        for svc, addrs in eps["services"].items():
            for a in addrs:
                if a.rsplit(":", 1)[0] not in addresses:
                    raise DeployFailed(f"endpoint {svc}={a} is not on a node address")
            # D4 and deeper, deploy.md section 6: exactly one address on every node of the inventory, in inventory order
            # (tests address node i through entry i, so a short list would otherwise end every test in a verifier error).
            # The single-node cards of D2 and D3 do not say so, and allow several addresses of a service.
            if self.family == 'F1' and int(self.task["depth"]) >= 4 and [a.rsplit(":", 1)[0] for a in addrs] != order:
                raise DeployFailed(f"endpoints file: service {svc} lists {len(addrs)} address(es), not one on each of the "
                                   f"{len(order)} inventory nodes in inventory order")
        status_schema = json.loads((self.pkg / "task" / "interfaces" / "status-output.schema.json").read_text())
        while True:
            if time.monotonic() - t0 > LIMITS["up"]:
                raise DeployFailed("deploy.sh status never reported ready")
            try:
                s = self.deployer(["status", "--inventory", str(self.inventory_path)], LIMITS["status"])
            except subprocess.TimeoutExpired:
                raise DeployFailed("deploy.sh status exceeded 10 s") from None
            lines = s.stdout.decode(errors="replace").strip().splitlines()
            if s.returncode == 0:
                try:
                    doc = json.loads(lines[-1]) if len(lines) == 1 else None
                    jsonschema.validate(doc, status_schema)
                    if doc.get("ready") is not True:
                        raise ValueError("ready is not true")
                except Exception as e:  # noqa: BLE001
                    raise DeployFailed(f"deploy.sh status output invalid: {e}") from None
                break
            time.sleep(2)
        self.endpoints = eps
        if self.family == 'F2':
            loaded = sum(any(m['release'] == self.hidden['params']['model']['id'] and m['state'] == 'LOADED_LOADED'
                             for m in d.rpc('ListLoaded')['item']) for d in self.cluster.devices)
            if loaded < min(3, len(self.cluster.devices)):
                raise DeployFailed('readiness reported before the required base model replicas loaded')
        # Stability window: no exits/restarts and every readiness endpoint 200.
        since = int(time.time() * 1000)
        end = time.monotonic() + stability_s
        while True:
            for a in eps["services"]["admin"]:
                code = http_status(f"http://{a}/readyz")
                if code != 200:
                    raise DeployFailed(f"/readyz on {a} returned {code} during the stability window")
            bad = [e for e in self.cluster.events() if e["time_ms"] >= since and e["kind"] in ("exit", "restart")]
            if bad:
                raise DeployFailed(f"service exited or restarted during the stability window: {bad[0]}")
            if time.monotonic() >= end:
                break
            time.sleep(1)
        self.cluster.ready_at = time.monotonic()
        return eps

    # ------------------------------------------------------------ stage 5
    def load_entry(self, entry: str):
        if self.family == 'F2':
            from cbtools.grader.f2.registry import run
            if entry != 'cb_f2:run':
                raise ValueError(f'invalid F2 test entry: {entry}')
            return run
        mod_name, fn_name = entry.split(":")
        suites = self.pkg / "tests" / "suites"
        if str(suites) not in sys.path:
            sys.path.insert(0, str(suites))
        path = suites / f"{mod_name}.py"
        key = f"cbsuite_{mod_name}"
        if key not in sys.modules:
            spec = importlib.util.spec_from_file_location(key, path)
            mod = importlib.util.module_from_spec(spec)
            sys.modules[key] = mod
            spec.loader.exec_module(mod)
        return getattr(sys.modules[key], fn_name)

    def select(self) -> list[dict[str, Any]]:
        tests = list(self.tests)
        if self.a.suites:
            want = set(self.a.suites.split(","))
            tests = [t for t in tests if t["suite"] in want]
        if self.a.tests:
            want = set(self.a.tests.split(","))
            unknown = want - {t['id'] for t in tests}
            if unknown:
                raise ValueError('unknown or excluded test IDs: ' + ', '.join(sorted(unknown)))
            tests = [t for t in tests if t["id"] in want]
        if not tests:
            raise ValueError('test selection is empty')
        return sorted(tests, key=lambda t: (SUITE_ORDER.index(t["suite"]), t["id"]))

    def case_seeds(self, t):
        """Keep the original run indices when an adapter selects only some seeds."""
        statistical = t["method"] == "statistical"
        runs = 3 if statistical else int(t.get("seeds", 1))
        if self.a.quick:
            runs = min(runs, 2 if statistical else 1)
        offset = zlib.crc32(t["id"].encode()) % 997
        return [(i, 1000 * (i + 1) + offset) for i in range(runs)]

    def run_test(self, t: dict[str, Any]) -> dict[str, Any]:
        statistical = t["method"] == "statistical"
        seeds = self.case_seeds(t)
        runs = len(seeds)
        need = 2 if statistical and runs == 3 else runs
        passes = 0
        outcome = results.PASS
        msgs: list[str] = []
        notes: list[dict[str, Any]] = []
        limit = run_limit(t)
        t0 = time.monotonic()
        for i, seed in seeds:
            attempt = 0
            while True:
                ctx = None
                try:
                    fn = self.load_entry(t['entry'])
                    if t.get("reset", "none") == "redeploy":
                        self.deploy({}, stability_s=self.redeploy_stability_s)
                        self.shared = False
                    elif not self.shared or self.endpoints is None:
                        self.deploy({}, stability_s=self.redeploy_stability_s)
                        self.shared = True
                    context_type = TestContext
                    if self.family == 'F2':
                        from cbtools.grader.f2.context import InferenceContext
                        context_type = InferenceContext
                    ctx = context_type(pkg=self.pkg, out_dir=self.out / "tests" / t["id"] / f"run-{i + 1}", test=t,
                                      seed=seed, schema=self.schema, hidden=self.hidden, constants=self.constants,
                                      endpoints=self.endpoints, get_cluster=lambda: self.cluster, tools_bin=self.tools_bin,
                                      grader_cpus=self.grader_cpus, redeploy=self._redeploy_for_test,
                                      deploy_cli=self._deploy_cli, quick=self.a.quick, run_index=i)
                    before = self._canary() if statistical else None
                    self.deadline = run_deadline = time.monotonic() + limit
                    try:
                        fn(ctx)
                    finally:
                        self.deadline = None
                        if hasattr(ctx, 'save'):
                            ctx.save()
                    if before is not None:
                        self._canary_check(before, ctx)
                    passes += 1
                    notes.append(ctx.notes)
                    break
                except TestTimeout:
                    run_notes = getattr(locals().get("ctx"), "notes", {})
                    notes.append(run_notes)
                    late = time.monotonic() - run_deadline
                    if self.rss_reason or late > CLEANUP_S:
                        # The grader itself is in trouble, or the test's cleanup did not end: what is left
                        # running is unknown, so nothing after it can be trusted.
                        why = self.rss_reason or (f"ran past its limit of {limit:.0f} s and its cleanup past "
                                                  f"{CLEANUP_S} s more")
                        msgs.append(f"run {i + 1}: grading stopped: the test {why}")
                        outcome = results.ERROR_INFRA
                        self.abort = f"{t['id']} {why}"
                        break
                    # The submission was too slow for the test to finish (at 3 x timeout_s; the references
                    # use a fraction of it). A FAIL, not an infrastructure error: a retry would only meet the
                    # limit again (spec §14.1). The deployment is redeployed for the next test.
                    msgs.append(f"run {i + 1}: the test ran past its limit of {limit:.0f} s (timeout_s "
                                f"{t.get('timeout_s')}): the submission was too slow for it to finish"
                                f"{_load_phase(run_notes)}")
                    self.shared = False
                    break
                except (AssertionError, kvp.DecodeError, ConnectionError, TimeoutError) as e:
                    # Protocol violations, closed connections and timeouts are the SUT's doing.
                    msgs.append(f"run {i + 1}: {type(e).__name__ + ': ' if not isinstance(e, TestFailure) else ''}{e}")
                    notes.append(getattr(locals().get("ctx"), "notes", {}))
                    break
                except Inconclusive as e:
                    msgs.append(f"run {i + 1}: inconclusive: {e}")
                    notes.append(getattr(locals().get("ctx"), "notes", {}))
                    outcome = results.INCONCLUSIVE
                    break
                except (InfraError, DeployFailed) as e:
                    attempt += 1
                    if isinstance(e, DeployFailed) and t.get("reset", "none") != "none":
                        msgs.append(f"run {i + 1}: redeploy failed: {e}")
                        break
                    if attempt > 2:
                        msgs.append(f"run {i + 1}: infrastructure error: {e}")
                        outcome = results.ERROR_INFRA
                        break
                    log(self.logf, f"  infra error, retrying: {e}")
                    self.shared = False
                except Exception as e:  # noqa: BLE001 - a grader bug must not pass a test
                    msgs.append(f"run {i + 1}: verifier error: {type(e).__name__}: {e}")
                    (self.out / "tests" / t["id"]).mkdir(parents=True, exist_ok=True)
                    (self.out / "tests" / t["id"] / f"traceback-{i + 1}.txt").write_text(traceback.format_exc())
                    outcome = results.VERIFIER_BUG
                    break
            if outcome in (results.ERROR_INFRA, results.INCONCLUSIVE, results.VERIFIER_BUG):
                break
            failures = (i + 1) - passes
            if not getattr(self.a, "all_seeds", self.all_seeds) and failures > runs - need:
                break
        if outcome == results.PASS:
            outcome = results.PASS if passes >= need else results.FAIL
        rec = {k: t.get(k) for k in ("id", "suite", "reqs", "layer", "rdt_node", "traps", "prereqs", "method",
                                     "gate", "weight")}
        rec.update({"status": outcome, "runs": runs, "passes": passes, "need": need,
                    "seconds": round(time.monotonic() - t0, 1), "limit_s": round(limit), "messages": msgs,
                    "notes": notes})
        rec["weight"] = rec.get("weight") or 1
        rec["traps"] = rec.get("traps") or []
        rec["prereqs"] = rec.get("prereqs") or []
        requirement_runs={}
        for note in notes:
            for requirement,verdict in note.get('requirement_results',{}).items():
                requirement_runs.setdefault(requirement,[]).append(verdict['status'])
        if requirement_runs:
            rec['requirements']={key:results.PASS if verdicts.count(results.PASS)>=need else
                                 results.FAIL if verdicts.count(results.FAIL)>runs-need else results.INCONCLUSIVE
                                 for key,verdicts in requirement_runs.items()}
        return rec

    def _on_alarm(self, *_: Any) -> None:
        if self.deadline is not None:   # a late alarm after the test returned is dropped
            raise TestTimeout()

    def _watchdog(self) -> None:
        """Stops a test that runs past its limit, and a grader whose RSS passes its limit (a runaway
        test, e.g. load threads that are never stopped, must not take the machine down): SIGALRM to the
        main thread, whose handler raises TestTimeout there. The test's cleanup then gets CLEANUP_S,
        after which the alarm repeats."""
        main = threading.main_thread().ident
        while not self.finished.wait(5):
            now = time.monotonic()
            if self.rss_reason is None and (rss := rss_bytes()) > self.rss_limit:
                self.rss_reason = (f"pushed the grader's RSS to {rss / 2**30:.1f} GiB "
                                   f"(limit {self.rss_limit / 2**30:.1f} GiB)")
                self.abort = self.abort or f"grader RSS {rss / 2**30:.1f} GiB"
                log(self.logf, f"watchdog: {self.rss_reason}")
                if self.deadline is not None:
                    self.deadline = now
            if self.deadline is not None and now >= self.deadline:
                self.deadline = now + CLEANUP_S
                signal.pthread_kill(main, signal.SIGALRM)

    def _unrun(self, t: dict[str, Any], status: str, msg: str) -> dict[str, Any]:
        rec = {k: t.get(k) for k in ("id", "suite", "reqs", "layer", "rdt_node", "traps", "prereqs",
                                     "method", "gate", "weight")}
        rec.update({"status": status, "messages": [msg]})
        rec["weight"] = rec.get("weight") or 1
        rec["traps"] = rec.get("traps") or []
        rec["prereqs"] = rec.get("prereqs") or []
        return rec

    def _canary(self) -> dict[str, Any] | None:
        if self.a.canary == "off":
            return None
        scratch = BASE if self.backend == "containers" else self.out
        if self.family == "F2":
            scratch = self.cluster.root if self.backend == "containers" and self.cluster is not None else self.out
        try:
            return canary.measure(self.sut_cpus[0], parse_cpus(self.grader_cpus)[0], scratch)
        except OSError as exc:
            if self.family != "F2":
                raise
            raise InfraError(f"machine canary could not use {scratch}: {exc}") from exc

    def _canary_check(self, before: dict[str, Any], ctx: TestContext) -> None:
        """Spec §11.3 step 7: a latency run between two canaries that differ by > 10% is not trusted."""
        after = self._canary()
        if after is None:
            return
        d = canary.drift(before, after)
        ctx.note("canary", {"before": before, "after": after, "drift": d})
        worst = max(d.values())
        if worst > canary.DRIFT_LIMIT:
            msg = f"machine drift {worst:.0%} across the measurement ({d})"
            if self.a.canary == "enforce":
                raise InfraError(msg)
            log(self.logf, f"  canary: {msg} (recorded only)")

    def _deploy_cli(self, args: list[str]) -> subprocess.CompletedProcess:
        sub = args[0]
        return self.deployer([*args, "--inventory", str(self.inventory_path)], LIMITS.get(sub, 600))

    def _redeploy_for_test(self, config: dict[str, Any]) -> dict[str, Any]:
        self.shared = False
        return self.deploy(config, stability_s=self.redeploy_stability_s)

    # ------------------------------------------------------------ main
    def run(self) -> dict[str, Any]:
        run_id = uuid.uuid4().hex[:12]
        stages = {"static": "skipped", "build": "skipped", "deploy": "skipped"}
        extra: dict[str, Any] = {'quick': self.a.quick, 'filtered': bool(self.a.tests or self.a.suites),
                                 'expected_tests': [t['id'] for t in self.tests],
                                 'expected_check_mapping': [{'id':t['id'],'reqs':t['reqs']} for t in self.tests]}
        environment = self.pkg/'environment/manifest.yaml'
        extra['environment'] = yaml.safe_load(environment.read_text()) if environment.exists() else {
            'environment_frozen': False, 'calibration_validated': False}
        log(self.logf, f"grading {self.sub} against {self.pkg.name} ({self.task['id']} {self.hidden['variant']})")
        tests = list(self.tests)
        recs: list[dict[str, Any]] = []
        original_affinity=os.sched_getaffinity(0)
        try:
            tests = self.select()
            st = static.scan(self.sub, self.hidden["hidden_canary"],family=self.family)
            extra["static"] = st
            stages["static"] = "violation" if st["fatal"] else "ok"
            log(self.logf, f"stage 0: {stages['static']} {st['violations'] or ''} flags={st['flags']}")
            self.host_requirements()
            verifier_cpus=set(parse_cpus(self.grader_cpus))
            if self.family=='F2':
                allocated=parse_cpus(self.grader_cpus)
                verifier_cpus-=set(allocated[:len(self.topology['devices'])])
                if self.hidden['depth']>=6:
                    verifier_cpus.discard(allocated[-2])
            os.sched_setaffinity(0,verifier_cpus)
            extra['runtime_manifest']=getattr(self,'runtime_manifest',None)
            extra['grader_sources']={str(p.relative_to(PACKAGE_ROOT)):hashlib.sha256(p.read_bytes()).hexdigest()
                                     for p in sorted(PACKAGE_ROOT.rglob('*.py'))}
            if self.verifier_manifest:
                lock = self.pkg / self.verifier_manifest
                if not lock.is_file():
                    raise InfraError("F2 verifier source manifest is missing")
                for name, want in json.loads(lock.read_text()).items():
                    if extra["grader_sources"].get(name) != want:
                        raise InfraError("verifier sources changed after materialization: " + name)
            if stages["static"] == "ok":
                stages["build"] = "ok" if self.build() else "failed"
            if stages["build"] == "ok":
                log(self.logf, "stage 3-4: provision, deploy.sh up, readiness gate")
                try:
                    self.deploy({}, stability_s=self.initial_stability_s)
                    stages["deploy"] = "ok"
                    self.shared = True
                except DeployFailed as e:
                    stages["deploy"] = "failed"
                    extra["deploy_error"] = str(e)
                    log(self.logf, f"deploy failed: {e}")
            if stages["deploy"] == "ok":
                signal.signal(signal.SIGALRM, self._on_alarm)
                watchdog = threading.Thread(target=self._watchdog, name="watchdog", daemon=True)
                watchdog.start()
                for k, t in enumerate(tests):
                    if self.abort:
                        log(self.logf, f"grading stopped: {self.abort}")
                        recs.extend(self._unrun(x, results.ERROR_INFRA, f"not run: grading stopped ({self.abort})")
                                    for x in tests[k:])
                        extra["stopped"] = self.abort
                        break
                    log(self.logf, f"stage 5: {t['id']} ({t['suite']}, seeds={t.get('seeds', 1)}, reset={t.get('reset', 'none')})")
                    rec = self.run_test(t)
                    log(self.logf, f"  -> {rec['status']} in {rec['seconds']}s {rec['messages'][:1]}")
                    recs.append(rec)
                    checkpoint=self.out/'tests.json.tmp'
                    checkpoint.write_text(json.dumps(recs,indent=2,default=str)+'\n')
                    checkpoint.replace(self.out/'tests.json')
                else:
                    if self.abort:
                        extra["stopped"] = self.abort
        except (KeyboardInterrupt, SystemExit) as exc:
            stages['runtime'] = 'error_infra'
            extra['runtime_error'] = f'grading interrupted ({type(exc).__name__})'
            extra['stopped'] = 'interrupted'
        except InfraError as exc:
            stages['runtime'] = 'error_infra'
            extra['runtime_error'] = str(exc)
        except Exception as exc:
            stages['runtime'] = 'verifier_bug'
            extra['runtime_error'] = f'{type(exc).__name__}: {exc}'
            (self.out/'traceback.txt').write_text(traceback.format_exc())
        finally:
            self.finished.set()
            try:
                self.teardown()
            except Exception as exc:
                stages['cleanup'] = 'error_infra'
                extra['cleanup_error'] = f'{type(exc).__name__}: {exc}'
            finally:
                os.sched_setaffinity(0,original_affinity)
        recorded={r['id'] for r in recs}
        if 'runtime' in stages:
            outcome=results.ERROR_INFRA if stages['runtime']=='error_infra' else results.VERIFIER_BUG
            recs.extend(self._unrun(t,outcome,extra['runtime_error']) for t in tests if t['id'] not in recorded)
            recorded={r['id'] for r in recs}
        if stages["deploy"] != "ok":
            recs.extend(self._unrun(t, results.BLOCKED, f"blocked: stage {stages}") for t in tests if t['id'] not in recorded)
        status, status_err = results.load_status(self.sub / "STATUS.yaml",
                                                 self.pkg / "task" / "interfaces" / "status.schema.json")
        summary = results.summarize(task=self.task, variant=self.hidden["variant"], run_id=run_id, stages=stages,
                                    tests=recs, reqs=self.reqs, status=status, status_err=status_err,
                                    depth=int(self.task["depth"]), extra=extra)
        (self.out / "result.json").write_text(json.dumps(summary, indent=2) + "\n")
        (self.out / "tests.json").write_text(json.dumps(recs, indent=2, default=str) + "\n")
        g = summary["gate"]
        log(self.logf, f"success={summary['success']} gate {g['pass']}/{g['total']} pass, {g['fail']} fail, "
                       f"{g['blocked']} blocked; H={summary['H']} FDR={summary['report']['fdr']}")
        return summary

    def host_requirements(self):
        available=set(os.sched_getaffinity(0))
        grader=set(parse_cpus(self.grader_cpus))
        sut=set(self.sut_cpus)
        if sut & grader or not (sut | grader)<=available:
            raise InfraError('SUT/grader CPUs must be disjoint subsets of the available CPU affinity')
        if len(sut)<sum(n['cpus'] for n in self.topology['nodes']):
            raise InfraError('insufficient SUT CPUs for task topology')
        for binary in ('idnode', 'idload', 'idcheck', 'idfs') if self.family=='F1' else ('idnode',):
            if not os.access(self.tools_bin/binary,os.X_OK):
                raise InfraError(f'missing executable {self.tools_bin/binary}; assemble the host runtime first')
        if self.backend=='containers':
            for command in self.host_commands:
                if not shutil.which(command):
                    raise InfraError('missing host command: '+command)
            if self.a.build=='docker' and not subprocess.run([*self.engine, 'image', 'inspect', BUILD_IMAGE],capture_output=True).returncode==0:
                raise InfraError('submission build image is unavailable: '+BUILD_IMAGE)
            from cbtools.runtime.containers import NODE_IMAGE
            images=[NODE_IMAGE]
            if self.family=='F2' and self.hidden['depth']>=5:
                images.append(os.environ.get('CB_SDK_IMAGE','infracraftbench-sdk:local'))
            for image in images:
                if subprocess.run([*self.engine, 'image', 'inspect', image],capture_output=True).returncode:
                    raise InfraError('runtime image is unavailable: '+image)
        if self.family=='F2':
            from cbtools.runtime.simaccel import SIM
            root=Path(os.environ.get('CB_F2_RUNTIME',str(REPO/'build/f2-runtime')))
            required=[SIM/'daemon/bin'/name for name in ('simaccel-daemon','simfabric','simaccel-control')]
            required+=[root/'shared/lib/libsimaccel.so',SIM/'oracle/build/libsimaccel.so']
            for path in required:
                if not path.is_file():
                    raise InfraError(f'missing F2 runtime asset: {path}')
            if len(grader)<len(self.topology['devices'])+2:
                raise InfraError('F2 requires separate device, fabric and verifier CPUs')
            runtime=root/'manifest.json'
            self.runtime_manifest=json.loads(runtime.read_text()) if runtime.exists() else None
            if self.runtime_manifest is None:
                raise InfraError('F2 runtime manifest is missing; run infracraftbench runtime on the grading host')
            for name,want in self.runtime_manifest.get('files',{}).items():
                path=(REPO/name).resolve()
                if not path.is_relative_to(REPO) or not path.is_file() or hashlib.sha256(path.read_bytes()).hexdigest()!=want:
                    raise InfraError('runtime asset differs from its assembled manifest: '+name)
            for name,want in self.runtime_manifest.get('assembled_files',{}).items():
                path=(root/name).resolve()
                if not path.is_relative_to(root.resolve()) or not path.is_file() or hashlib.sha256(path.read_bytes()).hexdigest()!=want:
                    raise InfraError('installed shared asset differs from its manifest: '+name)


def http_status(url: str) -> int:
    import urllib.error
    import urllib.request
    try:
        with urllib.request.urlopen(url, timeout=2) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code
    except (urllib.error.URLError, OSError):
        return 0


def raise_nofile() -> None:
    """Connection tests hold thousands of sockets open in this process; a sudo session in the grading VM
    starts with the 1024-descriptor default (the P1a host had 1048576)."""
    _, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    try:
        resource.setrlimit(resource.RLIMIT_NOFILE, (1 << 20, 1 << 20))
    except (ValueError, OSError):
        resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    raise_nofile()
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--task", required=True)
    ap.add_argument("--submission", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--suites")
    ap.add_argument("--tests")
    ap.add_argument("--quick", action="store_true", help="development mode: fewer seeds, short windows; not a score")
    ap.add_argument("--sut-cpus", default="0-3")
    ap.add_argument("--grader-cpus", default="4-11", help="CPU set reserved for load generators and checkers")
    ap.add_argument("--tools-bin", help="directory with idnode, idload, idcheck, idfs (default shared/build/bin)")
    ap.add_argument("--build", choices=["local", "docker"], default=os.environ.get("CB_BUILD_BACKEND", "local"),
                    help="stage 2 with offline host toolchains (local) or a local Docker image")
    ap.add_argument("--canary", choices=["off", "record", "enforce"], default="record",
                    help="canary micro-benchmarks around statistical tests (spec §11.3 step 7): record the "
                         "drift, or treat > 10%% drift as an infrastructure error (dedicated grading hosts)")
    ap.add_argument("--rss-limit-gib", type=float, help="stop grading when the grader's own RSS passes this "
                    "(default: half the memory, at most 24 GiB)")
    ap.add_argument("--backend", choices=["namespace", "containers"], default="namespace",
                    help="nodes in a user namespace, or containers on an isolated grading host (requires root)")
    a = ap.parse_args(argv)
    out, sub, pkg = Path(a.out).resolve(), Path(a.submission).resolve(), Path(a.task).resolve()
    if any(source.is_relative_to(out) or out.is_relative_to(source) for source in (sub, pkg)):
        ap.error("--out must not overlap the submission or task sources")
    if a.backend == "containers":
        if os.geteuid() != 0:
            ap.error("--backend containers requires root on an isolated grading host")
        if a.build != 'docker' and os.environ.get('CB_PREBUILT') != '1':
            ap.error('--backend containers requires --build docker')
        signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
        # Fixed topology addresses and F1 fault-volume mapper names are host resources.
        BASE.mkdir(parents=True,exist_ok=True)
        with (BASE/'grading.lock').open('a') as lock:
            try:
                fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            except BlockingIOError:
                ap.error('another container grading run holds this host')
            summary = Grader(a).run()
        return 0 if summary["success"] else 1
    if os.environ.get("CB_IN_NS") != "1":
        env = dict(os.environ, CB_IN_NS="1")
        # Keep relative task/submission/output arguments relative to the caller, while making
        # the package importable in the child from either a source checkout or an installed wheel.
        env["PYTHONPATH"] = os.pathsep.join(filter(None, (str(IMPORT_ROOT), env.get("PYTHONPATH"))))
        if a.build == "docker":
            if out.exists() and any(out.iterdir()):
                ap.error('--out must be empty; previous evidence is preserved')
            out.mkdir(parents=True,exist_ok=True)
            res = docker_build(sub, out)
            print(f"stage 2 (docker): exit {res['exit']}, {res['secs']} s", flush=True)
            env["CB_PREBUILT"] = "1"
        cmd = ["unshare", "--user", "--map-root-user", "--net", "--mount", "--fork",
               sys.executable, "-m", "cbtools.grader.run", *argv]
        return run_in_namespace(cmd, env, Path.cwd())
    subprocess.run(["ip", "link", "set", "lo", "up"], check=True)
    # SIGTERM must still tear the deployment down (the finally in Grader.run).
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    summary = Grader(a).run()
    return 0 if summary["success"] else 1


if __name__ == "__main__":
    sys.exit(main())
