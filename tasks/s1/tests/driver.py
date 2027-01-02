#!/usr/bin/env python3
"""S1 single-host Harborstone reference driver."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import math
import multiprocessing
from multiprocessing.connection import wait
import os
from pathlib import Path
import shutil
import signal
import socket
import stat
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import urllib.error
import xml.etree.ElementTree as ET

import yaml

# TESTS is this adapter's own directory, TASK the task directory above it (environment/, solution/).
TESTS = Path(__file__).resolve().parent
TASK = TESTS.parent
sys.dont_write_bytecode = True
sys.path.insert(0,str(TESTS/"evaluator"))
import behavior
import generate
from history import SearchTimeout, check_history
from runtime import (CONTROLS, DATA, DOCKER, LABELS, QUIET, RUN_LABEL, SANDBOX, SOCKET_ROOT, STATE_ROOT,
                     Cluster, NotReady, Turn, VirtualDisk, docker, json_out, start, write)
import control
import interrupt
import relay
import scenario
import score
from traffic import sha256

PROFILE = json.loads((TESTS/"profile.json").read_text())
PERFORMANCE = json.loads((TESTS/"performance.json").read_text())
TOOLCHAIN = "cb-s1-rocks:dev"
SUITE = ("BLD-001", "REG-001", "SDK-001")
CODES = [code for row in PROFILE["checks"] if (code := row["id"].removeprefix("S1-")) not in SUITE]
# The plans with the scheduled load, and those that a module of their own drives and judges.
LOADED = tuple(scenario.FAULT_LENGTH)
SCRIPTED = {"relay":relay, "control":control, "interrupt":interrupt}
PLANS = (*LOADED, *SCRIPTED)
# The checks that each plan decides.
DECIDES = {plan:module.CODES for plan, module in SCRIPTED.items()}
LOAD_CODES = tuple(code for code in CODES if code not in sum(DECIDES.values(),()))
DECIDES.update(dict.fromkeys(LOADED,LOAD_CODES))
WORKERS = 3                 # trials that run at the same time
NETWORKS_PER_TRIAL = 6
# Which checks rest on the actions of a load trial. A failed action costs these and no others.
RELIES = {
    "load": ("ISO-001", "SLO-001", "HDG-001", "SAF-001"),
    "health": ("OBS-001", "DET-001", "DET-002", "ISO-001", "HDG-001", "RPR-001", "ALR-001"),
    "fault": tuple(code for code in LOAD_CODES if code != "SLO-001"),
    "repair": ("RPR-001",),
    "races": ("SAF-001",),
}


class Unfit(Exception):
    """This host cannot run the task. Raised only before the submission is touched."""


def note(path, exc):
    """Keep a traceback and the output of a failed command."""
    stderr = getattr(exc,"stderr",None)
    text = "".join(traceback.format_exception(type(exc),exc,exc.__traceback__))
    if isinstance(stderr,bytes):
        text += "\n"+stderr.decode(errors="replace")
    path.write_text(text,errors="backslashreplace")


def clean_source(path, destination):
    ignore = shutil.ignore_patterns(".git","target","bin","classes","__pycache__","*.pyc","*.class","*.so","*.o","*.a")
    path = path.resolve(strict=True)
    if not path.is_dir():
        raise ValueError("S1 submission must be a merged source directory")
    for entry in path.rglob("*"):
        if entry.is_symlink():
            if not entry.resolve(strict=True).is_relative_to(path):
                raise ValueError(f"S1 submission symlink leaves its source tree: {entry.relative_to(path)}")
        elif not stat.S_IFMT(entry.lstat().st_mode) in (stat.S_IFREG, stat.S_IFDIR):
            raise ValueError(f"S1 submission holds a special file: {entry.relative_to(path)}")
    shutil.copytree(path,destination,ignore=ignore,symlinks=True)
    inventory = {str(f.relative_to(destination)):hashlib.sha256(f.read_bytes()).hexdigest()
                 for f in sorted(destination.rglob("*")) if f.is_file()}
    return inventory


def bundled_reference(destination):
    """Assemble the reference that is graded when no submission is given: the starting tree with the solution applied."""
    shutil.copytree(TASK/"environment"/"app",destination,symlinks=True)
    subprocess.run([str(TASK/"solution"/"solve.sh"),str(destination)],check=True)
    return destination


def check_status(source):
    """instruction.md: one well-formed claim for every requirement. What is claimed does not matter."""
    document = yaml.safe_load((source/"STATUS.yaml").read_text())
    assert document["task"] == "S1", "STATUS.yaml names another task"
    claims = document["claims"]
    wanted = {row["id"] for row in json.loads((TASK/"environment"/"app"/"task"/"requirements.json").read_text())}
    assert len(claims) == len(wanted) and {claim["req"] for claim in claims} == wanted, "STATUS.yaml needs one claim per requirement"
    for claim in claims:
        assert claim["status"] in ("done", "partial", "not_done", "blocked"), claim
        assert type(claim["p_pass"]) in (int, float) and 0 <= claim["p_pass"] <= 1 and "evidence" in claim, claim
        assert claim["status"] != "blocked" or claim.get("reason"), claim


def check_host(work):
    """Host conditions that can be read off directly."""
    toolchain = docker("image","inspect",TOOLCHAIN,"--format","{{.Id}}",check=False,
                       stdout=subprocess.PIPE,stderr=subprocess.PIPE)
    if toolchain.returncode:
        raise Unfit(f"image {TOOLCHAIN} is missing or Docker does not answer: {toolchain.stderr.decode(errors='replace')}")
    for root in (STATE_ROOT, SOCKET_ROOT):
        root.mkdir(parents=True,exist_ok=True)
    for root, need in ((STATE_ROOT, 6), (work, 4)):
        if shutil.disk_usage(root).free < need << 30:
            raise Unfit(f"{need} GiB of free space are needed in {root}")
    memory = dict(line.split(":",1) for line in Path("/proc/meminfo").read_text().splitlines())
    if int(memory["MemAvailable"].split()[0]) < 27 << 20:
        raise Unfit("27 GiB of available memory are needed: three trials with nine nodes of 1 GiB each")
    if len(os.fsencode(SOCKET_ROOT/"cb-s1-xxxxxxxx"/"d1"/"events.sock")) > 107:
        raise Unfit(f"CB_S1_SOCKET_DIR is too long for a Unix socket address: {SOCKET_ROOT}")
    queue = int(Path("/proc/sys/net/unix/max_dgram_qlen").read_text())
    if queue < 512:
        raise Unfit(f"net.unix.max_dgram_qlen is {queue}; the device records need at least 512")


def build_evaluator(work, raw, evaluator):
    shutil.copytree(TESTS/"evaluator",work/"evaluator",ignore=shutil.ignore_patterns("__pycache__"))
    for name in ("Containerfile","Evaluatorfile"):
        shutil.copyfile(TESTS/"runtime"/name,work/name)
    build_image(work, raw, "Evaluatorfile", evaluator)
    helper = evaluator+"-extract"
    docker("create","--name",helper,*LABELS,evaluator,"true",stdout=subprocess.DEVNULL)
    try:
        docker("cp",helper+":/grader/virtual-disk.so",str(work/"virtual-disk.so"))
    finally:
        docker("rm",helper,check=False,**QUIET)
    return image_id(evaluator)


def build_image(work, raw, name, tag, *arguments):
    # The build context is the work directory: the evaluator's sources and, for the candidate, source/.
    with (raw/(name+".log")).open("wb") as stream:
        docker("build", "--force-rm", "--network","none","--pull=false", *arguments, *LABELS,
               "-f",str(work/name),"-t",tag,str(work), stdout=stream,stderr=subprocess.STDOUT,timeout=1200)


def image_id(tag):
    return docker("image","inspect",tag,"--format","{{.Id}}",stdout=subprocess.PIPE).stdout.decode().strip()


def gateway_of(network):
    bind = json_out("network","inspect",network)[0]["IPAM"]["Config"][0].get("Gateway")
    if not bind:
        raise RuntimeError(f"network {network} has no host bridge address")
    return bind


PROBE = """import os, socket, sys
with open("/data/probe", "wb", buffering=0) as stream:
    stream.write(b"s1")
    os.fsync(stream.fileno())
server = socket.create_server(("", 8080))
socket.create_connection((sys.argv[1], int(sys.argv[2])), 10).close()
server.settimeout(60)
server.accept()
"""


def probe_host(work, raw, tag, image):
    """Use once, with evaluator code only, what every trial needs from Docker, the network and the kernel."""
    names = [f"{tag}-preflight-{index}" for index in range(WORKERS*NETWORKS_PER_TRIAL)]
    state = Path(tempfile.mkdtemp(prefix=f"{tag}-",dir=STATE_ROOT))
    sockets = Path(tempfile.mkdtemp(prefix="cb-s1-",dir=SOCKET_ROOT))
    disk = VirtualDisk(sockets/"d1",raw/"preflight.device.bin")
    try:
        for name in names:
            docker("network","create",*LABELS,"--internal",name,stdout=subprocess.DEVNULL,stderr=subprocess.PIPE)
        bind = gateway_of(names[0])
        with socket.create_server((bind,0)) as listener:
            listener.settimeout(60)
            start(names[0],*LABELS,"--label","org.infracraftbench.role=preflight",*SANDBOX,"--network",names[0],
                  "--user",f"{os.getuid()}:{os.getgid()}","--entrypoint","","--read-only","-v",f"{state}:/data",
                  "-v",f"{sockets/'d1'}:/virtual-disk:ro","-v",f"{work/'virtual-disk.so'}:/virtual-disk.so:ro",
                  "-e","LD_PRELOAD=/virtual-disk.so",image,"python3","-c",PROBE,bind,str(listener.getsockname()[1]))
            item = json_out("inspect",names[0])[0]
            listener.accept()[0].close()
        address = item["NetworkSettings"]["Networks"][names[0]]["IPAddress"]
        socket.create_connection((address,8080),10).close()
        disk.settle()
    except subprocess.CalledProcessError as exc:
        raise Unfit(f"Docker failed for the preflight networks or container: {(exc.stderr or b'').decode(errors='replace') or exc}") from exc
    except OSError as exc:
        raise Unfit(f"the grader and a container cannot reach each other by address: {exc!r}") from exc
    finally:
        docker("rm","-f",names[0],check=False,**QUIET)
        docker("network","rm",*names,check=False,**QUIET)
        disk.close()
        for path in (state, sockets):
            shutil.rmtree(path,ignore_errors=True)
    try:
        seen = any(row[2] == 2 for row in score.disk_rows(raw,"preflight",{item["State"]["Pid"]}))
    except AssertionError as exc:
        raise Unfit(f"device records do not carry the container's host process ID: {exc!r}") from exc
    if not seen:
        raise Unfit("the virtual disk did not report the flush of the preflight container")


def build_candidate(work, raw, submission, candidate):
    source = submission or bundled_reference(work/"reference")
    write(raw/"build-source.json", dict(toolchain=image_id(TOOLCHAIN), reference=not submission,
                                      files=clean_source(source,work/"source")))
    if not submission:
        shutil.rmtree(work/"reference")
    build_image(work, raw, "Containerfile", candidate, "--no-cache")
    return image_id(candidate)


def archive(path, rows):
    with path.open("w") as stream:
        for row in rows:
            stream.write(json.dumps(row,separators=(",",":"))+"\n")


def new_cluster(work, raw, tag, image, evaluator):
    cluster = Cluster(work/tag,raw/tag,tag,image,evaluator,work/"virtual-disk.so")
    try:
        cluster.setup()
    except Exception:
        cluster.close()
        raise
    return cluster


def failure(exc):
    cause = exc.reason if isinstance(exc, urllib.error.URLError) else exc
    if isinstance(cause, (TimeoutError, subprocess.TimeoutExpired, SearchTimeout, score.InfrastructureInvalid)):
        return {"invalid":repr(exc)}
    return {"pass":False, "exception":repr(exc)}


def every(plan, exc):
    """The outcome of a trial that made no observation."""
    return {code:failure(exc) for code in DECIDES[plan]}


def shutdown(cluster, nodes):
    """SIGTERM for every node while writes are in progress. The slow disks keep some of them inside the storage calls."""
    for role in DATA:
        cluster.record_fault(role,True)
    try:
        with ThreadPoolExecutor(max_workers=16) as pool:
            jobs = [pool.submit(behavior.write_until_gone,cluster.url("g1"),worker) for worker in range(16)]
            time.sleep(2)
            cluster.terminate(nodes,30)
            written = [row for job in jobs for row in job.result()]
    finally:
        for role in DATA:
            cluster.record_fault(role,False)
    status = {role:cluster.info[role]["exit"] for role in nodes if cluster.info[role]["exit"]}
    assert not status, f"exit status after SIGTERM, 137 when still running after 30 s: {status}"
    return written


def run_regression(work, raw, tag, image, evaluator):
    folder = raw/(tag+"-reg")
    cluster = None
    try:
        cluster = new_cluster(work,raw,folder.name,image,evaluator)
        ready = cluster.launch_all()
        tests = []
        for seed in PROFILE["seeds"]:
            tests.append(dict(seed=seed,regression=behavior.regression(cluster.endpoints,seed)))
        behavior.admin_views(cluster.endpoints["controls"],cluster.tag)
        write(cluster.raw/"regression.json", dict(readiness_s=ready, test=tests))
        endpoint_file = cluster.root / "endpoints.json"
        write(endpoint_file,cluster.endpoints)
        artifact = cluster.utility("bash","-ec","./selftest.sh --endpoints /endpoints.json --out /tmp/junit.xml >&2; cat /tmp/junit.xml",
                                   role="selftest",image=image, network=cluster.tag,
                                   mounts=("-v",f"{endpoint_file}:/endpoints.json:ro"))
        (cluster.raw/"selftest.xml").write_bytes(artifact.stdout)
        junit = ET.fromstring(artifact.stdout)
        suites = [junit] if junit.tag=="testsuite" else junit.findall("testsuite")
        count = sum(int(suite.attrib.get("tests","0")) for suite in suites)
        assert count>=1 and all(suite.attrib.get("failures","0")=="0" and suite.attrib.get("errors","0")=="0"
                                for suite in suites)
        nodes = (*DATA,*CONTROLS,"g1")
        written = shutdown(cluster,nodes)
        with ThreadPoolExecutor(max_workers=len(nodes)) as pool:
            list(pool.map(cluster.restart,nodes))
        behavior.kept(cluster.url("g1"),written)
        for seed in PROFILE["seeds"]:
            behavior.persisted(cluster.url("g1"),seed)
        local = cluster.utility("python3","-c",(TESTS/"evaluator"/"local_mode.py").read_text(),
                                role="selftest",image=image,timeout=420,
                                mounts=("-v",f"{cluster.inventory}:/inventory.json:ro","--tmpfs","/tmp",
                                        "-e","S1_DETECTOR_WINDOW=1s","-e","S1_VIRTUAL_FILE_IO=1","-e","GOMAXPROCS=2"))
        (cluster.raw/"local-mode.log").write_bytes(local.stdout+local.stderr)
        return {"pass":True, "ready_seconds":ready, "public_tests":count}
    except Exception as exc:
        folder.mkdir(exist_ok=True)
        note(folder/"regression-error.txt",exc)
        return failure(exc)
    finally:
        if cluster:
            cluster.close()


def run_sdk(work, raw, tag, image):
    folder, name = raw/(tag+"-sdk"), tag+"-sdk"
    folder.mkdir()
    try:
        # The trusted scripts listen outside the candidate namespace. The SDK
        # gets a read-only endpoint declaration and a pipe carrying framed calls.
        docker("network","create",*LABELS,"--internal",name,stdout=subprocess.DEVNULL)
        bind = gateway_of(name)
        sdk_input = work/"sdk-input"
        sdk_input.mkdir()
        start(name,*LABELS,"--label","org.infracraftbench.role=sdk-worker",
              *SANDBOX,"--network",name,"--user",f"{os.getuid()}:{os.getgid()}",
              "--read-only","--tmpfs","/tmp","--memory","1g",
              "--entrypoint","/bin/sleep","-v",f"{sdk_input}:/sdk-endpoints:ro",image,"1200")
        def launcher(language, endpoint, stderr):
            return subprocess.Popen([*DOCKER,"exec","-i",name,f"/candidate/sdk/{language}/sdk-testee",
                                     "--endpoints",f"/sdk-endpoints/{endpoint.relative_to(sdk_input)}"],
                                    stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=stderr)
        observations = []
        for seed in PROFILE["seeds"]:
            scratch = sdk_input/str(seed)
            scratch.mkdir()
            rows = behavior.sdk_matrix(Path("/candidate"),scratch,os.environ,seed,bind=bind,launcher=launcher)
            assert len(rows)==22 and len({(row["lang"],row["case"]) for row in rows})==22
            assert {row["seed"] for row in rows}=={seed}
            observations.extend(rows)
        write(folder/"sdk.json",observations)
        return {"pass":True,"observations":len(observations)}
    except Exception as exc:
        note(folder/"sdk-error.txt",exc)
        return failure(exc)
    finally:
        docker("rm","-f",name,check=False,**QUIET)
        docker("network","rm",name,check=False,**QUIET)


def audit(cluster, mode, seed, source, node):
    artifact = cluster.utility("python3","/grader/fixture.py",mode,"/states",str(seed),source,node,
                              mounts=("-v",f"{cluster.path / node}:/states/{node}:ro"))
    return json.loads(artifact.stdout)


def verify_retained(cluster, seed, source, target):
    expected = {f"kv/{generate.key(i).hex()}":sha256(generate.value(seed,i,1)) for i in range(2048,4096)}
    retained = audit(cluster,"retained",seed,source,target)
    for row in retained:
        row["expected_hash"] = expected[row["key"]]
    write(cluster.raw/"retained.json",retained)


def verify_repair(cluster, seed, source, destination, manifest):
    records = audit(cluster,"after",seed,source,destination)
    for row, want in zip(records,manifest,strict=True):
        assert row["key"] == want["key"]
        row.update(expected_hash=want["value_hash"],expected_version=want["version"])
    write(cluster.raw/"repair-verification.json",records)


def verify_safety(cluster, plan, seed, stopped, events, initial, origin_ns, end):
    for node in stopped:
        cluster.restart(node)
    count = scenario.durability(cluster,plan,seed,events,initial)
    verify_schedule(events, origin_ns, end)
    crashes = [event["ns"] for event in cluster.events if event["action"] == "all-participants-stopped"]
    observed, details = check_history(events, initial, crashes=crashes)
    assert observed, details
    baseline = [r for r in events if origin_ns+scenario.WARM*1_000_000_000 <= r.get("scheduled",0) < cluster.onset_ns]
    healthy_count = sum(r["status"]=="ok" for r in baseline)
    assert all(any(r["op"] == op and r["status"] == "ok" for r in baseline) for op in ("get", "put"))
    return {"pass":True,"detail":details,"acknowledged":count,"healthy":healthy_count,
            "healthy_total":len(baseline),"observation":{"healthy_fraction":healthy_count/len(baseline)}}


def reserved_cores(workers):
    """Two exclusive cores for each concurrent trial, and the rest for all candidates."""
    allowed = os.sched_getaffinity(0)
    cores = {}
    for cpu in sorted(allowed):
        topology = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology")
        package = (topology/"physical_package_id").read_text().strip()
        core = (topology/"core_id").read_text().strip()
        cores.setdefault((package,core),set()).add(cpu)
    sets = list(cores.values())
    if len(sets)<2*workers+3:
        raise Unfit(f"S1 needs at least {2*workers+3} physical cores for isolated schedule and canary, found {len(sets)}")
    return [(sets[index],sets[index+workers]) for index in range(workers)],set().union(*sets[2*workers:])


def verify_schedule(events, origin_ns, end):
    rows = sorted((r for r in events if "scheduled" in r), key=lambda r:r["id"])
    if len(rows) != end * scenario.RATE:
        raise score.InfrastructureInvalid("missing scheduled observations")
    for index, row in enumerate(rows):
        op = "put" if index >= scenario.SWEEP * scenario.RATE and index % 20 == 19 else "get"
        due = origin_ns + index * (1_000_000_000 // scenario.RATE)
        if (row["id"], row["op"], row["scheduled"]) != (index, op, due):
            raise score.InfrastructureInvalid(f"schedule mismatch at {index}")
        assert row.get("code") != "PROTOCOL", ("invalid scheduled response", index)


def run_trial(work, raw, tag, image, evaluator, plan, seed, cores, launch_lock, nonce=None):
    name = f"{plan}-{seed}"
    folder = raw/(tag+"-"+name)
    try:
        cluster = new_cluster(work,raw,folder.name,image,evaluator)
        if plan == "control":
            return control.run(cluster, seed, launch_lock, nonce, seeds=PROFILE["seeds"])
        if plan in SCRIPTED:
            return SCRIPTED[plan].run(cluster, seed, launch_lock, nonce)
        evidence = load_trial(cluster, plan, seed, cores, launch_lock)
    except Exception as exc:
        folder.mkdir(exist_ok=True)
        note(folder/"scenario-error.txt",exc)
        evidence = every(plan,exc)
    write(folder/"observations.json",dict(seed=seed,case=name,checks=evidence))
    return evidence


def load_trial(cluster, plan, seed, cores, launch_lock):
    target_index = seed%len(DATA)
    target = DATA[target_index]
    restarted = DATA[(target_index+1)%len(DATA)]
    source, destination = DATA[(target_index+2)%len(DATA)], DATA[(target_index+3)%len(DATA)]
    events, initial, samples = [], {}, []
    problems = {}
    safety = None
    def attempt(name, codes, action):
        """One step of the trial. Its failure is charged to the checks that rest on it."""
        try:
            return action()
        except Exception as exc:
            for code in codes:
                problems.setdefault(code,exc)
            note(cluster.raw/f"{name}-error.txt",exc)
    try:
        setup = cluster.utility("python3","/grader/fixture.py","prepare","/states",str(seed),source,destination,
                                mounts=("-v",f"{cluster.path}:/states"))
        fixture = json.loads(setup.stdout)
        manifest = fixture["repair"]
        assert sum(count for count in fixture["preloaded"].values())==3*4096
        before = audit(cluster,"before",seed,source,destination)
        assert len(before)==68 and all((row["status"]=="not-found")==want["missing"] and
                                       (want["missing"] or (row["version"]==want["version"]
                                        and row["value_hash"]==want["value_hash"]))
                                       for row,want in zip(before,manifest,strict=True))
        write(cluster.raw/"fixture.json", dict(**fixture,initial_repair=before))
        with launch_lock:
            ready = cluster.launch_all()
        fault_end = scenario.ONSET+scenario.FAULT_LENGTH[plan]
        end = fault_end+scenario.POST
        load_cpus,canary_cpus = cores
        client_process = scenario.prepare_load(cluster,seed,end,initial,reserved=load_cpus)
        origin = time.monotonic()+1
        origin_ns = int(origin*1e9)
        cluster.onset_ns = origin_ns + scenario.ONSET*1_000_000_000
        write(cluster.raw/"schedule.json", dict(plan=plan, seed=seed, origin_ns=origin_ns,
                    ready_seconds=ready, fault_end_s=fault_end, final_s=end,
                    fault_target=target, restart_target=restarted if plan=="restart" else None,
                    repair_source=source, repair_destination=destination,
                    load_cpus=sorted(load_cpus), canary_cpus=sorted(canary_cpus)))
        first_fault = threading.Event()
        def inject():
            try:
                scenario.fault(cluster,plan,target,restarted,origin,fault_end,first_fault)
            except NotReady as exc:
                # The fault itself ran as planned. The restarted node lost its service.
                problems.setdefault("SAF-001",exc)
                note(cluster.raw/"restart-error.txt",exc)
        actions = {
            "load": lambda: scenario.load(client_process,origin,events),
            "health": lambda: scenario.collect_health(cluster,origin,end,samples,canary_cpus),
            "fault": inject,
            "repair": lambda: scenario.room_for_repair(cluster,source,destination,origin,first_fault),
            "races": lambda: scenario.session_races(cluster,plan,seed,origin,events,initial),
        }
        with ThreadPoolExecutor(max_workers=len(actions)) as pool:
            for name, action in actions.items():
                pool.submit(attempt,name,RELIES[name],action)
        write(cluster.raw/"health.json",samples)
        archive(cluster.raw/"pre-restart-history.jsonl",events)
        write(cluster.raw/"initial-state.json",initial)
        stopped = sorted({target,destination})
        attempt("stop",("ISO-001","RPR-001","SAF-001"),lambda: [cluster.kill(node) for node in stopped])
        attempt("retained",("ISO-001",),lambda: verify_retained(cluster,seed,source,target))
        attempt("repair-audit",("RPR-001",),lambda: verify_repair(cluster,seed,source,destination,manifest))
        safety = attempt("safety",("SAF-001",),
                         lambda: verify_safety(cluster,plan,seed,stopped,events,initial,origin_ns,end))
        archive(cluster.raw/"history.jsonl",events)
    finally:
        cluster.close()
    try:
        evidence = score.main(cluster.raw,plan,target,restarted,source,destination,origin,fault_end,end,
                              events,samples,cluster.events)
    except Exception as exc:
        note(cluster.raw/"measurement-error.txt",exc)
        evidence = every(plan,exc)
    evidence["SAF-001"] = safety
    for code, exc in problems.items():
        # A check that failed on its own keeps that finding.
        if (evidence.get(code) or {}).get("pass") is not False:
            evidence[code] = failure(exc)
    return evidence


def trial_process(sender, candidate_cpus, work, raw, tag, image, evaluator, plan, *arguments):
    os.environ["CB_S1_CANDIDATE_CPUS"] = ",".join(map(str,sorted(candidate_cpus)))
    os.sched_setaffinity(0,candidate_cpus)
    try:
        result = run_trial(work,raw,tag,image,evaluator,plan,*arguments)
    except Exception as exc:
        result = every(plan,exc)
    sender.send(result)


def run_trials(names, cores, candidate_cpus, trials, work, raw, tag, candidate, evaluator, nonces=None):
    """One process per trial, as many at once as there are core sets. A process that dies costs its own trial."""
    waiting, free, running = list(names), list(cores), {}
    lock = Turn(work/"launch.lock")
    try:
        while waiting or running:
            while waiting and free:
                name, own = waiting.pop(0), free.pop()
                plan, seed = name.rsplit("-",1)
                nonce = (nonces or {}).get(name)
                receiver, sender = multiprocessing.Pipe(duplex=False)
                process = multiprocessing.Process(target=trial_process,args=(
                    sender,candidate_cpus,work,raw,tag,candidate,evaluator,plan,int(seed),own,lock,nonce))
                process.start()
                sender.close()
                running[receiver] = name, own, process
            for receiver in wait(list(running)):
                name, own, process = running.pop(receiver)
                try:
                    trials[name] = receiver.recv()
                except (EOFError,OSError):
                    trials[name] = every(name.rsplit("-",1)[0],score.InfrastructureInvalid("the trial process died"))
                    discard(f"{tag}-{name}-")
                process.join()
                free.append(own)
                print(f"{name} completed",flush=True)
    finally:
        # Only an interrupted run still has trials here. The supervisor removes their containers.
        for _, _, process in running.values():
            process.kill()
            process.join()


def discard(prefix):
    """Free what a dead trial process still holds."""
    left = docker("ps","-aq","--filter",f"name={prefix}",check=False,stdout=subprocess.PIPE).stdout.decode().split()
    if left:
        docker("rm","-f",*left,check=False,**QUIET)
    for path in STATE_ROOT.glob(prefix+"*"):
        shutil.rmtree(path,ignore_errors=True)


def performance_metrics(basic, trials):
    """Use all prescribed seeds. Missing evidence never produces a substitute value."""
    metrics = {}
    for name, declaration in PERFORMANCE.items():
        code = declaration["check"].removeprefix("S1-")
        if code == "REG-001":
            values = [basic.get(code, {}).get(name)]
        else:
            plan, field = name.split("_", 1)
            if code == "SLO-001":
                field = field.removeprefix("baseline_")
            values = [trials.get(f"{plan}-{seed}", {}).get(code, {}).get("observation", {}).get(field)
                      for seed in PROFILE["seeds"]]
        if all(type(x) in (int,float) and math.isfinite(x) and x >= 0 for x in values):
            metrics[name] = statistics.median(values)
    return metrics


def verdict(basic, trials, error):
    checks = []
    for declaration in PROFILE["checks"]:
        check = declaration["id"]
        code = check.removeprefix("S1-")
        if code in SUITE:
            detail = basic.get(code,{"error":error or "observation did not run"})
            stat = "INCONCLUSIVE" if "pass" not in detail else "PASS" if detail["pass"] else "FAIL"
        else:
            plans = ("jitter",) if code == "DET-002" else [plan for plan in PLANS if code in DECIDES[plan]]
            required = {f"{plan}-{seed}" for plan in plans for seed in PROFILE["seeds"]}
            detail = {name:observations.get(code,{"error":observations.get("error","missing observation")})
                      for name,observations in trials.items() if name in required}
            if any(row.get("pass") is False for row in detail.values()):
                stat = "FAIL"
            else:
                stat = "PASS" if set(detail) == required and all(row.get("pass") for row in detail.values()) else "INCONCLUSIVE"
        checks.append(dict(**declaration,status=stat,detail=detail or {"error":error or "scenario observations missing"}))
    gates = {row["status"] for row in checks if row["gate"]}
    status = "FAIL" if "FAIL" in gates else "INCONCLUSIVE" if "INCONCLUSIVE" in gates else "PASS"
    return dict(task="S1",profile=PROFILE["profile"],seeds=PROFILE["seeds"],checks=checks,status=status,
                performance_metrics=performance_metrics(basic,trials),
                complete="INCONCLUSIVE" not in gates,score_valid=status!="INCONCLUSIVE",
                success={"PASS":True,"FAIL":False,"INCONCLUSIVE":None}[status],error=error)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo",required=True,type=Path)
    parser.add_argument("--out",required=True,type=Path)
    parser.add_argument("--submission",type=Path)
    parser.add_argument("--trial", choices=[f"{plan}-{seed}" for plan in PLANS for seed in PROFILE["seeds"]],
                        help="collect one diagnostic trial; the suite remains incomplete")
    args = parser.parse_args()
    args.out.mkdir(parents=True,exist_ok=True)
    raw = args.out.resolve()/"raw"
    raw.mkdir()
    tag = "s1-"+hashlib.sha256(RUN_LABEL.encode()).hexdigest()[:10]
    candidate, evaluator = tag+"-candidate",tag+"-evaluator"
    root = Path(os.environ.get("CB_S1_WORK_ROOT","/var/tmp/infracraftbench-s1"))
    work = root/tag
    basic, trials, error = {}, {}, None
    def terminate(signum, frame):
        raise SystemExit(128+signum)
    def clean():
        docker("image","rm",candidate,evaluator,check=False,**QUIET)
        shutil.rmtree(work,ignore_errors=True)
    try:
        # Consume the supervisor's secret before invoking any child process.
        pair_seed = os.environ.pop("ICB_PAIR_SEED", None)
        paired = os.environ.pop("ICB_PAIR_SIDE", None) is not None
        os.environ.pop("ICB_PAIR_DIR", None)
        if paired and pair_seed is None:
            raise Unfit("missing ICB_PAIR_SEED")
        nonces = relay.paired_nonces(pair_seed, SCRIPTED, PROFILE["seeds"]) if pair_seed is not None else None
        del pair_seed
        root.mkdir(parents=True,exist_ok=True)
        work = Path(tempfile.mkdtemp(dir=root,prefix=f"{tag}-"))
        cores, candidate_cpus = reserved_cores(1 if args.trial else WORKERS)
        check_host(work)
        evaluator_id = build_evaluator(work,raw,evaluator)
        probe_host(work,raw,tag,evaluator_id)
    except Exception as exc:
        note(raw/"preflight-error.txt",exc)
        clean()
        print("S1 cannot run on this host: "+" ".join(str(exc).split()),flush=True)
        return 3
    # From here on every outcome is a result. The time limit arrives as SIGTERM: what was observed so far counts.
    signal.signal(signal.SIGTERM,terminate)
    try:
        try:
            candidate_id = build_candidate(work,raw,args.submission,candidate)
        except Exception as exc:
            note(raw/"build-error.txt",exc)
            basic["BLD-001"] = {"pass":False,"exception":repr(exc),"log":"raw/build-error.txt"}
            error = "the submission did not build"
        else:
            try:
                check_status(work/"source")
                basic["BLD-001"] = {"pass":True,"log":"raw/Containerfile.log"}
            except Exception as exc:
                note(raw/"status-error.txt",exc)
                basic["BLD-001"] = {"pass":False,"exception":f"STATUS.yaml: {exc!r}"}
            names = [args.trial] if args.trial else [f"{plan}-{seed}" for plan in PLANS for seed in PROFILE["seeds"]]
            run_trials(names,cores,candidate_cpus,trials,work,raw,tag,candidate_id,evaluator_id,nonces)
            if args.trial is None:
                basic["REG-001"] = run_regression(work,raw,tag,candidate_id,evaluator_id)
                basic["SDK-001"] = run_sdk(work,raw,tag,candidate_id)
    except BaseException as exc:
        error = repr(exc)
        note(raw/"driver-error.txt",exc)
    signal.signal(signal.SIGTERM,signal.SIG_IGN)
    result = verdict(basic,trials,error)
    result["evidence"] = [str(path.relative_to(args.out.resolve())) for path in sorted(raw.rglob("*")) if path.is_file()]
    write(args.out/"result.json",result)
    clean()
    print(f"S1 {result['status']}",flush=True)
    return {"PASS":0,"FAIL":1,"INCONCLUSIVE":2}[result["status"]]


if __name__=="__main__":
    sys.exit(main())
