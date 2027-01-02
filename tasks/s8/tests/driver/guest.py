"""Private serial supervisor for one disposable S8 guest."""

import json
import os
from pathlib import Path
import signal
import socket
import struct
import sys
import subprocess
import time
import threading


GUEST_UID = 23005
KV_UID = 23006
PROCESSES = {}
TESTEES = {}
PAUSES = {}
CLOCK_PORT = 29548
GO_PROBE = None
ROOT = Path("/s8/submission")
LOGS = Path("/run/logs")


def shell(*argv):
    subprocess.run(argv, check=True)


def options():
    values = {"s8role": os.environ["S8_ROLE"], "s8addr": os.environ["S8_ADDR"]}
    if os.environ["S8_PEER"]:
        values["s8peer"] = os.environ["S8_PEER"]
    return values


def prepare():
    global GO_PROBE
    params = options()
    if params.get("s8role") != "client":
        os.chown("/data", GUEST_UID, GUEST_UID)
        if os.environ.get("S8_POWER_ENABLED"):
            os.chown("/s8/snapshots", GUEST_UID, GUEST_UID)
    log_path = Path("/s8/control") / os.environ["S8_BOOT_LOGS"]
    log_path.mkdir(mode=0o700)
    LOGS.symlink_to(log_path, target_is_directory=True)
    Path("/run/wall-offset").write_text("0")
    if os.environ.get("S8_CLOCK_ENABLED") and os.environ["S8_NODE"] in ("m2", "o1"):
        GO_PROBE = subprocess.Popen(["/s8/wall-probe"], env=environment(),
                                     stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                     user=GUEST_UID, group=GUEST_UID, extra_groups=[])
        go_clock()
    if "s8peer" in params:
        peer = params["s8peer"]
        shell("ip", "addr", "add", peer + "/32", "dev", "eth0")
        shell("ip", "route", "add", "192.0.2.0/24", "dev", "eth0", "src", peer, "table", "92")
        shell("ip", "rule", "add", "priority", "92", "uidrange", f"{KV_UID}-{KV_UID}", "table", "92")
    if params.get("s8role") == "client":
        runner = threading.Thread(target=clock_sample, args=(params["s8addr"].split("/")[0],), daemon=True)
        runner.start()


def clock_sample(address):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as clock:
        clock.bind((address, CLOCK_PORT))
        while True:
            payload, receiver = clock.recvfrom(8)
            observed = time.monotonic_ns()
            if len(payload) == 8:
                clock.sendto(payload + struct.pack(">Q", observed), receiver)


def environment():
    env = {"HOME": "/tmp", "PATH": "/usr/sbin:/usr/bin:/sbin:/bin",
           "LATTICE_LIB": str(ROOT / "lib/liblattice.so"), "PYTHONDONTWRITEBYTECODE": "1"}
    if os.environ.get("S8_CLOCK_ENABLED"):
        env.update(LD_PRELOAD="/s8/clock.so", S8_VIRTUAL_WALL="1")
    if os.environ.get("S8_POWER_ENABLED") and options()["s8role"] == "sut":
        env.update(LD_PRELOAD="/s8/durable.so")
    return env


def wall_offset():
    return int(Path("/run/wall-offset").read_text())


def wall_time():
    return time.time_ns() + wall_offset()


def go_clock():
    GO_PROBE.stdin.write(b"sample\n")
    GO_PROBE.stdin.flush()
    return int(GO_PROBE.stdout.readline())


def python_clock():
    return int(subprocess.check_output([sys.executable, "-c", "import time; print(time.time_ns())"],
                                       env=environment(), user=GUEST_UID, group=GUEST_UID, extra_groups=[]))


def dispatch(request):
    action = request["action"]
    if action == "clock":
        return {"realtime_ns": wall_time(), "monotonic_ns": time.monotonic_ns()}
    if action == "wall_probe":
        answer = {}
        for runtime, sample in (("go", go_clock), ("python", python_clock)):
            before = time.time_ns()
            measured = sample()
            after = time.time_ns()
            answer[runtime] = {
                "offset_ns": int(measured) - (before + after) // 2,
                "interval_ns": after - before,
            }
        return answer
    if action == "adjust_clock":
        now = wall_time()
        target = Path("/run/wall-offset.next")
        target.write_text(str(wall_offset() + request["offset_ns"]))
        target.replace("/run/wall-offset")
        return {"before_ns": now, "after_ns": wall_time()}
    if action == "peer_rule":
        if "s8peer" not in options():
            raise ValueError("the VM has no dedicated peer routing table")
        direction, address, port = request["direction"], request["address"], request["port"]
        if direction not in ("sport", "dport") or not 18000 <= port <= 18003:
            raise ValueError("rule must identify a shard peer flow")
        mode = "add" if request["enabled"] else "del"
        shell("ip", "rule", mode, "priority", "60", "uidrange", f"{KV_UID}-{KV_UID}",
              "to", address + "/32", "ipproto", "tcp", direction, str(port), "type", "blackhole")
        return {"rules": subprocess.check_output(["ip", "rule", "show"], text=True)}
    if action == "peer_probe":
        address, port = request["address"], request["port"]
        uid = KV_UID if request["peer"] else GUEST_UID
        probe = subprocess.run([sys.executable, "-c",
                                "import socket,sys; socket.create_connection((sys.argv[1],int(sys.argv[2])), 0.75).close()",
                                address, str(port)], user=uid, group=uid, extra_groups=[], capture_output=True, text=True)
        return {"exit": probe.returncode, "error": probe.stderr}
    if action == "inventory":
        destination = Path("/run/inventory.json")
        destination.write_text(json.dumps(request["inventory"]))
        return {}
    if action == "sync":
        os.sync()
        return {}
    ident = request["process"]
    if not ident or not all(c.isascii() and (c.isalnum() or c in "_-") for c in ident):
        raise ValueError(f"invalid process id {ident!r}")
    if action == "detach_volume":
        if options().get("s8role") != "client" and any(proc.poll() is None for proc in PROCESSES.values()):
            raise ValueError("the submitted service still has a live process")
        # The evaluator reads the owned data directory only after the container stops.
        return {}
    if action == "perf_start":
        if options().get("s8role") != "client":
            raise ValueError("the VM is not an evaluator client")
        settings = Path("/run/perf-settings.json")
        settings.write_text(json.dumps(request["settings"]))
        settings.chmod(0o600)
        with (LOGS / "perf-runner.log").open("ab") as log:
            proc = subprocess.Popen([sys.executable, "-B", "/s8/evaluator/perf_worker.py", str(settings)],
                                    stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        PROCESSES[ident] = proc
        return {"pid": proc.pid}
    if action == "perf_status":
        return {"exit": PROCESSES[ident].poll(), "ready": Path("/run/perf-ready").exists()}
    if action == "testee":
        if options().get("s8role") != "client":
            raise ValueError("the VM is not an evaluator client")
        sys.path.insert(0, "/s8/evaluator")
        from ltp import Testee
        binary = "./tools/testee-py" if request["kind"] == "py" else "./bin/lattice-ctestee"
        argv = ["setpriv", f"--reuid={GUEST_UID}", f"--regid={GUEST_UID}", "--clear-groups", "--no-new-privs",
                binary, "--spec", request["spec"]]
        testee = Testee(argv, ROOT, environment(), ident, LOGS / f"{ident}.log")
        TESTEES[ident] = testee
        PROCESSES[ident] = testee.proc
        return {"pid": testee.proc.pid}
    if action == "testee_close":
        TESTEES.pop(ident).close()
        PROCESSES.pop(ident, None)
        return {}
    if action == "call":
        reply = TESTEES[ident].call(request["op"], *request["args"], timeout=request.get("timeout", 16))
        return {"outcome": reply.outcome, "values": reply.values, "errno": reply.errname,
                "invoke": reply.invoke, "return": reply.ret, "lost": reply.lost}
    if action == "start":
        if ident in PROCESSES and PROCESSES[ident].poll() is None:
            raise ValueError(f"process {ident} already runs")
        uid = GUEST_UID
        if ident.startswith("kv-") and "s8peer" in options():
            directory = Path("/data") / ident
            directory.mkdir(exist_ok=True)
            os.chown(directory, KV_UID, KV_UID)
            uid = KV_UID
        with (LOGS / f"{ident}.log").open("ab") as log:
            proc = subprocess.Popen(request["argv"], cwd=ROOT, env=environment(), stdin=subprocess.DEVNULL,
                                    stdout=log, stderr=subprocess.STDOUT, start_new_session=True,
                                    user=uid, group=uid, extra_groups=[])
        PROCESSES[ident] = proc
        return {"pid": proc.pid}
    proc = PROCESSES[ident]
    if action == "pause":
        duration = float(request["duration"])
        if not 0 < duration <= 60:
            raise ValueError(f"invalid pause duration {duration!r}")
        os.killpg(proc.pid, signal.SIGSTOP)
        start = time.monotonic_ns()
        event = {"start_ns": start, "end_ns": None}
        PAUSES[ident] = event

        def resume():
            time.sleep(max(0, duration - (time.monotonic_ns() - start) / 1e9))
            os.killpg(proc.pid, signal.SIGCONT)
            event["end_ns"] = time.monotonic_ns()

        threading.Thread(target=resume, daemon=True).start()
        return dict(event)
    if action == "pause_status":
        return dict(PAUSES[ident])
    if action == "signal":
        os.killpg(proc.pid, signal.Signals[request["signal"]])
        return {"pid": proc.pid, "monotonic_ns": time.monotonic_ns()}
    if action == "status":
        return {"pid": proc.pid, "exit": proc.poll()}
    if action == "log":
        with (LOGS / f"{ident}.log").open("rb") as log:
            log.seek(max(0, os.fstat(log.fileno()).st_size - 4000))
            return {"tail": log.read().decode("utf-8", "replace")}
    raise ValueError(f"unknown action {action!r}")


def main():
    prepare()
    server = socket.socket(socket.AF_UNIX)
    server.bind("/s8/control/control")
    server.listen(1)
    sock, _ = server.accept()
    with sock, sock.makefile("rwb", buffering=0) as control:
        buffer = bytearray()
        replies = threading.Lock()

        def respond(request):
            sequence = request.pop("sequence")
            try:
                reply = {"ok": True, **dispatch(request)}
            except Exception as exc:
                reply = {"ok": False, "error": f"{type(exc).__name__}: {exc}"}
            with replies:
                data = (json.dumps({"sequence": sequence, **reply}) + "\n").encode()
                while data:
                    count = control.write(data)
                    data = data[count:]

        while True:
            byte = control.read(1)
            if not byte:
                raise RuntimeError("evaluator serial channel closed")
            if byte != b"\n":
                buffer.extend(byte)
                continue
            request = json.loads(buffer)
            buffer.clear()
            if request.get("action") == "call":
                threading.Thread(target=respond, args=(request,), daemon=True).start()
            else:
                respond(request)


if __name__ == "__main__":
    main()
