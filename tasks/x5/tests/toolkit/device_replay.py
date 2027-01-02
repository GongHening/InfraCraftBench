# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Run the daemon and its result relay together, outside the platform container."""
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import threading
import time


def publish(path, data):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(data))
    temporary.replace(path)


class ReplyGate:
    """One use per device. Only the evaluator and the device share this directory."""

    def __init__(self, admin):
        self.admin = admin
        self.lock = threading.Lock()

    def observe(self, operation):
        with self.lock:
            try:
                with (self.admin / "operations.jsonl").open("a") as log:
                    log.write(json.dumps(operation, separators=(",", ":")) + "\n")
            except OSError:
                (self.admin / "observation-failed").touch()
                raise

    def arm(self, tag):
        publish(self.admin / "armed.json", {"tag": tag})

    def before_reply(self, result):
        # The relay has retained this sample, but has not sent it to the caller.
        armed = self.admin / "armed.json"
        try:
            if result["tag"] != json.loads(armed.read_bytes())["tag"]:
                return
            armed.rename(self.admin / "claimed.json")
        except FileNotFoundError:
            return
        publish(self.admin / "held.json", {**result, "held_ns": time.monotonic_ns()})
        deadline = time.monotonic() + 30
        while not (self.admin / "release").exists():
            if time.monotonic() >= deadline:
                break
            time.sleep(.005)
        publish(self.admin / "released.json", {"released_ns": time.monotonic_ns(),
                                                "timed_out": time.monotonic() >= deadline})

    def triggered(self):
        return (self.admin / "held.json").exists()

    def wait(self, exchange):
        while not self.triggered():
            if exchange.done():
                return None
            time.sleep(.005)
        return json.loads((self.admin / "held.json").read_bytes())

    def release(self):
        (self.admin / "armed.json").unlink(missing_ok=True)
        (self.admin / "release").touch()

    def released(self):
        released = self.admin / "released.json"
        deadline = time.monotonic() + 5
        while not released.exists():
            if time.monotonic() >= deadline:
                raise RuntimeError("device did not confirm release of the held reply")
            time.sleep(.005)
        return json.loads(released.read_bytes())


def supervise(argv, salt, admin, public, *, audit=False):
    from simaccel_replay import serve

    ready = admin / "daemon.ready"
    with salt.open("rb") as stream:
        daemon = subprocess.Popen([*argv, "--salt-fd", str(stream.fileno()), "--socket", public,
                                   "--ready-file", ready], pass_fds=(stream.fileno(),))
    try:
        while not ready.exists():
            if daemon.poll() is not None:
                raise RuntimeError(f"daemon exited during startup ({daemon.returncode})")
            time.sleep(.05)
        hooks = {}
        if audit:
            (admin / "operations.jsonl").touch(exist_ok=False)
            gate = ReplyGate(admin)
            hooks = {"before_reply": gate.before_reply, "observe": gate.observe}
        relay = threading.Thread(target=serve, args=(public,), daemon=True, kwargs=hooks)
        relay.start()
        # Connect in the device namespace. Host paths can exceed the Unix socket path limit.
        while daemon.poll() is None and relay.is_alive():
            with socket.socket(socket.AF_UNIX) as probe:
                probe.settimeout(5)
                try:
                    probe.connect(public + ".replay")
                except (FileNotFoundError, ConnectionRefusedError):
                    time.sleep(.02)
                    continue
                # A read of a missing key cannot allocate an attempt or perform device work.
                probe.sendall(json.dumps({"op": "seal", "key": "0" * 64}).encode() + b"\n")
                if json.loads(probe.makefile("rb").readline()) != {"status": "missing"}:
                    raise RuntimeError("unexpected relay readiness reply")
            publish(admin / "ready.json", {"daemon_pid": daemon.pid, "relay_pid": os.getpid(),
                                           "ready_ns": time.monotonic_ns()})
            while relay.is_alive() and daemon.poll() is None:
                relay.join(.25)
            break
        raise RuntimeError("device or result relay stopped")
    finally:
        ReplyGate(admin).release()
        if daemon.poll() is None:
            daemon.terminate()
            try:
                daemon.wait(timeout=3)
            except subprocess.TimeoutExpired:
                daemon.kill()
                daemon.wait()


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    try:
        supervise(sys.argv[1:], Path("/device/salt"), Path("/admin"), "/public/simaccel-0.sock",
                  audit=os.environ.get("X5_RELAY_AUDIT") == "1")
    except Exception as error:
        publish(Path("/admin/failed.json"), {"error": str(error)})
        raise
