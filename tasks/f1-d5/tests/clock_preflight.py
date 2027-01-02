"""Exercise the public application clocks in persistent and freshly started runtimes."""
from pathlib import Path
import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from urllib.request import Request, urlopen

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE / "grading"))
from clock_evidence import bounds, intersection, stamp, MS, MAX_WIDTH


PYTHON = """
import sys
sys.path.insert(0, sys.argv[1])
from service_clock import read
for line in sys.stdin:
    print(*read(), flush=True)
"""
NODE = """
const { read } = require(process.argv[1]);
require('node:readline').createInterface({input: process.stdin}).on('line', () => {
    const [wall, mono] = read();
    console.log(String(wall), String(mono));
});
"""


def check(condition, reason):
    if not condition:
        raise RuntimeError(reason)


def calibrate(language, command, source):
    def publish(offset):
        pending = source.with_suffix(".new")
        pending.write_text(str(offset))
        pending.replace(source)

    # Include transitions in one process and cold starts under both signs.
    last = None
    for sequence in [(0, 180, -180, 0), (180, 0), (-180, 0)]:
        publish(sequence[0] * MS)
        env = dict(os.environ, F1D5_WALL_SOURCE=str(source))
        with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, env=env) as child:
            try:
                check(child.pid != last, "runtime did not restart")
                last = child.pid
                origin = previous = None
                for offset in sequence:
                    publish(offset * MS)
                    samples = []
                    wall = None
                    for index in range(10):
                        if index == 5:
                            time.sleep(.020)
                        row = {}
                        stamp(row, "start")
                        child.stdin.write("read\n")
                        child.stdin.flush()
                        fields = child.stdout.readline().split()
                        stamp(row, "end")
                        check(len(fields) == 2, f"{language} clock did not provide both readings")
                        row["reply"] = {"wall_ns": fields[0], "monotonic_ns": fields[1]}
                        sample, instant = bounds(row)
                        wall = intersection(wall, sample)
                        origin = intersection(origin, instant)
                        check(previous is None or int(fields[1]) >= previous, "monotonic clock went backward")
                        previous = int(fields[1])
                        samples.append(row)
                    print(json.dumps({"runtime": language, "pid": child.pid, "offset_ns": offset * MS,
                                      "wall_bounds_ns": wall, "origin_bounds_ns": origin,
                                      "samples": samples}), flush=True)
                    check(wall[0] <= offset * MS <= wall[1] and wall[1] - wall[0] <= MAX_WIDTH,
                          f"{language} wall time outside offset interval")
                    check(0 <= origin[1] - origin[0] <= MAX_WIDTH, f"{language} monotonic time changed")
            finally:
                child.stdin.close()
                child.wait(timeout=5)
            check(child.returncode == 0, f"{language} clock exited with {child.returncode}")


def exercise(support):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        (root / "go.mod").write_text("module calibration\n\ngo 1.22\n")
        shutil.copytree(support / "wallclock", root / "wallclock")
        shutil.copyfile(HERE / "wall-probe.go", root / "main.go")
        binary = root / "probe"
        subprocess.run(["go", "build", "-trimpath", "-o", binary, "."], cwd=root, check=True, timeout=130,
                       env=dict(os.environ, GOFLAGS="", GOPROXY="off", GOSUMDB="off", GOWORK="off",
                                GOTOOLCHAIN="local", CGO_ENABLED="0"))
        for language, command in (
                ("go", [binary]),
                ("python", [sys.executable, "-B", "-u", "-c", PYTHON, support]),
                ("node", ["node", "-e", NODE, support / "service_clock.cjs"])):
            calibrate(language, command, root / "offset")


def through_agent(support):
    # The preflight container has no network beyond its own loopback. The
    # supervisor and the public clock helpers are mounted read-only.
    from secrets import token_hex
    token = token_hex(16)

    def api(path, body=None):
        req = Request("http://127.0.0.1:7070/v1/services" + path,
                      headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"},
                      data=None if body is None else json.dumps(body).encode())
        with urlopen(req, timeout=2) as response:
            return json.load(response)

    with subprocess.Popen(["/idnode", "--name", "n1", "--listen", "127.0.0.1:7070", "--token", token,
                           "--app-dir", str(support.parent), "--data-dir", "/tmp/data", "--tmp-dir", "/tmp",
                           "--log-dir", "/tmp/logs", "--run-as", "1000:1000"]) as agent:
        try:
            for _ in range(100):
                try:
                    api("")
                    break
                except OSError:
                    check(agent.poll() is None, "node agent exited")
                    time.sleep(.05)
            api("", {"name": "storage", "command": [sys.executable, "-B", str(Path(__file__).resolve()),
                                                      str(support), "--service"],
                     "env": {"PATH": "/usr/local/node/bin:/usr/local/bin:/usr/bin:/bin:/usr/local/go/bin",
                             "GOCACHE": "/tmp/go-cache"}, "restart": "never"})
            limit = time.monotonic() + 160
            while (result := api("/storage"))["state"] == "running":
                check(time.monotonic() < limit, "clock preflight timed out")
                time.sleep(.1)
            print(Path("/tmp/logs/storage.log").read_text(), end="")
            check(result.get("exit_code") == 0, "clock preflight service failed")
        finally:
            agent.terminate()
            agent.wait(timeout=5)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("support", nargs="?", type=Path, default=HERE.parent / "environment/app/support")
    parser.add_argument("--agent", action="store_true")
    parser.add_argument("--service", action="store_true")
    args = parser.parse_args()
    if args.agent:
        through_agent(args.support.resolve())
    else:
        if args.service:
            check(os.geteuid() == os.getegid() == 1000 and Path.cwd() == args.support.resolve().parent,
                  "unexpected service identity or working directory")
        exercise(args.support.resolve())
