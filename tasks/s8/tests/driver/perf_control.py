"""Measure the authored operation mix through a same-host POSIX control."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import random
import sys
import time

sys.path.insert(0, "/grading")
from perf_worker import Paths, fixed_arrivals

ROOT = Path("/data")


def perform(op, args):
    source = Path(args[0])
    if op == "stat":
        source.stat()
    elif op == "readdir":
        list(source.iterdir())
    elif op == "create":
        source.touch(exist_ok=False)
    elif op == "mkdir":
        source.mkdir()
    elif op == "rename":
        source.rename(args[1])
    else:
        source.unlink()


def exercise(base, site, origin, rate, seconds):
    indexes = range(site * 16, (site + 1) * 16)
    models = [Paths(base, index) for index in indexes]
    rng = random.Random(f"control:8101:{site}:operations")
    rows = []
    for scheduled in fixed_arrivals(f"control:8101:{site}", rate, seconds):
        op, args = rng.choice(models).request(rng)
        time.sleep(max(0, origin + scheduled - time.monotonic()))
        sent = time.monotonic() - origin
        try:
            perform(op, args)
            result = "ok"
        except OSError as error:
            result = f"errno-{error.errno}"
        rows.append([scheduled, sent, time.monotonic() - origin, op, result])
    return rows


def measure(total, seconds):
    base = ROOT / str(total)
    base.mkdir()
    for i in range(512):
        directory = base / f"d{i}"
        directory.mkdir()
        for j in range(2):
            (directory / f"initial-{j}").touch()
    origin = time.monotonic() + 1
    rows = []
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(exercise, base, site, origin, total // 2, seconds) for site in range(2)]
        for future in futures:
            rows.extend(future.result())
    rows.sort()
    index = (99 * len(rows) - 1) // 100
    return {
        "offered_per_second": total, "duration_seconds": seconds, "operations": len(rows),
        "successes": sum(row[4] == "ok" for row in rows),
        "p99_send_lag_s": sorted(row[1] - row[0] for row in rows)[index],
        "p99_elapsed_s": sorted(row[2] - row[0] for row in rows)[index],
        "rows": rows,
    }


def sync_control(root):
    count = 300
    record = bytes(range(64))
    path = root / "append-control"
    latencies = []
    with path.open("xb", buffering=0) as stream:
        for index in range(count):
            start = time.monotonic_ns()
            if stream.write(record) != len(record):
                raise RuntimeError("short control write")
            os.fdatasync(stream.fileno())
            latencies.append(time.monotonic_ns() - start)
    path.unlink()
    return {"record_bytes": len(record), "writes": count, "latencies_ns": latencies,
            "p99_ns": sorted(latencies)[(99 * len(latencies) - 1) // 100]}


if __name__ == "__main__":
    print(json.dumps({"method": "two local POSIX workloads on bounded tmpfs",
                      "runs": [measure(int(rate), 20) for rate in sys.argv[1:]],
                      "append_fdatasync": {"ssd": sync_control(Path("/data-ssd")), "tmpfs": sync_control(ROOT)}}, separators=(",", ":")))
