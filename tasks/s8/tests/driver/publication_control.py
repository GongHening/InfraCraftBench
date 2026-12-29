"""Measure a local POSIX publication control on the trial backing filesystem."""
import json
import os
from pathlib import Path
import shutil
import sys
import time

MIB = 1 << 20


def measure_posix_control(work):
    """Time local publication on the same backing filesystem with the same byte count."""
    root = work / "local-publication"
    root.mkdir()
    stage, visible = root / "staging", root / "visible"
    data = bytes(MIB)
    samples = []
    directory = os.open(root, os.O_DIRECTORY)
    try:
        for index in range(200):
            stage.mkdir()
            for rank in range(16):
                with (stage / f"rank-{rank}.bin").open("xb") as file:
                    file.write(data)
                    file.flush()
                    os.fsync(file.fileno())
            started = time.monotonic_ns()
            stage.rename(visible)
            os.fsync(directory)
            samples.append(time.monotonic_ns() - started)
            shutil.rmtree(visible)
    finally:
        os.close(directory)
        shutil.rmtree(root)
    (work / "local-publication.json").write_text(json.dumps({
        "method": "same-host local directory rename and parent fsync",
        "files_per_checkpoint": 16, "bytes_per_file": MIB, "latencies_ns": samples,
        "p99_ns": sorted(samples)[197],
    }, indent=2) + "\n")



if __name__ == "__main__":
    measure_posix_control(Path(sys.argv[1]))
