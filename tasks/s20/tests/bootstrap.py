"""Generate the evaluator dataset inside the selected runtime and attest the image."""
import json
from pathlib import Path

from topology import command, labels, mount

IMAGE = "infracraftbench-s20-runtime:dev"
DATASET = "/datasets/wren-corpus-v1"
PYTHON = "/opt/s20/bin/python3"


def prepare_runtime(work, grader):
    dataset = work / "dataset"
    dataset.mkdir()
    probe = Path(__file__).with_name("runtime_probe.py")
    generate = grader / "contracts/task/workload/gen_corpus.py"
    engine = ["docker", "run", "--rm", *labels("preflight"), "--network", "none", "--cap-drop", "ALL",
              "--security-opt", "no-new-privileges", "--read-only", "--tmpfs", "/tmp",
              *mount(dataset, DATASET, False), *mount(generate, "/tmp/generate.py"), *mount(probe, "/tmp/probe.py")]
    command([*engine, IMAGE, PYTHON, "/tmp/generate.py", "--profile", "dev", "--seed", "20261202", "--out", DATASET])
    attestation = json.loads(command([*engine, IMAGE, PYTHON, "-I", "/tmp/probe.py"]).stdout)
    lock = {key: value for key, value in attestation.items() if key != "python_realpath"}
    image_id = command(["docker", "image", "inspect", "--format", "{{.Id}}", IMAGE], text=True).stdout.strip()
    lock.update(format="s20-runtime-v1", image_digest=image_id)
    lock_path = work / "runtime-lock.json"
    lock_path.write_text(json.dumps(lock, indent=2, sort_keys=True) + "\n")
    return dataset, lock_path, lock, attestation
