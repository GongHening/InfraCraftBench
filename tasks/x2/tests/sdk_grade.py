"""Run the authored SDK predicates against all three unmodified client testees."""
import base64
import json
import os
from pathlib import Path
import queue
import subprocess
import sys
import threading
import time
from types import SimpleNamespace

sys.path.insert(0, "/private/grading")
import common
import sdk_checks
import scriptserver

sys.path.insert(0, "/opt/cb-runner")
from cb_sandbox import Processes

participant = Processes(1000)
participant.install(sdk_checks)


log_path = Path("/out/sdk-wire.jsonl")
original_next = scriptserver.Recorder.next
wire_lock = threading.Lock()
check_id = None
check_seed = None


def retained_next(server, record):
    action = original_next(server, record)
    with wire_lock, log_path.open("a") as out:
        out.write(json.dumps({"check":check_id, "seed":check_seed, "request":record, "action":action},
                             default=lambda v: {"base64":base64.b64encode(v).decode()}) + "\n")
    return action


class Testee(sdk_checks.Testee):
    def __init__(self, path, env):
        self.path = path
        self.proc = participant.Popen([str(path)], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                     stderr=subprocess.DEVNULL, cwd=str(path.parent), env=env,
                                     start_new_session=True)
        self.replies = queue.Queue()
        threading.Thread(target=self._reader, daemon=True).start()

    def call(self, frame, timeout=30):
        result = super().call(frame, timeout)
        with wire_lock, log_path.open("a") as out:
            out.write(json.dumps(dict(check=check_id, seed=check_seed, language=self.path.parent.name,
                                      frame=frame, reply=result)) + "\n")
        return result


def main():
    global check_id, check_seed
    scriptserver.Recorder.next = retained_next
    sdk_checks.Testee = Testee
    specs = [r for r in common.load_json(common.HERE / "checks.json") if r["case"] == "sdk"]
    testees = {l:Path("/sdk") / l / "sdk-testee" for l in sdk_checks.LANGS}
    runtime = SimpleNamespace(testees=testees, child_env={"PATH":os.environ["PATH"], "HOME":"/tmp",
                                                         "PYTHONDONTWRITEBYTECODE":"1"})
    rows = []
    for spec in specs:
        check_id = spec["id"]
        _, _, entry = spec["entrypoint"].partition(":")
        for check_seed in spec["seeds"]:
            try:
                detail = getattr(sdk_checks, entry)(runtime, check_seed)
            except common.Violation as error:
                status, detail = "FAIL", str(error)
            except Exception as error:  # noqa: BLE001 - one check must not end the others
                status, detail = "INCONCLUSIVE", f"{type(error).__name__}: {error}"
            else:
                status = "PASS"
            rows.append(dict(id=check_id, seed=check_seed, status=status, detail=detail,
                             case_id=f"{check_id}:{check_seed}", completed_ns=time.monotonic_ns()))
            partial = Path("/out/sdk-checks.part")
            partial.write_text(json.dumps(rows, indent=2) + "\n")
            partial.replace("/out/sdk-checks.json")


if __name__ == "__main__":
    main()
