"""Start the local evaluator with a single offline participant for its loopback plans."""
import hashlib
import hmac
import os
from pathlib import Path
import shlex
import subprocess
import sys

repo, built, out = map(Path, sys.argv[1:4])
image, label = sys.argv[4:]
sys.path.insert(0, str(repo / "src/infracraftbench/runner"))
from cb_sandbox import participant

driver = Path(__file__).resolve().parent
engine = shlex.split(os.environ["CB_DOCKER"])
# Release bytes, node roles and kill times of the local plans follow from this key.
# The reducer runs as the invoking UID. A 0600 key created inside the
# root-owned evaluator would be unreadable by a non-root reducer. Only
# the work subdirectory is shared with the participant.
fd = os.open(out / "local-corpus-key", os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
with os.fdopen(fd, "wb") as stream:
    stream.write(hmac.digest(bytes.fromhex(os.environ["CB_S9_PAIR_SEED"]), b"local plans", hashlib.sha256))
exchange = out / "work"
exchange.mkdir()
exchange.chmod(0o755)
# engine_host.py is the public loader protocol bridge. No other evaluator
# sources, corpus keys, observations or result files enter the participant.
options = ["--pids-limit", "1500", "-v", f"{built}:/submission:ro",
           "-v", f"{driver / 'grading/engine_host.py'}:/opt/loader/engine_host.py:ro"]
with participant(engine, image, label, "local-participant", options=options, exchange=exchange) as control:
    result = subprocess.run([*engine, "run", "--rm", "--init", "--entrypoint", "/usr/bin/env",
                             "--label", label, "--label", "org.infracraftbench.role=local-evaluator",
                             "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
                             "--pids-limit", "1500", "--cap-add", "CHOWN", "--cap-add", "FOWNER",
                             "--cap-add", "DAC_OVERRIDE", *control, "-v", f"{out}:/out:rw",
                             "-v", f"{driver / 'grading'}:/grading:ro", "-v", f"{driver}:/evaluator:ro",
                             image, "python3", "-B", "/evaluator/local_eval.py", "--out", "/out",
                             "--built", "/submission", "--grader", "/grading"])
    sys.exit(result.returncode)
