"""Run unchanged native predicates against a separate participant container."""
from pathlib import Path
import json
import os
import shutil
import stat
import sys

NATIVE = Path("/trusted/native")
WORK = Path("/candidate/work")
CANDIDATE = 12345
sys.path.insert(0, str(NATIVE))
sys.path.append("/trusted/python")  # PyYAML of the grader image, where this image has none.
import grader
import cli_harness
import local_checks
import common
import sdk_harness
import operator_rehearsal

sys.path.insert(0, "/opt/cb-runner")
from cb_sandbox import Processes

host_uid, host_gid = map(int, sys.argv.pop(1).split(":"))
os.umask(0o077)
WORK.mkdir(mode=0o711)
WORK.chmod(0o711)
Path("/trusted").chmod(0o700)


def handoff(path):
    for entry in [path, *path.rglob("*")]:
        os.chown(entry, CANDIDATE, CANDIDATE, follow_symlinks=False)


class LocalContext(local_checks.LocalContext):
    def __init__(self, submission, out, env_factory):
        super().__init__(submission, out, env_factory)
        self.work = WORK
        self.clean = WORK / "submission"

    def env(self, name):
        result = super().env(name)
        handoff(WORK / ("env-" + name))
        return result


unmodified_copy = local_checks._copy_clean


def candidate_copy(ctx):
    if not ctx.clean.exists():
        unmodified_copy(ctx)
        handoff(ctx.clean)


class CandidateCLI(cli_harness.CliRun):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        for directory in (self.dir.parent, self.dir):
            directory.chmod(0o711)
        for visible in (self.config, self.dir / "operator.key"):
            visible.chmod(0o400)
            os.chown(visible, CANDIDATE, CANDIDATE)


local_checks.LocalContext = LocalContext
local_checks._copy_clean = candidate_copy
cli_harness.CliRun = CandidateCLI
Processes(CANDIDATE).install(common, sdk_harness)
try:
    code = grader.main()
    binary = WORK / "submission/.twl-build/bin/drctl"
    if binary.is_file() and binary.resolve().is_relative_to(WORK / "submission"):
        desc = os.open(binary, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(desc, "rb") as source:
            mode = os.fstat(source.fileno())
            if stat.S_ISREG(mode.st_mode) and mode.st_size <= 64 * 1024 * 1024:
                with Path("/result/drctl").open("xb") as target:
                    shutil.copyfileobj(source, target)
                Path("/result/drctl").chmod(0o700)

    def save(outcome):
        Path("/result/scripts.part").write_text(json.dumps(outcome, indent=1))
        os.replace("/result/scripts.part", "/result/scripts.json")

    if (WORK / "submission").is_dir():
        environment = common.scrubbed_environment(WORK / "env-build")  # With the Go cache of the client build.
        handoff(WORK / "env-build")
        operator_rehearsal.Rehearsal(WORK / "submission", WORK / "operator", environment, save, handoff).run()
finally:
    for path in [Path("/result"), *Path("/result").rglob("*")]:
        os.chown(path, host_uid, host_gid, follow_symlinks=False)
raise SystemExit(code)
