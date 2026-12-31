"""Prepare one task and run its supervisor, forwarding signals and cleaning up temporary assets."""
import argparse
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile

from ..paths import checkout_root
from .reference_cache import bind_runtime
from .resources import docker_command, prepare_images, runtime_environment, runtime_for, stage_assets

ROOT = checkout_root()


class Interrupted(Exception):
    """A termination signal arrived while the launcher itself was working."""

    def __init__(self, signum):
        super().__init__(f"interrupted by signal {signum}")
        self.signum = signum


STOP_SIGNALS = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)


def interrupt(signum, _frame):
    # One exception unwinds the launcher, so that it removes what it created (the asset directory, an
    # asset container); further signals must not cut that short.
    for sig in STOP_SIGNALS:
        signal.signal(sig, signal.SIG_IGN)
    raise Interrupted(signum)


def grade(command, env):
    """Run the grading command and return its exit status: 0 PASS, 1 FAIL, 2 anything else.

    A termination request to this launcher goes on to the command, the supervisor, which removes the run's
    containers before it ends; the launcher keeps waiting, so the unpacked assets are removed after that.
    """
    received = []
    process = None

    def forward(signum, _frame):
        received.append(signum)
        if process is not None:
            process.send_signal(signal.SIGTERM)

    previous = {sig: signal.signal(sig, forward) for sig in STOP_SIGNALS if signal.getsignal(sig) != signal.SIG_IGN}
    try:
        process = subprocess.Popen(command, cwd=ROOT, env=env)
        if received:
            process.send_signal(signal.SIGTERM)
        status = process.wait()
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)
    return status if status in (0, 1) and not received else 2


def main():
    # A signal the caller has set to be ignored (nohup) stays ignored.
    previous = {sig: signal.signal(sig, interrupt) for sig in STOP_SIGNALS if signal.getsignal(sig) != signal.SIG_IGN}
    try:
        return launch()
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)


def launch():
    parser = argparse.ArgumentParser(prog="launch", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--task", required=True, help="task ID")
    parser.add_argument("--out", type=Path, help="new result directory")
    parser.add_argument("--submission", type=Path,
                        help="submission to grade instead of the bundled reference")
    parser.add_argument("--pull-only", action="store_true", help="download missing images")
    args = parser.parse_args()
    if args.pull_only and args.submission is not None:
        parser.error("--pull-only does not grade; omit --submission")
    if not args.pull_only and args.out is None:
        parser.error("--out is required when grading")
    if args.submission is not None and not args.submission.exists():
        parser.error(f"--submission {args.submission} does not exist")
    # Task IDs are upper-case in a profile and in a result; only the directory name is lower-case.
    task = args.task.upper()
    if not re.fullmatch(r"[A-Z0-9][A-Z0-9_-]*", task):
        parser.error(f"{args.task} is not a task ID")
    tests = ROOT / "tasks" / task.lower() / "tests"
    if not (tests.parent / "task.toml").is_file():
        parser.error(f"unknown task {task}")
    runtime = runtime_for(ROOT, task)
    if json.loads((tests / "profile.json").read_bytes()).get("task") != task:
        parser.error(f"the profile in {tests} does not belong to {task}")
    if args.out is not None and args.out.exists():
        parser.error("--out must identify a new result directory")
    engine = docker_command()
    env = runtime_environment(runtime, os.environ)
    images = prepare_images(engine, runtime, env, pull_only=args.pull_only)
    if args.pull_only:
        return 0
    bind_runtime(task, engine, runtime, images, env)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="cb-assets-", dir=args.out.parent) as stage:
        stage_assets(engine, runtime, images, env, stage)
        # Preserve additional Python libraries supplied by task assets.
        source = str(ROOT / "src")
        entries = env.get("PYTHONPATH", "").split(os.pathsep)
        env["PYTHONPATH"] = os.pathsep.join([source, *(p for p in entries if p and p != source)])
        command = [sys.executable, "-B", "-m", "infracraftbench.runner", "--task", task,
                   "--out", str(args.out.resolve())]
        if args.submission is not None:
            command += ["--submission", str(args.submission.resolve())]
        status = grade(command, env)
        # Nothing may cut the removal of the unpacked assets short.
        for sig in STOP_SIGNALS:
            signal.signal(sig, signal.SIG_IGN)
        return status


if __name__ == "__main__":
    # Status 1 is a valid FAIL of the grading command and nothing else: an error of the launcher is 2.
    try:
        raise SystemExit(main())
    except (Interrupted, OSError, ValueError, KeyError, subprocess.CalledProcessError) as error:
        print(f"launch: {error}", file=sys.stderr)
        raise SystemExit(2)
