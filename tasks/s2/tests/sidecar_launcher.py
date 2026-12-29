"""Outer launcher. Route participant child processes into isolated containers."""
import os
from pathlib import Path
import subprocess
import uuid

import grader

DOCKER = "/runner/docker"
IMAGE = "sha256:abd627d722bb634367fedd8967dc5621675d9ffa9fec4b1edfd05fc126f97340"
WORK = Path("/participant/work")
Popen = subprocess.Popen


class Child(Popen):
    def __init__(self, argv, **kwargs):
        cwd = Path(kwargs.pop("cwd")).resolve()
        if not cwd.is_relative_to(WORK):
            raise ValueError(f"participant subprocess outside shared work: {cwd}")
        env = kwargs.pop("env")
        if argv == ["bash", "deploy.sh", "build"]:
            uid, gid = map(int, os.environ["S2_PARTICIPANT_UID_GID"].split(":"))
            os.chown(WORK, uid, gid)
            for path in WORK.rglob("*"):
                os.chown(path, uid, gid, follow_symlinks=False)
        self.container = os.environ["S2_PROOF_OWNER"] + "-" + uuid.uuid4().hex[:12]
        invocation = [
            DOCKER, "run", "--rm", "-i", "--name", self.container,
            "--label", "infracraftbench.s2.owner=" + os.environ["S2_PROOF_OWNER"],
            "--label", "org.infracraftbench.run=" + os.environ["CB_SINGLE_HOST_RUN"],
            "--label", "org.infracraftbench.role=" + ("build" if argv[0] == "bash" else "sdk-check"),
            "--network", "container:" + os.environ["S2_EVALUATOR_NAME"],
            "--user", os.environ["S2_PARTICIPANT_UID_GID"], "--cap-drop", "ALL",
            "--security-opt", "no-new-privileges", "--read-only",
            "--tmpfs", "/tmp:rw,exec,nosuid,nodev,size=2g",
            "--pids-limit", "512", "--cpuset-cpus", os.environ["S2_CPUSET"],
            "--mount", "type=bind,src=" + os.environ["S2_HOST_WORK"] + ",dst=/participant/work",
            "--mount", "type=bind,src=" + os.environ["S2_HOST_RUNTIME"] + ",dst=/opt/infracraftbench,readonly",
            "--workdir", str(cwd), "--entrypoint", argv[0],
        ]
        for key, value in env.items():
            invocation.extend(("--env", f"{key}={value}"))
        super().__init__(invocation + [IMAGE, *argv[1:]], **kwargs)

    def wait(self, timeout=None):
        rc = super().wait(timeout)
        if rc < 0:
            with Popen([DOCKER, "rm", "-f", self.container],
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) as cleanup:
                cleanup.wait(timeout=60)
        return rc


def participant_popen(argv, *args, **kwargs):
    if args or not isinstance(argv, list) or not argv:
        raise ValueError("unexpected participant process invocation")
    if argv == ["bash", "deploy.sh", "build"] or str(argv[0]).endswith("/sdk-testee"):
        return Child(argv, **kwargs)
    raise ValueError(f"unknown process launch from S2 grader: {argv[0]}")


if __name__ == "__main__":
    subprocess.Popen = participant_popen
    raise SystemExit(grader.main())
