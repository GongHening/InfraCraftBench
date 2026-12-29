"""The Docker engine as the supervisor drives it: through the engine's command line.

Every container and network of a run carries the label org.infracraftbench.run=<run id>. The adapter sets it
on what it creates (the run ID is in CB_SINGLE_HOST_RUN); the supervisor recognises the run's events by
it and removes what the adapter left behind.
"""
from __future__ import annotations

import subprocess

LABEL = "org.infracraftbench.run"


class DockerError(RuntimeError):
    pass


class Engine:
    """One engine command (for example `sudo -n docker --host unix:///run/docker.sock`) and the
    environment its invocations run in."""

    def __init__(self, command, env):
        self.command = list(command)
        self.env = env

    def run(self, *args, timeout=30, check=True):
        try:
            result = subprocess.run(
                [*self.command, *args], env=self.env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                stdin=subprocess.DEVNULL, text=True, timeout=timeout,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise DockerError(f"Docker {' '.join(args[:2])}: {exc}") from exc
        if check and result.returncode:
            raise DockerError(f"Docker {' '.join(args[:2])}: {result.stderr.strip()[-1000:]}")
        return result

    def lines(self, *args):
        return self.run(*args).stdout.splitlines()
