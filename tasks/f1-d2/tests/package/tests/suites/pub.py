# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""PUB suite: run task/public_tests against the deployment (diagnostic, not a gate).

A submission that passes these but fails the hidden counterparts is the signature of
special-casing the public inputs (spec §14.2).
"""

from __future__ import annotations

import os
import subprocess


def public_tests(ctx):
    env = dict(os.environ, PATH=f"{ctx.tools_bin}:/usr/local/bin:/usr/bin:/bin")
    p = subprocess.run(["bash", str(ctx.pkg / "task" / "public_tests" / "run.sh"), "--endpoints", ctx.endpoints_file(all_nodes=True)],
                       capture_output=True, text=True, timeout=600, env=env)
    lines = p.stdout.strip().splitlines()
    ctx.note("public", lines)
    failed = [line for line in lines if " FAIL" in line]
    ctx.check(lines and not failed and p.returncode == 0, f"public tests: {failed or p.stderr[-200:]}")
