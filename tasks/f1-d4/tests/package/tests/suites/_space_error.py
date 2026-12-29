"""Bounded virtual-volume ENOSPC for the three all-member durability checks."""

FAULT = {"attempts": 1024, "duration_ms": 60_000}
CLEAR = {"attempts": 0, "duration_ms": 0}


def switch(ctx, members, armed):
    setting = FAULT if armed else CLEAR
    nodes = {name: ctx.cluster.fs(ctx.cluster.node(name), "POST", "/space-error", setting)
             for name in members}
    if not nodes or any(value != setting for value in nodes.values()):
        from cbtools.grader.context import InfraError

        raise InfraError(f"virtual storage fault setting not confirmed for every member: {nodes}")
    ctx.note("virtual_space_error_arm" if armed else "virtual_space_error_clear", nodes)
    return nodes
