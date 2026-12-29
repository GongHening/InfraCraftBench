# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Minimal durability witnesses; deliberately no background load."""

from _b_helpers import Ledger, blob, crash, recover, seeded_ledger

from _b_helpers import observation_only


@observation_only
def one_acknowledged_put(ctx):
    ledger = Ledger(ctx)
    with ctx.connect() as c:
        ledger.put(c, ledger.key(0), blob(ctx.seed, "one-write", 1024))
    ledger.dump()
    crash(ctx, "kill")
    recover(ctx)
    ledger.verify()


@observation_only
def acknowledged_mutations_power_loss(ctx):
    ledger = seeded_ledger(ctx)
    crash(ctx, "drop")
    recover(ctx)
    ledger.verify(scan=True)

