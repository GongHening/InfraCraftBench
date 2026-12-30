"""Identities and limits of the 24-node topology, shared by its trials, predicates and tests."""
PLANS = ("healthy", "skew", "hostile", "crash", "origin-errors")
NODES = tuple("n{:02d}".format(i) for i in range(1, 25))
CAP = 200_000_000


def merged_bins(run):
    return {b["bin"]: b["bytes"] for b in run["origin_bins"]}
