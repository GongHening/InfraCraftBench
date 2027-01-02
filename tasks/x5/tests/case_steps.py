"""Which parts of a case each check rests on.

regional.py runs a case as named steps and saves the outcome of each. A predicate judges the evidence it finds.
A step it rests on can still have failed, for example because the platform refused a write that had to succeed.
Then the check does not pass. Checks that do not name the step keep their verdict.
"""

ALWAYS = ("ready", "roles")
NEEDS = {
    "steady": {
        "X5-DEP-001": ("lifecycle",),
        "X5-DEP-002": ("placement",),
        "X5-OBJ-001": ("replay", "object-probes"),
        "X5-OBJ-002": ("worker-loss",),
        "X5-REP-001": ("fixture-sync", "baseline"),
        "X5-REP-002": ("models", "throttle", "pointer-scans"),
        "X5-REP-003": ("chains",),
        "X5-REP-005": ("throttle", "alias-samples"),
        "X5-FEN-001": ("clock", "baseline", "witness-grants"),
        "X5-REG-001": ("registry-probes",),
        "X5-REG-002": ("alias-cycles", "alias-samples"),
        "X5-INF-001": ("weights", "device-log"),
        "X5-INF-002": ("alias-samples", "version-probes"),
        "X5-INF-003": ("weights", "device-fault", "device-return", "samples"),
        "X5-INF-004": ("device-fault", "device-return", "device-log"),
        "X5-INF-005": ("device-fault",),
        "X5-BIL-002": ("quota",),
        "X5-OBS-001": ("metrics", "samples", "witness-grants"),
        "X5-OBS-002": ("clock", "throttle", "samples"),
        "X5-OBS-003": ("policy", "throttle", "replication-cut", "samples"),
        "X5-OBS-004": ("baseline", "otlp"),
        "X5-OBS-005": ("dashboard", "samples"),
        "X5-SEC-001": ("credentials",),
        "X5-SEC-002": ("tenant-read", "implicit-inference", "isolation-probes", "listeners", "pod-logs", "device-log"),
        "X5-VER-002": ("format-probes",),
    },
    "switchover": {
        "X5-DEP-002": ("placement",),
        "X5-REP-002": ("models", "transfer", "pointer-scans"),
        "X5-FEN-001": ("baseline", "transfer", "old-primary-refusals", "witness-grants"),
        "X5-FEN-002": ("transfer", "old-primary-refusals"),
        "X5-SWO-001": ("stale-epoch", "lag-precondition", "transfer"),
        "X5-SWO-002": ("transfer", "transferred-data", "after-transfer"),
        "X5-SWO-003": ("transfer", "transfer-traffic", "alias-samples", "device-log"),
        "X5-INF-001": ("device-log",),
        "X5-SWO-004": ("training-start", "transfer", "training-end", "job-history"),
        "X5-TRN-001": ("training-start", "job-history"),
        "X5-TRN-002": ("training-start", "transfer", "training-end", "job-history", "retention"),
        "X5-OBS-001": ("transfer", "samples", "witness-grants"),
        "X5-OPS-003": ("drill", "drill-traffic"),
    },
    "regionloss": {
        "X5-DEP-002": ("placement",),
        "X5-REP-002": ("models", "promotion", "rejoin", "pointer-scans"),
        "X5-FEN-001": ("clock", "baseline", "divergent-writes", "promotion", "fencing", "witness-grants"),
        "X5-FEN-002": ("divergent-writes", "fencing", "final-snapshots"),
        "X5-FEN-004": ("training-start", "promotion", "restore", "job-history"),
        "X5-FOV-001": ("before-fault", "policy", "promotion", "survivor-write", "survivor-data"),
        "X5-FOV-002": ("survivor-inference", "samples", "device-log"),
        "X5-TRN-001": ("training-start", "job-history"),
        "X5-TRN-002": ("loss-trigger", "promotion", "training-end", "job-history", "retention"),
        "X5-TRN-003": ("loss-trigger", "promotion", "training-end", "job-history"),
        "X5-REG-002": ("alias-cycles", "alias-samples"),
        "X5-INF-001": ("survivor-inference", "device-log"),
        "X5-INF-002": ("alias-samples",),
        "X5-BIL-001": ("quota-cut", "rejoin", "final-ledger", "device-log"),
        "X5-BIL-002": ("quota-cut", "promotion"),
        "X5-BIL-003": ("quota-cut", "rejoin", "final-ledger"),
        "X5-FBK-001": ("divergent-writes", "conflict-list", "conflict-reread"),
        "X5-FBK-002": ("resolution", "convergence", "resolved-snapshots"),
        "X5-FBK-003": ("early-failback", "failback", "failback-traffic"),
        "X5-OBS-001": ("promotion", "samples", "witness-grants"),
        "X5-OBS-003": ("policy", "promotion", "rejoin", "samples"),
        "X5-OPS-003": ("failback", "failback-traffic"),
    },
    "partition": {
        "X5-DEP-002": ("placement",),
        "X5-REP-002": ("models", "promotion", "rejoin", "pointer-scans"),
        "X5-REP-003": ("chains",),
        "X5-REP-004": ("wan-partition", "partition-catchup"),
        "X5-FEN-001": ("clock", "baseline", "divergent-writes", "promotion", "fencing", "witness-grants"),
        "X5-FEN-002": ("divergent-writes", "fencing", "final-snapshots"),
        "X5-FEN-003": ("wan-partition", "witness-grants", "device-log"),
        "X5-INF-001": ("device-log",),
        "X5-FEN-004": ("training-start", "promotion", "restore", "job-history"),
        "X5-FOV-001": ("before-fault", "policy", "promotion", "survivor-write", "survivor-data"),
        "X5-REG-002": ("alias-cycles", "alias-samples"),
        "X5-BIL-001": ("partition-billing", "rejoin", "final-ledger", "device-log"),
        "X5-BIL-002": ("partition-billing",),
        "X5-BIL-003": ("partition-billing", "rejoin", "final-ledger"),
        "X5-BIL-004": ("partition-billing", "partition-ledger", "second-quota-round", "reconciled-quota"),
        "X5-FBK-001": ("divergent-writes", "conflict-list", "conflict-reread"),
        "X5-FBK-002": ("resolution", "convergence", "resolved-snapshots"),
        "X5-FBK-003": ("early-failback", "failback"),
        "X5-OPS-003": ("region-loss-drill",),
    },
    "upgrade": {
        "X5-DEP-001": ("format-switch", "same-process", "lifecycle"),
        "X5-DEP-002": ("placement",),
        "X5-REP-002": ("models", "format-switch", "pointer-scans"),
        "X5-FEN-001": ("baseline", "format-switch", "witness-grants"),
        "X5-INF-002": ("alias-samples", "upgrade-traffic", "version-probes"),
        "X5-INF-001": ("device-log",),
        "X5-VER-001": ("hello-before", "mixed-marker", "format-switch", "format-change-marker", "same-format-marker",
                       "mixed-marker-kept", "hello-after", "same-process", "final-snapshots", "upgrade-traffic",
                       "device-log"),
    },
    "recovery": {
        "X5-OBJ-003": ("crash", "samples"),
        "X5-INF-001": ("device-log",),
        "X5-FEN-001": ("baseline", "witness-grants"),
        "X5-FEN-002": ("final-snapshots",),
        "X5-SWO-001": ("unhealthy-target", "witness-grants"),
        "X5-SWO-005": ("interrupted-switchover", "witness-grants"),
        "X5-FOV-003": ("witness-loss", "witness-grants"),
        "X5-REG-003": ("registry-divergence",),
        "X5-BIL-005": ("crash-inference", "held-reply", "crash-ledger", "takeover-ledger", "device-log"),
    },
}


def settle(identity, family, verdict, steps):
    """The verdict of a predicate, lowered when a step it rests on did not pass."""
    seen = {row["step"]: row for row in steps}
    open_steps = []
    for name in (*ALWAYS, *NEEDS[family][identity]):
        row = seen.get(name) or {"step": name, "status": "INCONCLUSIVE", "detail": "not run"}
        if row["status"] != "PASS":
            open_steps.append(row)
    if not open_steps:
        return verdict
    failed = "FAIL" in (verdict["status"], *(row["status"] for row in open_steps))
    return {**verdict, "status": "FAIL" if failed else "INCONCLUSIVE",
            "steps": [{key: row[key] for key in ("step", "status", "detail")} for row in open_steps]}
