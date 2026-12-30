"""Entry points named in checks.json for the locally executed checks.

Each function receives a harness.SeedRun bound to a fresh deployment of its
scenario and seed (build() receives a BuildRun). Returning means PASS with the
returned evidence; raising common.Violation means FAIL, common.Incomplete means
INCONCLUSIVE, common.InfraError means ERROR_INFRA. SCENARIOS fixes which checks
share one deployment and in which order they run.
"""
import datachecks
import clonechecks
import nschecks

SCENARIOS = {
    "functional": ["S8-REG-001", "S8-SDK-001", "S8-SDK-002", "S8-NS-001", "S8-NS-002", "S8-NS-003", "S8-NS-004",
                   "S8-NS-005", "S8-IO-001", "S8-PUB-002", "S8-PUB-001", "S8-TXN-001", "S8-OUL-001", "S8-OBS-003",
                   "S8-OBS-001", "S8-NS-006"],
    "faults": ["S8-SDK-003", "S8-TXN-002", "S8-TXN-003", "S8-TXN-004", "S8-PUB-003", "S8-CHK-001", "S8-FSCK-001",
               "S8-OPS-001"],
    "accounting": ["S8-OBS-002"],
    "gc": ["S8-GC-001", "S8-OUL-002", "S8-GC-003"],
    "fsck-planted": ["S8-FSCK-002", "S8-IO-002"],
    "clone-contract": ["S8-CLONE-001"],
    "clone-lifetime": ["S8-CLONE-002"],
    "clone-races": ["S8-CLONE-003"],
}


def build(ctx):
    return nschecks.build(ctx)


def regression(ctx):
    return nschecks.regression(ctx)


def restart_persistence(ctx):
    return nschecks.restart_persistence(ctx)


def namespace_matrix(ctx):
    return nschecks.namespace_matrix(ctx)


def subtree_protection(ctx):
    return nschecks.subtree_protection(ctx)


def link_counts(ctx):
    return nschecks.link_counts(ctx)


def cross_client_freshness(ctx):
    return nschecks.cross_client_freshness(ctx)


def rmdir_race(ctx):
    return nschecks.rmdir_race(ctx)


def listing_isolation(ctx):
    return nschecks.listing_isolation(ctx)


def histories_no_fault(ctx):
    return nschecks.histories_no_fault(ctx)


def histories_kv_faults(ctx):
    return nschecks.histories_kv_faults(ctx)


def histories_coordinator_kill(ctx):
    return nschecks.histories_coordinator_kill(ctx)


def stalled_server(ctx):
    return nschecks.stalled_server(ctx)


def errno_parity(ctx):
    return nschecks.errno_parity(ctx)


def wide_integers(ctx):
    return nschecks.wide_integers(ctx)


def deadline_semantics(ctx):
    return nschecks.deadline_semantics(ctx)


def metrics_contract(ctx):
    return nschecks.metrics_contract(ctx)


def close_to_open(ctx):
    return datachecks.close_to_open(ctx)


def open_unlink(ctx):
    return datachecks.open_unlink(ctx)


def gc_gauges(ctx):
    return datachecks.gc_gauges(ctx)


def session_pause(ctx):
    return datachecks.session_pause(ctx)


def client_crash_cleanup(ctx):
    return datachecks.client_crash_cleanup(ctx)


def gc_pause_safety(ctx):
    return datachecks.gc_pause_safety(ctx)


def publish_visibility(ctx):
    return datachecks.publish_visibility(ctx)


def publish_validation(ctx):
    return datachecks.publish_validation(ctx)


def publish_exactly_once(ctx):
    return datachecks.publish_exactly_once(ctx)


def clone_contract(ctx):
    return clonechecks.clone_contract(ctx)


def clone_lifetime(ctx):
    return clonechecks.clone_lifetime(ctx)


def clone_races(ctx):
    return clonechecks.clone_races(ctx)


def chunk_server_down(ctx):
    return datachecks.chunk_server_down(ctx)


def fsck_clean(ctx):
    return datachecks.fsck_clean(ctx)


def fsck_planted(ctx):
    return datachecks.fsck_planted(ctx)


def damaged_replicas(ctx):
    return datachecks.damaged_replicas(ctx)


def capacity_accounting(ctx):
    return datachecks.capacity_accounting(ctx)
