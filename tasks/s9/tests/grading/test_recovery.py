# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The recovery and reuse assertions accept the record of a correct system and reject typical wrong ones."""
import json
import os
import random
import signal
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import cluster
import local_checks
import oracle
import proxies
import scenarios
from common import CHUNK, Clock, Missing, run_predicate
from test_local_assertions import Case

NODES = ("n01", "n02", "n03", "n04")
ROOTS = {label: label[1] * 64 for label in ("r1", "r2", "r3", "r5")}


def transfer(src, digest, t0, dst="origin", **changes):
    return dict(dict(src=src, dst=dst, digest=digest, t0=t0, t1=t0 + .2, method="GET", path=f"/v1/chunks/{digest}",
                     status=200, complete=True, body_bytes=CHUNK, body_sha256=digest, injected=None, corrupted=False), **changes)


def release(label, chunks):
    return dict(root=ROOTS[label], chunks=chunks, total_bytes=CHUNK * len(chunks), files={"f": 5}, sha256={"f": label})


def load(label):
    return {"open": {"ok": True, "root": ROOTS[label]},
            "stream": {"ok": True, "files": {"f": {"length": 5, "received": 5, "sha256": label}}}}


def rollout(number, label, t, end, canary=None, soak=30, report=None, abort=None, previous=None):
    """A rollout accepted at `t` that ended at `end`, completed or after an operator abort."""
    state = "rolled_back" if abort else "completed"
    response = dict(id=f"roll-{number}", model="sim-local", version=label, root=ROOTS[label],
                    strategy="canary" if canary else "all", canary=canary or list(NODES[:2]), soak_seconds=soak,
                    created_ms=1000 + number, previous_root=dict.fromkeys(NODES, ROOTS.get(previous)))
    return dict(label=label, id=response["id"], root=ROOTS[label], status=201, t_send=t - .1, t_ack=t, response=response,
                request={"soak_seconds": soak} if canary else {"strategy": "all"}, terminal=state, terminal_t=end,
                final=dict(response, state=state, nodes=[dict(id=n, state="active", active=True) for n in NODES]),
                reports=[dict(node=n, status=200, healthy=True, t_sent=report) for n in canary] if report else [],
                abort=dict(status=202, t_send=abort, t_ack=abort + .1) if abort else None)


def deliveries(info, kind, *attempts):
    """The webhook records of one event. `attempts` are pairs of time and answer."""
    event = dict(schema="bramble-event-v1", event_id=f"{info['id']}/{kind}", type="rollout." + kind, cluster_id="s9",
                 time_ms=1, model="sim-local", root=info["root"], rollout=info["id"], node=None, detail={})
    return [dict(t=t, status=status, raw=json.dumps(event), event=dict(event)) for t, status in attempts]


def controller_plan():
    rollouts = _, second, third, last = [
        rollout(1, "r1", 1, 5), rollout(2, "r2", 10, 45, ["n01"], 8, report=20, previous="r1"),
        rollout(3, "r3", 50, 62, ["n03"], 5, abort=55, previous="r2"),
        rollout(4, "r1", 67, 74, ["n02"], 5, abort=70, previous="r2")]

    def outage(t, moment, **more):
        listed = [dict(x["response"], state=x["terminal"] if x["terminal_t"] <= t else "distributing",
                       nodes=x["final"]["nodes"]) for x in rollouts if x["t_ack"] <= t]
        return dict(t=t, moment=moment, restart=dict(t_launch=t + 3, t_ready=t + 3.5),
                    list=dict(status=200, rollouts=listed), **more)

    def status(info, t, state):
        return dict(rollout=info["id"], status=200, t_done=t, body=dict(root=info["root"], state=state, nodes=[]))
    served = {n: dict(by_name=load("r1"), active=load("r1"), leases=200, chunk=dict(ok=True)) for n in NODES}
    return {"controller-crash": dict(
        nodes=list(NODES), cluster_id="s9", t_end=90, rollouts=rollouts,
        releases={"r1": release("r1", ["a1"]), "r2": release("r2", ["b1", "b2"]), "r3": release("r3", ["c1"])},
        egress=[transfer("n01", "b1", 14), transfer("n01", "b2", 15), transfer("n03", "c1", 51)],
        fabric=[transfer(n, d, 29, "n01") for n in NODES[1:] for d in ("b1", "b2")],
        dirs={n: {ROOTS["r2"]: dict(verified=True, first_t=18 if n == "n01" else 40)} for n in NODES},
        active=[dict(node=n, root=ROOTS["r2"], t=19 if n == "n01" else 41) for n in NODES],
        controller=[status(second, 28.1, "distributing"), status(second, 45, "completed"),
                    status(third, 62, "rolled_back"), status(last, 74, "rolled_back")],
        webhook=[*deliveries(second, "started", (10.1, 503), (13.6, 503), (23.6, 204)),
                 *deliveries(second, "canary_passed", (28.2, 204)), *deliveries(second, "completed", (45.1, 204)),
                 *deliveries(third, "started", (50.1, 204)), *deliveries(third, "aborted", (58.6, 204)),
                 *deliveries(third, "rolled_back", (62.1, 204)), *deliveries(last, "started", (67.1, 204)),
                 *deliveries(last, "aborted", (70.2, 204)), *deliveries(last, "rolled_back", (74.1, 204))],
        probes=dict(controller_crash=dict(
            repeated=[], race=[dict(status=201, code=None, id="roll-4"),
                               *(dict(status=409, code="ROLLOUT_ACTIVE", id=None) for _ in range(3))],
            outages=[outage(10.2, "right after a 201"), outage(20.3, "right after the canary report"),
                     outage(32, "in the bulk phase", nodes=served), outage(55.2, "right after the 202 of an abort"),
                     outage(63, "between two rollouts")])))}


class ControllerCrashTests(Case):
    def setUp(self):
        self.plans = controller_plan()

    def each(self, check, *changes, status="FAIL"):
        """Every change is made to the observations of the plan and to its probe."""
        def apply(change):
            def changed(plans):
                obs = plans["controller-crash"]
                change(obs, obs["probes"]["controller_crash"])
            return changed
        for change in changes:
            self.rejects(check, self.plans, apply(change), status)

    def test_state(self):
        check = local_checks.controller_state
        self.accepts(check, self.plans)
        self.each(
            check,
            lambda obs, p: p["outages"][0]["list"].update(rollouts=[]),  # state in memory
            lambda obs, p: p["outages"][3]["list"]["rollouts"].pop(),
            lambda obs, p: p["outages"][1]["list"]["rollouts"][1].update(created_ms=7),
            lambda obs, p: p["outages"][4]["list"]["rollouts"][0].update(state="distributing"),
            lambda obs, p: p["outages"][4]["list"]["rollouts"][1].update(nodes=[]),
            lambda obs, p: p.update(repeated=["canary report"]),
            lambda obs, p: p.update(repeated=["abort"]),
            lambda obs, p: obs["fabric"][0].update(t0=27.9),  # the bulk phase began with the restart
            lambda obs, p: obs["fabric"].append(transfer("n01", "c1", 52, "n03")),
            lambda obs, p: p["race"][1].update(status=201, code=None, id="roll-5"),
            lambda obs, p: p["race"][1].update(status=500, code="INTERNAL"),
            lambda obs, p: obs["rollouts"][3].update(id="roll-1"),
            lambda obs, p: obs["rollouts"][3]["response"].update(previous_root={}),
            lambda obs, p: obs["rollouts"][3].update(terminal="completed"))
        self.each(check, lambda obs, p: p["outages"].pop(), status="INCONCLUSIVE")

    def test_outage(self):
        check = local_checks.controller_outage
        self.accepts(check, self.plans)
        # A node may have activated r2 before the kill.
        self.plans["controller-crash"]["probes"]["controller_crash"]["outages"][2]["nodes"]["n01"]["active"] = load("r2")
        self.accepts(check, self.plans)

        def node(p):
            return p["outages"][2]["nodes"]["n04"]
        self.each(
            check,
            lambda obs, p: node(p).update(active={"open": {"ok": False, "code": "DAEMON_UNAVAILABLE"}}),
            lambda obs, p: node(p).update(by_name=load("r2")),
            lambda obs, p: node(p).update(leases=0),
            lambda obs, p: node(p)["chunk"].update(ok=False),
            # The restarted controller has forgotten who holds which chunk.
            lambda obs, p: obs.update(egress=obs["egress"] + [transfer(n, d, 37) for n in NODES[2:] for d in ("b1", "b2")]),
            lambda obs, p: obs["fabric"].append(transfer("n03", "b1", 38, "n01")),  # verified before the kill
            lambda obs, p: obs["egress"].append(transfer("n03", "b1", 46)),
            lambda obs, p: obs["rollouts"][1].update(terminal="rolled_back"),
            lambda obs, p: obs["dirs"]["n04"].clear())
        self.each(check, lambda obs, p: p["outages"][2].pop("nodes"), status="INCONCLUSIVE")

    def test_events(self):
        check = local_checks.event_durability
        self.accepts(check, self.plans)

        def renamed(obs, index):
            row = obs["webhook"][index]
            row["event"]["event_id"] += "-again"
            row["raw"] = json.dumps(row["event"])
        self.each(
            check,
            lambda obs, p: renamed(obs, 2),  # each controller process makes an event of its own
            lambda obs, p: obs["webhook"][3]["event"].update(event_id="roll-2/started"),
            lambda obs, p: obs["webhook"][6]["event"].update(root=ROOTS["r1"]),
            lambda obs, p: obs["webhook"][2]["event"].update(root=ROOTS["r3"]),
            lambda obs, p: obs["webhook"][0]["event"].update(rollout="unknown"),
            lambda obs, p: obs["webhook"].pop(6),  # the kill came between the 202 and the delivery
            lambda obs, p: obs["webhook"][6].update(t=74),  # an exponential delay that a restart does not shorten
            lambda obs, p: obs["webhook"][3].update(t=19),
            lambda obs, p: obs["webhook"][0]["event"].update(cluster_id="other"))

        def early(obs, p):
            obs["webhook"][0].update(status=204)
            obs["webhook"][6].update(t=55.15)
        self.each(check, early, status="INCONCLUSIVE")


def left(*labels):
    """What a node keeps after an abandoned download, with these releases published."""
    return dict(before=900, after=4096, status=200, releases=[dict(root=ROOTS[x], state="published") for x in labels])


def cleanup(t):
    return dict(at_abort=[], samples=[dict(t=t + dt, status=200, states=[], files=[]) for dt in (9.9, 10.0)])


def abort_plan():
    """The operator aborts r2 while three running nodes hold a part of it."""
    dirs = {n: {ROOTS["r1"]: dict(verified=True, first_t=4)} for n in NODES}
    dirs["n01"][ROOTS["r2"]] = dict(verified=True, first_t=14)
    return {"abort": dict(
        nodes=list(NODES), dirs=dirs, releases={"r1": release("r1", ["a1"]), "r2": release("r2", ["o1", "o2", "o3"])},
        rollouts=[rollout(1, "r1", 1, 5), rollout(2, "r2", 10, 23, ["n01"], 3, report=15, abort=22, previous="r1")],
        probes=dict(leftovers={n: left("r1") for n in NODES[1:]}, cleanup={n: cleanup(23) for n in NODES[1:]}))}


def reuse_plan():
    shared, new = ["s1", "s2"], ["w", "x", "y"]
    old, second, fifth = rollouts = [rollout(1, "r1", 1, 5), rollout(2, "r2", 10, 20, abort=15, previous="r1"),
                                     rollout(3, "r5", 30, 50, previous="r1")]

    def published(changes=()):
        return dict(verified=True, first_t=4, gone_t=None, changes=list(changes))
    dirs = {n: {old["root"]: published(), fifth["root"]: published()} for n in NODES}
    # The sampling may catch the evaluator between the damage and the old modification time.
    dirs["n02"][old["root"]] = published([dict(before=[1], after=[2]), dict(before=[2], after=[1])])
    return {"reuse": dict(
        nodes=list(NODES), t_end=90, rollouts=rollouts, dirs=dirs,
        releases={"r1": release("r1", shared), "r2": release("r2", ["o1", "o2", "o3"]), "r5": release("r5", shared + new)},
        egress=[transfer("n04", "o1", 11), *(transfer("n01", d, 31) for d in new)],
        fabric=[*(transfer(n, d, 33, "n01") for n in NODES[1:] for d in new), transfer("n02", "s1", 34, "n01")],
        usage=[dict(node="n04", bytes=8 * CHUNK)],
        daemon_releases=[dict(node="n04", root=root, t=t, body={"state": "downloading"})
                         for root, t in ((second["root"], 12), (fifth["root"], 35))],
        probes=dict(reuse=dict(
            tight="n04", damaged="n02", capacity=8 * CHUNK, digest="s1", twice="w", new_bytes=3 * CHUNK,
            kill=dict(t=15, listener_down=True), restart=dict(t_launch=18, t_ready=19),
            before=dict(digest="s1", status=404, ok=False), after=dict(digest="s1", status=200, ok=True)),
            leftovers={"n04": left("r1", "r5")}, cleanup={"n04": cleanup(20)}))}


class ReuseTests(Case):
    def setUp(self):
        self.plans = {**abort_plan(), **reuse_plan()}

    def each(self, check, *changes, status="FAIL"):
        def apply(change):
            return lambda plans: change(plans["reuse"], plans["reuse"]["probes"]["reuse"])
        for change in changes:
            self.rejects(check, self.plans, apply(change), status)

    def test_abandoned_download_of_a_running_node(self):
        check = local_checks.abandoned_download
        # A node that had published r2 before it heard of the abort holds a release that is evicted when space is needed.
        self.plans["abort"]["dirs"]["n02"][ROOTS["r2"]] = dict(verified=True, first_t=22.1)
        self.plans["abort"]["probes"]["leftovers"]["n02"] = left("r1", "r2")
        self.plans["abort"]["probes"]["leftovers"]["n03"]["releases"].append(dict(root=ROOTS["r2"], state="failed"))
        self.accepts(check, self.plans)

        def on(plans):
            return plans["abort"]["probes"]["leftovers"]["n04"]
        for change in (
                lambda plans: on(plans).update(after=4 * CHUNK),  # only a restart removes the partial data
                lambda plans: plans["abort"]["probes"]["cleanup"]["n04"]["samples"][-1].update(files=[{"bytes": 1}]),
                lambda plans: plans["abort"]["probes"]["cleanup"]["n04"]["samples"][-1].update(states=["downloading"]),
                lambda plans: on(plans)["releases"].append(dict(root=ROOTS["r2"], state="downloading")),
                lambda plans: on(plans).update(status=0, releases=None),
                lambda plans: plans["abort"]["rollouts"][1].update(terminal="completed")):
            self.rejects(check, self.plans, change)
        for change in (
                lambda plans: plans["abort"]["rollouts"][1].update(abort=None, terminal="completed"),  # too early to abort it
                lambda plans: plans["abort"]["probes"].pop("leftovers"),
                lambda plans: plans["abort"]["probes"]["cleanup"]["n03"]["samples"].pop(),
                lambda plans: plans["abort"]["probes"]["cleanup"]["n03"]["samples"][-1].update(t=35),
                lambda plans: [entry.update({ROOTS["r2"]: dict(verified=True)}) for entry in plans["abort"]["dirs"].values()]):
            self.rejects(check, self.plans, change, "INCONCLUSIVE")

    def test_abandoned_download_of_a_killed_node(self):
        check = local_checks.abandoned_download
        self.accepts(check, self.plans)

        def on(obs):
            return obs["probes"]["leftovers"]["n04"]
        self.each(
            check,
            lambda obs, p: obs["daemon_releases"][1]["body"].update(state="blocked", blocked_reason="NO_SPACE"),
            lambda obs, p: on(obs)["releases"].append(dict(root=ROOTS["r2"], state="downloading")),
            lambda obs, p: on(obs).update(after=5 * CHUNK),
            lambda obs, p: obs["usage"][0].update(bytes=10 * CHUNK),
            lambda obs, p: obs["dirs"]["n04"][ROOTS["r1"]].update(gone_t=36),
            lambda obs, p: obs["dirs"]["n04"].pop(ROOTS["r5"]),
            lambda obs, p: obs["egress"].append(transfer("n04", "o2", 21)),
            lambda obs, p: obs["rollouts"][1].update(terminal="completed"),
            lambda obs, p: obs.update(fatal="n04 reports r5 as blocked"))
        self.each(check, lambda obs, p: p.pop("kill"), status="INCONCLUSIVE")

        # A daemon restarted after the rollback has its own ten seconds.
        obs = self.plans["reuse"]
        obs["probes"]["reuse"]["restart"] = dict(t_launch=23, t_ready=24)
        obs["probes"]["cleanup"]["n04"] = cleanup(23)
        obs["probes"]["cleanup"]["n04"]["samples"][0].update(files=[{"bytes": 1}])
        self.accepts(check, self.plans)
        self.each(check, lambda obs, p: obs["probes"]["cleanup"]["n04"]["samples"][-1].update(files=[{"bytes": 1}]))

    def test_content_reuse(self):
        check = local_checks.content_reuse
        self.accepts(check, self.plans)
        self.each(
            check,
            lambda obs, p: obs["fabric"].append(transfer("n03", "s2", 35, "n01")),
            lambda obs, p: obs["fabric"].append(transfer("n03", "w", 35, "n01")),  # one request per place in the release
            lambda obs, p: obs["egress"].append(transfer("n03", None, 35, path="/files/layers-00.bin", body_bytes=3 * CHUNK)),
            lambda obs, p: obs["dirs"]["n02"][ROOTS["r5"]].update(verified=False),  # a link to the damaged file
            lambda obs, p: obs["dirs"]["n03"][ROOTS["r1"]].update(changes=[dict(before=[1], after=[2])]),
            lambda obs, p: p["before"].update(status=200),  # sent without looking at the bytes
            lambda obs, p: p["after"].update(status=404, ok=False),  # knows only the damaged copy
            lambda obs, p: p.pop("after"))
        # The plan ended before the evaluator chose its nodes.
        self.each(check, lambda obs, p: obs.update(fatal="r1 was not published", probes={}))
        # A tight node that never gets its room back fails S9-EVC-003 alone.
        reuse = self.plans["reuse"]
        reuse.update(fatal="n04 reports r5 as blocked")
        reuse["dirs"]["n04"].pop(ROOTS["r5"])
        self.accepts(check, self.plans)

    def test_release_and_capacity(self):
        """r5 holds every chunk of r1 in another place. The tight node fits both, but not a part of r2 as well."""
        old = oracle.local_release(bytes(32), "r1")
        run = SimpleNamespace(ctx=SimpleNamespace(nonce=bytes(32)), seed=1, releases={"r1": old})
        twice = b"\x01" * CHUNK
        new = scenarios.reuse_release(run, twice)
        self.assertLess(old.digest_set(), new.digest_set())
        for digest, place in old.chunks.items():
            self.assertNotEqual(new.chunks[digest][:2], place[:2])
        self.assertEqual(sum(data[i:i + CHUNK] == twice for data in new.files.values() for i in range(0, len(data), CHUNK)), 2)
        (node, capacity), = scenarios.reuse_capacities(random.Random(1)).items()
        self.assertIn(node, scenarios.NODES)
        needed = old.total_bytes + new.total_bytes
        self.assertLessEqual(needed, capacity)
        self.assertGreater(needed + .40 * scenarios.SIZES["r2"], capacity + local_checks.BURST)
        self.assertLessEqual(old.total_bytes + scenarios.SIZES["r2"], capacity)


class QuarantineTests(unittest.TestCase):
    def judge(self, received, asked, held=True):
        corrupt = transfer("n02", "b1", received - .2, "n03", corrupted=True, body_sha256="bad")
        obs = {"probes": {"crash": {"target": "n02", "corrupt": "n03",
                                     "kills": [dict(t=t, listener_down=True) for t in (10, 20)],
                                     "restarts": [dict(t_launch=t+2, t_ready=t+3) for t in (10, 20)]}},
               "releases": {"r2": release("r2", ["b1", "b2"]), "r3": release("r3", ["c1"])},
               "dirs": {"n03": {ROOTS["r2"]: dict(first_t=3, verified=held)}},
               "fabric": [corrupt, transfer("n02", "b2", asked, "n03"), transfer("n02", "b2", 40, "n04"),
                          transfer("n01", "b2", 40, "n03")]}
        return run_predicate(local_checks.quarantine_across_restarts, obs)

    def test_quarantine_outlives_the_process(self):
        self.assertEqual(self.judge(5, 6)[0], "PASS")
        self.assertEqual(self.judge(5, 6)[1]["kills_after"], 2)
        self.assertEqual(self.judge(5, 400)[0], "PASS")
        for asked in (8, 15, 90):  # in the same process, after the first restart and in the next rollout
            self.assertEqual(self.judge(5, asked)[0], "FAIL")
        # A daemon that was killed right after the corrupt body need not remember it.
        self.assertEqual(self.judge(9, 15)[0], "INCONCLUSIVE")
        self.assertEqual(self.judge(21, 22)[0], "INCONCLUSIVE")  # after both kills
        self.assertEqual(self.judge(5, 6, held=False)[0], "INCONCLUSIVE")


class EvaluatorTests(unittest.TestCase):
    def test_leftovers_are_the_bytes_outside_releases(self):
        with tempfile.TemporaryDirectory() as cache:
            for name, size in (("releases/r/file", 7), ("staging/r/file", 5), ("state.json", 2)):
                os.makedirs(os.path.dirname(os.path.join(cache, name)), exist_ok=True)
                with open(os.path.join(cache, name), "wb") as handle:
                    handle.write(bytes(size))
            run = SimpleNamespace(cluster=SimpleNamespace(cache={"n01": cache}, node="http://{}".format))
            with patch.object(scenarios, "call", return_value=(200, b'{"releases": []}', {})) as asked:
                self.assertEqual(scenarios.leftovers(run, {"n01": 1}),
                                 {"n01": {"before": 1, "after": 7, "status": 200, "releases": []}})
            asked.assert_called_once_with("GET", "http://n01/v1/releases", timeout=10)

    def test_restart_on_a_damaged_release(self):
        with tempfile.TemporaryDirectory() as cache:
            os.makedirs(os.path.join(cache, "releases", "R"))
            path, stopped = os.path.join(cache, "releases", "R", "file"), []
            run = SimpleNamespace(
                releases={"r2": SimpleNamespace(root="R", files={"file": b"data"})}, clock=SimpleNamespace(now=lambda: 99.0),
                obs={"rollouts": [{"terminal_t": 30.0}], "probes": {"corrupt": {"applied": True, "file": "file"}}},
                cluster=SimpleNamespace(cache={"n01": cache}, node="http://{}".format, kill=lambda node: {"t": 90.0},
                                        start=lambda node: {"t_launch": 92.1, "t_ready": 93.0}, terminate=stopped.append))
            for data, intact in ((b"dada", False), (b"data", True), (None, False)):
                if data is None:
                    os.unlink(path)
                else:
                    with open(path, "wb") as handle:
                        handle.write(data)
                with patch.object(scenarios, "call", return_value=(200, b'{"releases": []}', {})):
                    got = scenarios.damaged_restart_probe(run, "n01", "r2")
                self.assertEqual((got["root"], got["status"], got["releases"], got["intact"]), ("R", 200, [], intact))
            self.assertEqual(stopped, ["n01"] * 3)
            run.obs["probes"]["corrupt"]["applied"] = False
            with self.assertRaises(Missing):
                scenarios.damaged_restart_probe(run, "n01", "r2")

    def test_first_peer_of_a_node_is_corrupt(self):
        faults = proxies.Faults()
        self.assertFalse(faults.corrupts("n01", "n03"))
        faults.corrupt_src = "n01"
        self.assertEqual([faults.corrupts(*pair) for pair in
                          (("n02", "n03"), ("n01", "n04"), ("n01", "n03"), ("n01", "n04"), ("n02", "n04"))],
                         [False, True, False, True, False])

    def test_webhook_refuses_until_told_otherwise(self):
        webhook = proxies.Webhook(Clock())
        self.addCleanup(webhook.close)

        def post(kind):
            return cluster.call("POST", f"http://127.0.0.1:{webhook.port}/events", {"type": kind})[0]
        webhook.refusing = True
        self.assertEqual([post("rollout.started"), post("rollout.started"), post("rollout.completed")], [503] * 3)
        webhook.refusing = False
        self.assertEqual(post("rollout.started"), 204)
        self.assertEqual([row["status"] for row in webhook.snapshot()], [503, 503, 503, 204])

    def test_budget_of_a_rollout_ends_with_the_next_one(self):
        obs = {"rollouts": [rollout(1, "r1", 10, 20), rollout(2, "r2", 30, 40)], "t_end": 200}
        self.assertEqual(local_checks.window(obs, "r1"), (9.5, obs["rollouts"][1]["t_send"]))
        self.assertEqual(local_checks.window(obs, "r2"), (29.5, 100))

    def test_controller_is_killed_and_restarted_in_its_role(self):
        c = cluster.Cluster.__new__(cluster.Cluster)
        c.clock, c.build, c.env, c.extra = SimpleNamespace(now=lambda: 3.0), "/build", {}, {}
        c.controller_port, c.listen, c.inventory_path = 17001, {"n01": 18001}, "inventory.json"
        self.assertEqual(c.component("n01"), (18001, "http://127.0.0.1:18001", ["--role", "node", "--node", "n01"]))
        asked = []
        with patch.object(c, "pid", return_value=4242), patch.object(c, "listening", side_effect=asked.append), \
                patch.object(os, "kill") as kill:
            self.assertEqual(c.kill("controller"), {"t": 3.0, "pid": 4242, "listener_down": True})
        kill.assert_called_once_with(4242, signal.SIGKILL)
        self.assertEqual(asked, [17001])
        with tempfile.TemporaryDirectory() as c.logs, patch.object(cluster.subprocess, "Popen") as popen, \
                patch.object(cluster, "sample_get", return_value=(200, b'{"ready": true}', {})) as get:
            self.assertEqual(c.start("controller"), {"t_launch": 3.0, "t_ready": 3.0})
        self.assertEqual(popen.call_args.args[0], ["bash", "deploy.sh", "--inventory", "inventory.json", "--role", "controller"])
        get.assert_called_once_with("http://127.0.0.1:17001/healthz", timeout=1)
        self.assertIs(c.extra["controller"], popen.return_value)


if __name__ == "__main__":
    unittest.main()
