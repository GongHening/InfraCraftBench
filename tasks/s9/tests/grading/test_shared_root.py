# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Regression fixtures for the actual local gate. No participant or deployment."""
import copy
import unittest
from types import SimpleNamespace

from common import run_predicate, sha256_hex
from local_checks import shared_root
from oracle import Release
from shared_root import verify_canaries, verify_warmup


def observation():
    ids = ["one", "both", "three", "last"]
    groups = {"A": ids[:2], "B": ids[1:3]}
    labels = {"P": ("alpha", "v1"), "Q": ("beta", "v1"), "A": ("alpha", "v2"), "B": ("beta", "rc")}
    data = {k: Release(*pair, [("f", bytes(k if k != "B" else "A", "ascii") * 100)])
            for k, pair in labels.items()}
    root = data["A"].root
    obs = {"nodes": ids, "rollouts": [], "uploads": {}, "releases": {}, "egress": [], "fabric": [],
           "dirs": {n: {d.root: {"verified": True, "gone_t": None, "changes": []} for d in data.values()} for n in ids}}
    probes = obs["probes"] = {"shared": {
        "order": ids, "loads": {}, "samples": [],
        "kill": {"node": "both", "pid": 42, "listener_down": True, "t": 8},
        "restart": {"node": "both", "t_launch": 14, "t_ready": 15},
        "paths": {n: {k: f"/{n}/releases/{d.root}" for k, d in data.items()} for n in ids},
        "manifests": {k: {"status": 200, "equal": True} for k in ("A", "B", "root")},
        "manifest_sha256": {k: sha256_hex(d.v2_bytes) for k, d in data.items()},
    }}
    p = probes["shared"]

    def load(n, k, active=True):
        d = data[k]
        return {"node": n, "label": k, "active": active, "open": {"ok": True, "root": d.root},
                "identity": {"ok": True, "model": d.model, "version": d.version,
                             "manifest": data["A" if k == "B" else k].manifest},
                "stream": {"ok": True, "files": {"f": {"length": 100, "received": 100,
                                                      "sha256": sha256_hex(d.files["f"])}}}}

    def status(k, state):
        prev = data["P" if k == "A" else "Q"].root
        nodes = []
        for n in ids:
            canary = n in groups[k]
            active = state == "completed" or (canary and state in ("soaking", "aborting"))
            node_state = "active" if active else "rolled_back" if state == "rolled_back" else "pending"
            nodes.append({"id": n, "role": "canary" if canary else "bulk", "active": active,
                          "state": node_state, "bytes": 100 if active else 0})
        return {"id": "r-" + k, "root": root, "model": data[k].model, "version": data[k].version, "nodes": nodes,
                "previous_root": {n: prev for n in ids}, "canary": groups[k], "soak_seconds": 3, "state": state}

    for index, (k, d) in enumerate(data.items()):
        obs["uploads"][k] = {"body": {"root": d.root, "model": d.model, "version": d.version}}
        obs["releases"][k] = {"root": d.root, "total_bytes": 100, "chunks": list(d.chunks),
                              "files": {"f": 100}, "sha256": {"f": sha256_hex(d.files["f"])}}
        info = {"id": "r-" + k, "label": k, "root": d.root, "t_send": index, "t_ack": index + .1, "reports": [],
                "request": {"model": d.model, "version": d.version, "soak_seconds": 3}}
        if k in ("P", "Q"):
            info["request"] = {"model": d.model, "version": d.version, "strategy": "all"}
            nodes = {n: {"active": {"root": d.root}, "published": True} for n in ids}
            info.update(terminal="completed", terminal_t=index + .2, warmup={"end": index + .3, "nodes": nodes})
        if k in groups:
            info["response"] = status(k, "canary")
            for active in (True, False):
                p["loads"][f"overlap-{k}-{active}"] = load("both", k, active)
        if k == "A":
            info["abort"] = {"status": 202, "t_send": 8.5, "t_ack": 9, "body": status("A", "aborting")}
        if k == "B":
            info["reports"] = [{"node": n, "t_sent": t, "t_ack": t + .1, "healthy": True, "status": 200,
                                "body": {"accepted": True}, "probe": load(n, "B")}
                               for n, t in zip(groups["B"], (17, 18))]
        obs["rollouts"].append(info)
    digest = next(iter(data["A"].chunks))
    for n, t in zip(ids, (2.3, 3.5, 4, 22)):
        obs["dirs"][n][root]["first_t"] = t + .05
        transfer = {"t0": t, "src": n, "node_header": n, "method": "GET", "status": 200, "path": "/v1/chunks/" + digest,
                    "digest": digest, "body_bytes": 100, "body_sha256": digest, "complete": True}
        obs["egress" if n == "one" else "fabric"].append(transfer)
        for k in ("P", "B"):
            p["loads"][f"final-{n}-{k}"] = load(n, k)
    for phase, t in (("warm", 1.5), ("overlap", 5), ("down", 10), ("rollback", 16), ("bulk", 23), ("tail", 84)):
        row = {"phase": phase, "t": t, "end": t + .1, "status": {}, "nodes": {}}
        if phase != "down":
            row["files"] = {n: {name: [1, i, 100, 5] for i, name in enumerate((".", "MANIFEST.json", "f"))}
                            if phase != "warm" and (n != "last" or t >= 23) else None for n in ids}
        for k, prev in (("A", "P"), ("B", "Q")):
            if phase != "warm":
                state = "soaking"
                if k == "A" and t >= 10:
                    state = "aborting" if t == 10 else "rolled_back"
                if k == "B" and t >= 23:
                    state = "completed"
                row["status"][k] = status(k, state)
            for n in ids:
                use_r = n in groups[k] and 5 <= t < 10 if k == "A" else n in groups[k] and t >= 5 or t >= 23
                key = k if use_r else prev
                doc = {"model": data[key].model, "version": data[key].version, "root": data[key].root,
                       "previous_root": data[prev].root, "path": p["paths"][n][key]}
                row["nodes"].setdefault(n, {})[k] = {"http_error": 0} if t == 10 and n == "both" else doc
        set_times(row, t)
        p["samples"].append(row)
    return obs


def set_times(row, t):
    row.update(t=t, end=t + .1, status_t={k: t + .01 for k in row["status"]},
               active_t={n: {k: t + .08 for k in pair} for n, pair in row["nodes"].items()})


class SharedRootTests(unittest.TestCase):
    def outcome(self, obs):
        return run_predicate(shared_root, SimpleNamespace(local={(1, "shared-root"): obs}), 1)

    def test_independent_aliases(self):
        result, detail = self.outcome(observation())
        self.assertEqual(result, "PASS", detail)

    def test_measure_each_warmup(self):
        for index in (0, 1):
            with self.subTest(index=index):
                obs = observation()
                info = obs["rollouts"][index]
                info["terminal_t"] = info["t_ack"] + 121
                info["warmup"]["end"] = info["terminal_t"] + 3
                result, detail = run_predicate(verify_warmup, info, info["root"], obs["nodes"])
                self.assertEqual(result, "PASS", detail)
                self.assertAlmostEqual(detail, 124)
                info["terminal"] = "failed"
                self.assertEqual(run_predicate(verify_warmup, info, info["root"], obs["nodes"])[0], "FAIL")

    def test_missing_warmup_evidence(self):
        obs = observation()
        del obs["rollouts"][0]["warmup"]
        self.assertEqual(self.outcome(obs)[0], "INCONCLUSIVE")

    def test_concurrent_canary_measurements(self):
        info = {"A": {"t_ack": 3}, "B": {"t_ack": 13}}
        groups = {"A": ["one", "both"], "B": ["both", "three"]}
        published = {"one": 193, "both": 92, "three": 103}
        seen = {("A", "one"): 192, ("A", "both"): 93, ("B", "both"): 100, ("B", "three"): 203}
        result, detail = run_predicate(verify_canaries, info, groups, published, seen)
        self.assertEqual(result, "PASS", detail)
        self.assertEqual(detail, {"shared_canary_a_s": 190, "shared_canary_b_s": 190})
        del seen["B", "both"]
        self.assertEqual(run_predicate(verify_canaries, info, groups, published, seen)[0], "FAIL")

    def test_slow_rollback_and_bulk_still_check_identity(self):
        obs = observation()
        rows = obs["probes"]["shared"]["samples"]
        for report in obs["rollouts"][-1]["reports"]:
            report["t_sent"] += 100
            report["t_ack"] += 100
        obs["fabric"][-1]["t0"] += 200
        root = obs["releases"]["A"]["root"]
        obs["dirs"]["last"][root]["first_t"] += 200
        for row, t in zip(rows[3:], (116, 223, 284)):
            set_times(row, t)
        result, detail = self.outcome(obs)
        self.assertEqual(result, "PASS", detail)
        self.assertAlmostEqual(detail["shared_rollback_s"], 107.1)
        self.assertAlmostEqual(detail["shared_bulk_s"], 105)
        rows[3]["nodes"]["both"]["B"]["previous_root"] = "wrong"
        self.assertEqual(self.outcome(obs)[0], "FAIL")

    def test_controller_uses_independent_observation_times(self):
        for t, expected in ((21.5, "FAIL"), (22.5, "PASS")):
            with self.subTest(t=t):
                obs = observation()
                rows = obs["probes"]["shared"]["samples"]
                # The controller claims completion. The last node is still on Q
                # in this poll and first observed on R at t=23.08.
                early = copy.deepcopy(rows[4])
                del early["files"]
                early["nodes"]["last"]["B"] = rows[3]["nodes"]["last"]["B"]
                set_times(early, t)
                rows.insert(4, early)
                result, detail = self.outcome(obs)
                self.assertEqual(result, expected, detail)

    def test_published_does_not_mean_active(self):
        obs = observation()
        # A authorized the physical publication on node one. B still uses Q.
        obs["probes"]["shared"]["samples"][1]["status"]["B"]["nodes"][0].update(state="published", bytes=100)
        result, detail = self.outcome(obs)
        self.assertEqual(result, "PASS", detail)

    def test_missing_timing(self):
        obs = observation()
        del obs["probes"]["shared"]["samples"][4]["status_t"]["B"]
        self.assertEqual(self.outcome(obs)[0], "INCONCLUSIVE")

    def test_separate_failures(self):
        cases = {
            "P not published": lambda o, p: o["rollouts"][0]["warmup"]["nodes"]["one"].update(published=False),
            "Q not active": lambda o, p: o["rollouts"][1]["warmup"]["nodes"]["last"]["active"].update(root="wrong"),
            "duplicate": lambda o, p: o["fabric"].append(copy.copy(o["fabric"][0])),
            "missing peer delivery": lambda o, p: o["fabric"].pop(),
            "early bulk": lambda o, p: o["fabric"][-1].update(t0=20.9),
            "pre-B fetch": lambda o, p: o["fabric"][1].update(t0=2.5),
            "one budget per alias": lambda o, p: o["egress"].append(dict(o["egress"][0], digest=None, body_bytes=51)),
            "wrong manifest": lambda o, p: p["manifests"]["B"].update(equal=False),
            "alias lost": lambda o, p: p["loads"]["overlap-B-False"]["identity"].update(version="v2"),
            "missing nodes": lambda o, p: o["rollouts"][-1]["response"].pop("nodes"),
            "duplicate node": lambda o, p: p["samples"][1]["status"]["A"]["nodes"][1].update(id="one"),
            "wrong order": lambda o, p: o["rollouts"][-2]["abort"]["body"]["nodes"].reverse(),
            "wrong role": lambda o, p: p["samples"][1]["status"]["A"]["nodes"][2].update(role="canary"),
            "premature publication": lambda o, p: p["samples"][1]["status"]["B"]["nodes"][3].update(state="published"),
            "A inferred from B": lambda o, p: p["samples"][1]["status"]["A"]["nodes"][2].update(state="active"),
            "B inferred from A": lambda o, p: p["samples"][1]["status"]["B"]["nodes"][0].update(active=True),
            "stale A": lambda o, p: p["samples"][3]["status"]["A"]["nodes"][1].update(state="active", active=True),
            "incomplete B": lambda o, p: p["samples"][4]["status"]["B"]["nodes"][3].update(active=False, state="pending"),
            "controller collision": lambda o, p: o["rollouts"][-1].update(id="r-A"),
            "B rolled back": lambda o, p: p["samples"][3]["status"]["B"].update(state="rolled_back"),
            "wrong previous": lambda o, p: p["samples"][3]["nodes"]["both"]["B"].update(previous_root="wrong"),
            "active before gate": lambda o, p: p["samples"][1]["nodes"]["one"].update(B=p["samples"][4]["nodes"]["one"]["B"]),
            "replaced": lambda o, p: p["samples"][3]["files"]["both"].update(f=[1, 1000, 100, 5]),
            "stale engine": lambda o, p: p["loads"]["final-last-B"]["stream"]["files"]["f"].update(sha256="wrong"),
        }
        for name, mutate in cases.items():
            with self.subTest(name=name):
                obs = observation()
                mutate(obs, obs["probes"]["shared"])
                result, detail = self.outcome(obs)
                self.assertEqual(result, "FAIL", detail)

    def test_no_restart_evidence(self):
        obs = observation()
        del obs["probes"]["shared"]["restart"]
        self.assertEqual(self.outcome(obs)[0], "INCONCLUSIVE")


if __name__ == "__main__":
    unittest.main()
