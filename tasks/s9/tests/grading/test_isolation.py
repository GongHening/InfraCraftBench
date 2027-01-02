# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""One failing part costs only the checks that depend on it. Synthetic captures, no containers."""
import hashlib
import hmac
import json
import os
from pathlib import Path
import queue
import shutil
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import cluster
import grader
import local_checks
import scenarios
import topology_checks
from common import CHUNK, Violation, canonical, run_predicate
from evidence import CAP, NODES, PLANS
from test_rollout_evidence import TESTS, reduce_run, trials
from cache import PowerCache  # found through the import of trials

KEY = bytes(32)
ROLES = ("origin", "controller", *NODES)
CHUNKS = [f"{i:064x}" for i in range(65)]
FILES = {"config.json": 1413, **{f"layers-{i:02}.bin": 3 * CHUNK for i in range(14)}, "tok_embeddings.bin": 22 * CHUNK}
TOTAL = sum(FILES.values())
RELEASE = dict(root="new", model="sim-70b", version="v2", previous_root="old", total_bytes=TOTAL, chunks=CHUNKS,
               files={name: {"bytes": size, "sha256": name} for name, size in FILES.items()})
offset = 0
for info in RELEASE["files"].values():
    count = (info["bytes"] + CHUNK - 1) // CHUNK
    info["chunks"] = CHUNKS[offset:offset+count]
    offset += count
PUBLICATION = (("mkdir", "/releases"), ("mkdir", "/staging"), ("mkdir", "/staging/new"), ("create", "/staging/new/config.json"),
               ("fsyncdir", "/staging/new"), ("rename", "/staging/new", "/releases/new"), ("fsyncdir", "/releases"))


def names(*operations):
    return [dict(zip(("op", "path", "to"), operation)) for operation in operations]


def file_ops():
    rows = []
    for h, (name, size) in enumerate(dict(FILES, **{"MANIFEST.json": 2000}).items(), 1):
        path = "/stage/" + name
        rows.append(dict(op="create", t=101, path=path, h=h, sync=False))
        for offset in range(0, size, CHUNK):
            rows.append(dict(op="write", t=280, path=path, h=h, off=offset, len=min(CHUNK, size-offset), payload=True))
            rows.append(dict(op="fsync", t=280, path=path, h=h))
    rows.append(dict(op="rename", t=289, path="/stage", to="/releases/new"))
    return rows


def transfer(src, dst, digest, t0, **changes):
    return dict(dict(src=src, dst=dst, digest=digest, t0=t0, t1=t0 + .1, status=200, complete=True, injected=None,
                     body_bytes=CHUNK, body_sha256=digest, corrupted=False, throttled=False), **changes)


def make_run(plan):
    loads = [dict(node=n, phase=phase, ok=True, root="new", files={f: {"sha256": f} for f in FILES})
             for phase in ("final", "reread") for n in NODES]
    run = dict(
        plan=plan, seed=91019, case_id=f"{plan}:91019", fatal=None, errors={}, engine_loads=loads,
        rollout=dict(t_post=99, t_ack=100, terminal_t=300, terminal={"state": "completed", "root": "new"}, status=201,
                     response={"root": "new", "strategy": "canary", "canary": ["n01", "n02"], "soak_seconds": 30}),
        canary_reports=[dict(node=n, status=200, healthy=True, t_sent=120, t_ack=120.1,
                             body={"accepted": True}) for n in NODES[:2]],
        topology=dict(nodes=list(NODES), origin_cap=CAP, body_link_cap=125_000_000, cache_bytes=1024**3,
                      roles={r: f"{plan}-{r}" for r in ROLES}),
        completions=[dict(node=n, verified=True, t_published=118 if n in NODES[:2] else 290,
                          t_active=119 if n in NODES[:2] else 291) for n in NODES],
        peer_window=dict(start=99.5, end=360, through=361, by_server=dict.fromkeys(NODES, CHUNK)),
        origin_requests=[transfer("n01", "origin", CHUNKS[0], 110, injected="503" if plan == "origin-errors" else None)],
        fabric_requests=[transfer(NODES[(i + 1) % 24], n, CHUNKS[i], 150 + i) for i, n in enumerate(NODES)],
        origin_bins=[{"bin": 11000, "bytes": CHUNK}], requests_until=361, process_events=[], agent_checks=[],
        daemon_states=[], fs_events=[], fs_events_lost=None, active_samples=[],
        node_ingress=[dict(node=n, bytes=TOTAL) for n in NODES])
    if plan == "skew":
        run["skew"] = dict(alternate_root="other", responses=[200, 201, 200, 200, 200], seal={"root": "other"},
                           by_name=True, by_old_root=True)
    if plan == "hostile":
        run["hostile"] = dict(corrupt="n09", slow=["n10", "n11", "n12"])
        run["fabric_requests"].append(transfer("n03", "n09", CHUNKS[1], 160, corrupted=True, body_sha256="bad"))
    if plan == "crash":
        targets = ["n05", "n06", "n07"]
        run["crash"] = dict(targets=targets, power_loss="n05", cuts=[], final_cut=dict(
            node="n05", t=301, t_ready=305, active=dict(node="n05", t=305, status=200, root="new"), names=names(*PUBLICATION),
            file_ops=file_ops(),
            cut=dict(target_process_exited=True, pre_cut={"crashes": 1}, post_cut={"crashes": 2, "dirty_bytes": 0})))
        run["active_samples"] = [dict(node="n05", t=t, status=status, root=root) for t, status, root in
                                 ((290, 200, "old"), (303, 0, None), (306, 200, "new"))]
        for node in targets:
            run["process_events"].append(dict(node=node, action="start", t=10))
            for ordinal, (t, share) in enumerate(((170, .31), (220, .71)), 1):
                cut = dict(node=node, ordinal=ordinal, t=t, proxy_bytes=share * TOTAL)
                if node == "n05" and ordinal == 1:
                    cut["cut"] = dict(target_process_exited=True, t_armed=t - 2, pre_cut={"crashes": 0},
                                      post_cut={"crashes": 1, "dirty_bytes": 0})
                run["crash"]["cuts"].append(cut)
                run["process_events"] += [dict(node=node, action="SIGKILL", t=t + 1, signal_t=t, exit_code=137),
                                          dict(node=node, action="start", t=t + 3)]
        run["process_events"] += [dict(node="n05", action="SIGKILL", t=302, signal_t=301, exit_code=137),
                                  dict(node="n05", action="start", t=304)]
    return run


def audit():
    rows = [{"workload_cpus": [0, 1]}]
    for plan in PLANS:
        for i, role in enumerate(ROLES):
            node = role in NODES
            rows.append(dict(trial=f"{plan}-91019", role=role, container=f"{plan}-{role}", start={"Pid": 1},
                             network={"net": {"NetworkID": f"net{i}", "IPAddress": f"ip{i}"}}, network_namespace=f"ns{i}",
                             cache_device=i, backing_capacity=1024**3, mounts=[{"Destination": "/cache", "Source": f"s{i}"}],
                             resources=dict(CpusetCpus="0,1", Memory=(1536 if node else 3072) * 1024**2,
                                            NanoCpus=(1 if node else 2) * 10**9)))
    return rows


class ReductionTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.out = Path(directory.name)
        self.runs = {plan: make_run(plan) for plan in PLANS}
        checks = json.loads((TESTS / "profile.json").read_text())["checks"]
        local = [dict(c, status="PASS", detail="observed") for c in checks
                 if c["id"] not in topology_checks.PLANS_FOR and c["id"] != "S9-BLD-001"]
        for folder in ("topology", "local-native", "build-source"):
            (self.out / folder).mkdir()
        (self.out / "driver.log").write_text("log\n")
        (self.out / "local-native/checks.json").write_text(json.dumps(local))
        (self.out / "topology/evaluator.key").write_bytes(KEY)
        (self.out / "topology/docker.jsonl").write_text("".join(json.dumps(r) + "\n" for r in audit()))
        self.status = self.out / "build-source/STATUS.yaml"
        self.status.write_bytes((TESTS.parent / "solution/app/STATUS.yaml").read_bytes())

    def reduce(self, code, build_exit=0):
        for plan, run in self.runs.items():
            payload = json.loads(json.dumps({"schema": "s9-single-host-evidence-v1", "submission_sha256": "a" * 64,
                                             "release": RELEASE, "run": run}))
            path = self.out / f"topology/{plan}-91019"
            path.mkdir(exist_ok=True)
            (path / "capture.json").write_text(json.dumps(
                {"payload": payload, "hmac_sha256": hmac.new(KEY, canonical(payload), hashlib.sha256).hexdigest()}))
        done = reduce_run(str(self.out), build_exit)
        self.assertEqual(done.returncode, code, done.stdout + done.stderr)
        self.result = json.loads((self.out / "result.json").read_text())
        self.assertEqual(len(self.result["checks"]), 37)
        self.assertTrue(all(row["detail"] for row in self.result["checks"]) and self.result["evidence"])
        self.assertEqual(self.result["success"], {0: True, 1: False, 2: None}[code])
        return {row["id"][3:]: row["status"] for row in self.result["checks"] if row["status"] != "PASS"}

    def test_complete_run_passes(self):
        self.assertEqual(self.reduce(0), {})

    def test_diagnostics_and_reference_only_exemption(self):
        checks = self.out / "local-native/checks.json"
        local = {c["id"]: c for c in json.loads(checks.read_text())}
        detail = dict(kills=1, restart_ready_s=3, resume_evidence={
            "verified": True, "first_t": 8, "gone_t": None,
            "restarts": [dict(listener_down=True, t_kill=5, t_launch=7, t_ready=10)]})
        local["S9-RES-001"]["seeds"] = [dict(seed=91019, status="PASS", detail=detail)]
        opened = dict(nodes=1, release_bytes=100, open_intervals={"n01": [1, 2]})
        local["S9-LDR-001"]["seeds"] = [dict(seed=91019, status="PASS", detail=opened)]
        checks.write_text(json.dumps(list(local.values())))
        for run in self.runs.values():
            run["rollout"].update(t_send=1, t_post=96)
            for load in run["engine_loads"]:
                load.update(t=200, t_open=201, done=205 if load["phase"] == "final" else 202)
        self.assertEqual(self.reduce(0), {})
        self.assertNotIn("performance_exemptions", self.result)
        diagnostics = self.result["performance_diagnostics"]
        self.assertEqual(diagnostics["S9-LDR-001"]["91019"]["open_s"], {"n01": 1})
        for plan in PLANS:
            key = f"{plan}:91019"
            self.assertEqual(diagnostics["S9-ROL-001"][key], {"accept_s": 4, "post_to_active_s": 195})
            load = diagnostics["S9-LDR-003"][key]
            for field, elapsed in (("open_s", 1), ("load_s", 5), ("held_reread_s", 2)):
                self.assertEqual(load[field], dict.fromkeys(NODES, elapsed))
        self.assertEqual(self.result["performance_metrics"]["rollout_healthy_s"], 191)
        for broken in (False, True):
            if broken:
                del detail["resume_evidence"]
                checks.write_text(json.dumps(list(local.values())))
            done = reduce_run(str(self.out), 0, mode="reference")
            self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
            reference = json.loads((self.out / "result.json").read_text())
            self.assertEqual(reference["performance_metrics"], self.result["performance_metrics"])
            if broken:
                self.assertNotIn("performance_exemptions", reference)
            else:
                self.assertTrue(reference["performance_exemptions"]["resume_request_s"].strip())

    def test_submission_failure_in_one_trial(self):
        self.runs["hostile"].update(fatal="n20 exited on its own: code 137, OOM True")
        del self.runs["hostile"]["rollout"]["terminal_t"]
        self.assertEqual(self.reduce(1), dict.fromkeys(("LDR-003", "EGR-002", "ROL-001", "INT-002", "SLW-001"), "FAIL"))

    def test_lost_stage_costs_its_readers_only(self):
        self.runs["healthy"]["errors"]["proxies"] = "RuntimeError: lost"
        self.assertEqual(self.reduce(2), dict.fromkeys(("EGR-002", "HRD-001", "ROL-001"), "INCONCLUSIVE"))

    def test_origin_errors_still_require_balanced_peer_traffic(self):
        run = self.runs["origin-errors"]
        run["peer_window"]["by_server"]["n02"] += 10 * CHUNK
        run["fabric_requests"].append(transfer("n01", "n02", None, 250, status=206, complete=False, body_bytes=10*CHUNK))
        self.assertEqual(self.reduce(1), {"HRD-001": "FAIL"})

    def test_early_bulk_loses_rollout_and_its_timing(self):
        self.runs["healthy"]["fabric_requests"][1]["t0"] = 149.999
        self.assertEqual(self.reduce(1), {"ROL-001": "FAIL"})
        self.assertNotIn("rollout_healthy_s", self.result["performance_metrics"])

    def test_diagnostics_cost_nothing(self):
        for run in self.runs.values():
            run["errors"].update({"cleanup": "RuntimeError: umount", "calibration after": "OSError: x"})
        with (self.out / "topology/docker.jsonl").open("a") as stream:
            stream.write('{"trial": "cra')
        self.assertEqual(self.reduce(0), {})

    def test_ineffective_fault_is_not_a_pass(self):
        self.runs["origin-errors"]["origin_requests"][0]["injected"] = None
        self.runs["skew"]["skew"] = None
        self.assertEqual(self.reduce(2), dict.fromkeys(("LDR-003", "ROL-001", "HRD-001"), "INCONCLUSIVE"))
        self.runs["skew"]["skew"] = dict(make_run("skew")["skew"], responses=[404, 409, 200, 200, 200])
        self.runs["origin-errors"]["origin_requests"][0]["injected"] = "503"
        self.assertEqual(self.reduce(1), dict.fromkeys(("LDR-003", "ROL-001"), "FAIL"))

    def test_cut_outside_its_part_of_the_download(self):
        self.runs["crash"]["crash"]["cuts"][0]["proxy_bytes"] = .75 * TOTAL
        self.assertEqual(self.reduce(2), dict.fromkeys(("CRS-001", "ROL-001"), "INCONCLUSIVE"))

    def test_power_loss_after_the_rollout(self):
        crash = self.runs["crash"]
        crash["crash"]["final_cut"]["cut"]["post_cut"]["crashes"] = 1  # nothing was discarded
        self.assertEqual(self.reduce(2), {"CRS-001": "INCONCLUSIVE"})
        crash["crash"].pop("final_cut")
        self.assertEqual(self.reduce(2), {"CRS-001": "INCONCLUSIVE"})
        crash["errors"]["power loss"] = "RuntimeError: Docker start failed"
        self.assertEqual(self.reduce(2), dict.fromkeys(("CRS-001", "LDR-003"), "INCONCLUSIVE"))

    def test_status_yaml(self):
        text = self.status.read_text()
        for broken in (text.replace("REQ-S9-RES-002", "REQ-S9-RES-001"), text.replace("p_pass: 0.9", "p_pass: 1.9", 1),
                       text.replace("status: done", "status: finished", 1)):
            self.status.write_text(broken)
            self.assertEqual(self.reduce(1), {"BLD-001": "FAIL"})
        claims = [dict(req=r["id"], status="done", p_pass=1, evidence=[]) for r in
                  json.loads((TESTS / "grading/requirements.json").read_text())]
        self.status.write_text(json.dumps({"task": "S9", "claims": claims}))
        self.assertEqual(self.reduce(0), {})
        self.status.unlink()
        self.assertEqual(self.reduce(1), {"BLD-001": "FAIL"})

    def test_failed_build_and_missing_trials(self):
        self.assertEqual(set(self.reduce(1, build_exit=2).values()), {"FAIL"})
        (self.out / "local-native/checks.json").write_text("[{")
        shutil.rmtree(self.out / "topology")
        self.runs = {}
        states = self.reduce(2)
        self.assertEqual((len(states), set(states.values())), (36, {"INCONCLUSIVE"}))


class TopologyTests(unittest.TestCase):
    def test_warmup_writes_are_not_progress_of_the_measured_release(self):
        run = make_run("crash")
        last = run["crash"]["final_cut"]
        rows = last["file_ops"]
        # All four chunks reach disk before the power cut, with no intervening
        # sync. The private file synced during warmup belongs to the old root.
        run["fabric_requests"].append(transfer("n05", "n03", "warmup", 40))
        run["fabric_requests"] += [transfer("n05", "n03", d, 155+i) for i, d in enumerate(CHUNKS[43:47])]
        prefix = [dict(op="create", t=40, path="/old", h=100, sync=False),
                  dict(op="write", t=41, path="/old", h=100, off=0, len=4 * CHUNK),
                  dict(op="fsync", t=42, path="/old", h=100)]
        writes = [r for r in rows if r["op"] == "write" and r["path"].endswith("tok_embeddings.bin")]
        for i, row in enumerate(writes[:4]):
            row["t"] = 160 + i
        last["file_ops"] = prefix + sorted(rows, key=lambda r: r["t"])
        self.assertIn("newly received bytes", run_predicate(topology_checks.crash_recovery, RELEASE, run)[1])

    def test_sync_spacing_and_barriers(self):
        run = make_run("crash")
        last = run["crash"]["final_cut"]
        rows = last["file_ops"]
        # The embedding file receives four distinct chunks. Delay their first
        # three syncs so that publication is durable but the interval is too long.
        run["fabric_requests"] += [transfer("n05", "n03", d, 225+i) for i, d in enumerate(CHUNKS[43:47])]
        syncs = [r for r in rows if r["op"] == "fsync" and r["path"].endswith("tok_embeddings.bin")]
        for n, status in ((2, "PASS"), (3, "FAIL")):
            last["file_ops"] = [r for r in rows if all(r is not s for s in syncs[:n])]
            actual, detail = run_predicate(topology_checks.crash_recovery, RELEASE, run)
            self.assertEqual(actual, status, detail)
            if status == "PASS":
                self.assertEqual(detail["max_unsynced_bytes_lower_bound"], 3 * CHUNK)
        last["file_ops"] = [*rows[:-2], rows[-1], rows[-2]]  # manifest sync after rename
        self.assertIn("MANIFEST.json not synced", run_predicate(topology_checks.crash_recovery, RELEASE, run)[1])
        last["file_ops"] = rows
        for r in rows:
            if r["op"] == "create":
                r["sync"] = True
        last["file_ops"] = [r for r in rows if r["op"] != "fsync"]
        self.assertEqual(run_predicate(topology_checks.crash_recovery, RELEASE, run)[0], "PASS")
        last.pop("file_ops")
        self.assertEqual(run_predicate(topology_checks.crash_recovery, RELEASE, run)[0], "INCONCLUSIVE")

    def test_default_canary_clock_and_policy(self):
        run = make_run("healthy")
        first = run["fabric_requests"][1]
        for active, fetch, expected in ((119, 150, "PASS"), (119, 149.99, "FAIL"),
                                        (123, 152, "PASS"), (123, 151.99, "FAIL")):
            run["completions"][0]["t_active"] = active
            first["t0"] = fetch
            self.assertEqual(run_predicate(topology_checks.completion_one, RELEASE, run)[0], expected)
        first["t0"] = 152
        run["rollout"]["response"]["soak_seconds"] = 0
        self.assertEqual(run_predicate(topology_checks.completion_one, RELEASE, run)[0], "FAIL")
        run["rollout"]["response"]["soak_seconds"] = 30
        run["canary_reports"][0]["body"]["accepted"] = False
        self.assertEqual(run_predicate(topology_checks.completion_one, RELEASE, run)[0], "FAIL")
        run["canary_reports"][0]["body"]["accepted"] = True
        run["canary_reports"][0].pop("t_sent")
        self.assertEqual(run_predicate(topology_checks.completion_one, RELEASE, run)[0], "INCONCLUSIVE")

    def test_persisted_chunks_are_not_fetched_again(self):
        run = make_run("crash")
        # n06 receives ten chunks before its first kill at t=170. The first five are older than the sync interval.
        run["fabric_requests"] += [transfer("n06", "n01", CHUNKS[i], 120 + i) for i in range(10)]
        run["fabric_requests"].append(transfer("n06", "n02", CHUNKS[7], 180))
        self.assertEqual(run_predicate(topology_checks.crash_recovery, RELEASE, run)[0], "PASS")
        run["fabric_requests"].append(transfer("n06", "n02", CHUNKS[3], 181))
        self.assertIn("fetched again", run_predicate(topology_checks.crash_recovery, RELEASE, run)[1])
        # In the power loss of n05 at t=170 the chunks count that were due for a sync before the disk was armed.
        for t_armed, index, outcome in ((168, 3, "FAIL"), (168, 7, "PASS"), (125, 3, "PASS")):
            run = make_run("crash")
            run["crash"]["cuts"][0]["cut"]["t_armed"] = t_armed
            run["fabric_requests"] += [transfer("n05", "n01", CHUNKS[i], 120 + i) for i in range(10)]
            run["fabric_requests"].append(transfer("n05", "n02", CHUNKS[index], 180))
            status, detail = run_predicate(topology_checks.crash_recovery, RELEASE, run)
            self.assertEqual(status, outcome, detail)

    def test_publication_and_activation_survive_a_power_loss(self):
        def lookup(run, **changes):
            run["crash"]["final_cut"]["active"].update(changes)

        def sample(run, **changes):
            run["active_samples"].append(dict(dict(node="n05", t=310, status=200, root="new"), **changes))
        for change, outcome in (
                (lambda run: lookup(run, status=404, root=None), "FAIL"),       # activation was not synced
                (lambda run: lookup(run, root="old"), "FAIL"),
                (lambda run: lookup(run, status=None), "INCONCLUSIVE"),
                (lambda run: sample(run, status=404, root=None), "FAIL"),       # lost, then restored by the controller
                (lambda run: sample(run, status=None, root=None), "PASS"),
                (lambda run: sample(run, node="n06", root="old"), "PASS"),
                (lambda run: run["origin_requests"].append(transfer("n05", "origin", CHUNKS[9], 307)), "FAIL"),
                (lambda run: run["fabric_requests"].append(transfer("n05", "n09", "f" * 64, 307)), "PASS"),
                (lambda run: run["crash"].pop("final_cut"), "INCONCLUSIVE")):
            run = make_run("crash")
            change(run)
            status, detail = run_predicate(topology_checks.crash_recovery, RELEASE, run)
            self.assertEqual(status, outcome, detail)

    def test_names_are_synced_around_the_publication(self):
        parents, (create, sync, publish, final) = PUBLICATION[:3], PUBLICATION[3:]
        draft = (("mkdir", "/draft"), ("create", "/draft/config.json"), ("fsyncdir", "/draft"), ("rename", "/draft", "/staging/new"))
        direct = (("mkdir", "/releases/new"), ("create", "/releases/new/config.json"), ("fsyncdir", "/releases/new"))
        for operations, outcome in (
                (PUBLICATION, "PASS"),
                ((*parents, create, publish, final), "FAIL"),
                ((*parents, sync, create, publish, final), "FAIL"),
                ((*parents, create, publish, ("fsyncdir", "/releases/new"), final), "FAIL"),
                ((*parents, create, sync, publish), "FAIL"),
                ((*parents, create, sync, final, publish), "FAIL"),
                ((*parents[:2], *draft, publish, final), "PASS"),  # synced under an earlier name
                ((*parents, *direct, final), "FAIL"),
                ((), "INCONCLUSIVE")):
            with self.subTest(operations=operations):
                run = make_run("crash")
                run["crash"]["final_cut"]["names"] = names(*operations)
                status, detail = run_predicate(topology_checks.crash_recovery, RELEASE, run)
                self.assertEqual(status, outcome, detail)

    def test_operation_log_of_the_power_volume(self):
        rows = [dict(op="create", path="/a", errno=0, seq=0, ino=7), dict(op="write", path="/a", errno=0, len=3),
                dict(op="mkdir", path="/b", errno=17), dict(op="rename", path="/a", to="/b/a", errno=0, ino=7),
                dict(op="fsyncdir", path="/b", errno=0)]
        with tempfile.TemporaryDirectory() as work:
            volume = PowerCache.__new__(PowerCache)
            volume.trace = Path(work) / "trace.jsonl"
            volume.trace.write_text("".join(json.dumps(row) + "\n" for row in rows) + '{"op": "cre')
            self.assertEqual(volume.name_changes(), names(("create", "/a"), ("rename", "/a", "/b/a"), ("fsyncdir", "/b")))

    def test_roles_follow_from_the_private_key(self):
        def trial(nonce):
            with patch.object(trials, "make_release"):
                made = trials.Trial(None, Path("crash-91019"), "crash", 91019, nonce)
            return made.crash_targets, made.rng.random(), made.faults.schedule.random()
        self.assertEqual(trial(KEY), trial(KEY))
        self.assertGreater(len({trial(bytes([i]) * 32)[1:] for i in range(8)}), 7)
        self.assertGreater(len({tuple(trial(bytes([i]) * 32)[0]) for i in range(8)}), 1)

    def test_stage_keeps_later_parts(self):
        trial = trials.Trial.__new__(trials.Trial)
        trial.observed = {"fatal": None, "errors": {}}

        def fail(error):
            raise error
        with patch("traceback.print_exc"):
            self.assertFalse(trial.stage("ingress", fail, OSError("docker")))
        self.assertFalse(trial.stage("rollout", fail, trials.SubmissionFailure("n03 was not ready")))
        self.assertTrue(trial.stage("proxies", lambda: None))
        self.assertEqual(trial.observed, {"fatal": "n03 was not ready", "errors": {"ingress": "OSError: docker"}})

    def test_malformed_replies_can_be_signed(self):
        body = json.loads('{"soak": NaN, "big": 1e999, "text": "\\ud800"}')
        signed = trials.signable({"body": body, 3: 1})
        canonical(signed)
        self.assertEqual(signed, {"body": {"soak": None, "big": None, "text": "?"}, "3": 1})


class LocalTests(unittest.TestCase):
    def run_plan(self, function):
        """What scenarios.execute records when a plan ends in `function`."""
        obs = {"fatal": None, "infra": None, "probes": {}}

        def fatal(message):
            obs["fatal"] = message
        run = SimpleNamespace(obs=obs, fatal=fatal, finish=lambda: None)
        with tempfile.TemporaryDirectory() as out, patch.object(scenarios, "Run", return_value=run), \
                patch.dict(scenarios.PLAN_FUNCTIONS, basic=function):
            scenarios.execute(SimpleNamespace(out=out), 1, "basic")
        return SimpleNamespace(local={(1, "basic"): obs})

    def test_plan_outcomes(self):
        for error, status in ((Violation("no terminal state"), "FAIL"), (KeyError("body"), "INCONCLUSIVE")):
            def function(run):
                raise error
            self.assertEqual(run_predicate(local_checks.plan, self.run_plan(function), 1, "basic")[0], status)

    def test_probe_costs_its_readers_only(self):
        run = scenarios.Run.__new__(scenarios.Run)
        run.obs = {"probes": {}}
        run.probe("good", lambda: {"ok": 1})
        run.probe("odd", lambda: {}["body"])
        run.probe("late", lambda: local_checks.check(False, "not ready"))
        self.assertEqual([run_predicate(local_checks.probe_of, run.obs, name)[0] for name in ("good", "odd", "late", "other")],
                         ["PASS", "INCONCLUSIVE", "FAIL", "INCONCLUSIVE"])

    def test_origin_probes_outlive_a_later_failure(self):
        ctx = SimpleNamespace(local={(1, "basic"): {"fatal": "r2 failed", "infra": None, "probes": {"origin": {"ok": 1}}}})
        self.assertEqual(local_checks.origin_probe(ctx, 1, "origin")[1], {"ok": 1})
        self.assertEqual(run_predicate(local_checks.origin_probe, ctx, 1, "immutability")[0], "FAIL")

    def test_silent_loader_fails_one_command(self):
        engine = cluster.Engine.__new__(cluster.Engine)
        engine.frames = queue.Queue()
        with patch.object(cluster.Engine, "kill") as kill:
            self.assertFalse(engine._next(0.01)["ok"])
        kill.assert_called_once()

    def test_body_that_is_no_object(self):
        for raw in (b"[]", b"3", b"<html>", b"\xff", None):
            self.assertEqual(cluster.as_object(raw), {})


class SourceTests(unittest.TestCase):
    def test_links_and_special_files(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work) / "tree"
            root.mkdir()
            (root / "file").write_text("x")
            (root / "inside").symlink_to("file")
            grader.source_digest(root)
            for target in ("missing", "../..", "/etc/hostname", "bad"):
                (root / "bad").symlink_to(target)
                with self.assertRaises(grader.InvalidSubmission):
                    grader.source_digest(root)
                (root / "bad").unlink()
            os.mkfifo(root / "bad")
            with self.assertRaises(grader.InvalidSubmission):
                grader.source_digest(root)


if __name__ == "__main__":
    unittest.main()
