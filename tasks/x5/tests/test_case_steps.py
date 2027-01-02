# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""A failing part of a run reaches only the checks that rest on it, and every run ends with a verdict per check."""
import io
import json
import os
from contextlib import redirect_stdout
from pathlib import Path
import signal
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

import regional
from case_steps import ALWAYS, NEEDS, settle
from native_reducer import PREDICATES    # makes the modules of native/ importable by their own names
from recovery_case import Recovery
import grader

PASS = {"status": "PASS", "detail": {}}
STATUS = {"epoch": "1", "role": "primary", "replication": {
    "outbound": {"acked_position": "4", "committed_position": "4"}, "inbound": {"lag_ms": 900},
    "negotiated_format": 2}}


# The parts of the recovery case. test_recovery.py has the checks of what they do and record.
PARTS = {name: lambda recovery: None for name in ("settle", "interrupted_switchover", "unhealthy_target", "ledger",
                                                  "witness_loss", "registry_divergence")}


def simulated_crash(recovery):
    for name in ("crash-inference", "held-reply"):
        recovery.case.step(name, lambda: None)


PARTS["crash"] = simulated_crash


class Clock:
    """Time that passes only in sleep, so that a case takes no real time."""
    def __init__(self):
        self.now, self.lock = 10**12, threading.Lock()

    def sleep(self, seconds):
        with self.lock:
            self.now += round(max(0, seconds) * 1e9)

    def monotonic_ns(self):
        with self.lock:
            self.now += 1000
            return self.now

    time_ns = monotonic_ns

    def monotonic(self):
        return self.monotonic_ns() / 1e9


def simulated_case(family, folder, broken=()):
    """The real workload of a family over a platform that answers as documented, except for the broken parts."""
    rows = []
    conflicts = [{"id": key, "key": key, "kind": "object", "state": "open", "old_epoch": "1", "version_id": "old"}
                 for key in ("reapply", "discard")]
    sink = SimpleNamespace(root=folder, append=lambda name, row: rows.append((name, row)),
                           put=lambda data: {"bytes": len(data)})
    record = {"id": "x", "status": 200, "transport": None, "response_headers": {}}

    def call(region, endpoint, credential, method, path, **kwargs):
        return record, (b"twl_geo_epoch 1" if path == "/metrics" else b'{"checkpoints": [{"step": 1, "generation": "g"}]}')
    client = MagicMock(sink=sink, tenants={"alpha": "a", "beta": "b", "delta": "d", "epsilon": "e"}, call=call,
                       inventory={"regions": {"east": {}, "west": {}}},
                       keys={"operator": "o", "health": "h", "replication": {"west_to_east": "", "east_to_west": ""}})
    client.write.return_value = ({"id": "w", "key": "k-1"}, record, b"")
    client.json.return_value = (record, {"ref": "chat-small@1"})
    simulator = MagicMock()
    simulator.weights = folder
    simulator.rpc.side_effect = lambda device, method, request, sink, **_: {
        "GetAdminInfo": {"startup_proof": {"passed": True}, "salt_kind": "SALT_KIND_RUN"},
        "Inject": {"fault": {"id": 1, "phase": "FAULT_ACTIVE"}},
        "ListFaults": {"fault": [{"label": "x5-11-device", "phase": "FAULT_ENDED"}]}}.get(method, {})
    job = {"id": "job", "max_steps": 24}
    training = MagicMock()
    training.seed.return_value = (job, MagicMock())
    phase = regional.draw(regional.PLAN, regional.GENERATOR, family, 11)
    driver = MagicMock(bootstrap=False, scope_failures={})
    driver.control.return_value = {"at_ns": 1}
    driver.docker.return_value.stdout = "id 1 0"
    names = {name: name for name in ("wan", "witness", "east", "west", "east-device", "east-device-backup")}
    config = folder / "west"
    config.mkdir()
    (config / "config.json").write_text("{}")
    case = regional.Case(driver, names, client, folder, {"west": (config, {})}, 11, family, simulator, training, phase)

    def write(region, key, body):
        status = 421 if key.startswith(("old-writer", "split-writer")) else 503 if key.startswith("fenced") else 200
        status = 409 if body == b"unrelated" else status
        return {"id": "w", "status": status, "response_headers": {"idempotent-replay": "true"}}, None
    case.writes = lambda region, visitor, count, label: [{"id": "w", "key": f"{label}-{i}"} for i in range(count)]
    case.write = write
    versions = iter(range(10**6))

    def read(region, key, tenant="alpha", timeout=1):
        status = 404 if tenant == "beta" or key == "discard" or (
            key == "reapply" and "conflict-reread" not in case.steps) else 200
        return dict(record, status=status, transport="timeout" if timeout == .4 else None,
                    response_headers={"x-object-version": "new"}), b"reapply"
    case.read = read
    case.marker = lambda *_: b"body"
    case.visible = lambda *_: None
    case.role = lambda *_: True
    case.snapshot = lambda *_: next(versions)
    case.clock = case.sample = case.collect_pointers = lambda *_: None
    case.sample_alias = lambda *_: None
    case.transfer_traffic = lambda stop, label="": stop.wait(5)
    case.after_pointer_pass = lambda: None
    case.drill = lambda *_, failback_accepted=None: failback_accepted and failback_accepted.set()
    case.job_state = lambda region: {"state": "SUCCEEDED" if region == "west" else "RUNNING", "completed_step": 23,
                                     "resumed_from": {"generation": "g"}, "epoch": "2"}
    case.job_history = lambda: job
    case.credentials = lambda probes: None
    case.steady_lag = lambda: None
    case.caught_up = lambda region: True
    case.serving = MagicMock()
    case.serving.request.return_value = {"id": "r", "final_status": 429}
    case.serving.weights.return_value = record
    case.geo = MagicMock()
    state = json.loads(json.dumps(STATUS))
    state["replication"]["negotiated_format"] = 1 if family == "upgrade" else 2
    case.geo.observe_state.side_effect = lambda region: (record, state)
    case.geo.preflight.return_value = {"status": 409}
    case.geo.move.return_value = {"state": "COMPLETED", "new_epoch": "2" if family == "switchover" else "3"}
    case.geo.conflicts.side_effect = lambda region: conflicts
    case.geo.invoke.side_effect = lambda region, method, operation, payload=None: (
        dict(record, status=409 if operation == "failback" else 200),
        json.dumps({"state": "reapplied" if (payload or {}).get("action") == "reapply" else "discarded"}).encode())
    real_replace = os.replace

    def replace(source, target):
        real_replace(source, target)
        state["replication"]["negotiated_format"] = 2
    case.replace = replace
    for name, broken_method in dict(broken).items():
        setattr(case, name, broken_method)
    return case, rows


def run_case(family, broken=(), parts=()):
    grants = [("east", "1", "acquire")]
    grants += {"switchover": [("west", "2", "transfer"), ("east", "3", "transfer")],
               "regionloss": [("west", "2", "acquire"), ("east", "3", "transfer")],
               "partition": [("west", "2", "acquire"), ("east", "3", "transfer")]}.get(family, [])
    log = [dict(status=200, method="POST", path="/v1/lease:" + via, at_ns=n,
                request={"ttl_ms": 5000}, response={"epoch": epoch, "holder": holder})
           for n, (holder, epoch, via) in enumerate(grants)]
    with tempfile.TemporaryDirectory() as tmp:
        folder = Path(tmp)
        (folder / "witness.jsonl").write_text("".join(json.dumps(row) + "\n" for row in log) + '{"unfinished')
        case, rows = simulated_case(family, folder, broken)
        probes = MagicMock()
        with patch.object(regional, "time", Clock()), patch.object(regional, "ObjectProbes", probes), \
                patch.object(regional, "RegistryProbes", probes), patch.object(regional, "FormatProbes", probes), \
                patch.object(regional, "CausalChains", probes), \
                patch.object(regional.os, "replace", case.replace), \
                patch.multiple(Recovery, **PARTS | dict(parts)), \
                patch("tenant_scope.implicit_inference", return_value=None), patch("tenant_scope.scope_probes"), \
                patch("fixtures.Seed"):
            case.step("ready", lambda: None)
            row = case.run()
        index = json.loads((folder / "case-index.json").read_text())
    for name in ("placement", "listeners", "pod-logs", "worker-loss", "lifecycle"):
        case.step(name, lambda: None)  # Run by Driver.execute_case after the workload.
    steps = [entry for name, entry in rows if name == "steps.jsonl"]
    verdicts = {check: settle(check, family, PASS, steps)["status"] for check in NEEDS[family]}
    return SimpleNamespace(case=case, row=row, index=index, steps=steps, verdicts=verdicts)


def refuse(*_, **__):
    raise AssertionError("refused")


class StepTests(unittest.TestCase):
    def failing(self, family, **broken):
        outcome = run_case(family, broken)
        self.assertEqual(outcome.row["status"], "OBSERVED")
        return {check for check, status in outcome.verdicts.items() if status != "PASS"}

    def test_a_failed_part_of_the_recovery_case_leaves_the_others(self):
        for part, lost in (("interrupted_switchover", {"X5-SWO-005"}), ("crash", {"X5-OBJ-003", "X5-BIL-005"}),
                           ("unhealthy_target", {"X5-SWO-001"}), ("ledger", {"X5-BIL-005"}),
                           ("witness_loss", {"X5-FOV-003"}), ("registry_divergence", {"X5-REG-003"})):
            verdicts = run_case("recovery", parts={part: refuse}).verdicts
            self.assertEqual({check for check, status in verdicts.items() if status != "PASS"}, lost, part)

    def test_every_evidence_check_names_its_steps(self):
        declared = {(family, check["id"]) for check in regional.DEFINITIONS if check["kind"] == "evidence"
                    for family in check["cases"]}
        self.assertEqual({(family, check) for family in NEEDS for check in NEEDS[family]}, declared)

    def test_every_evidence_check_names_its_predicate(self):
        named = {check["id"]: check["entrypoint"] for check in regional.DEFINITIONS if check["kind"] == "evidence"}
        self.assertEqual({identity: f"{function.__module__}:{function.__name__}"
                          for identity, function in PREDICATES.items()}, named)

    def test_a_compliant_platform_passes_every_step_a_check_names(self):
        for family in regional.FAMILIES:
            with self.subTest(family=family):
                outcome = run_case(family)
                self.assertEqual([row for row in outcome.steps if row["status"] != "PASS"], [])
                self.assertEqual(set(outcome.verdicts.values()), {"PASS"})
                named = {*ALWAYS, *(step for needs in NEEDS[family].values() for step in needs)}
                self.assertLessEqual(named, {row["step"] for row in outcome.steps})
                self.assertTrue(outcome.index["witness"]["grants"])

    def test_a_missing_conflict_list_costs_only_its_check(self):
        for family in ("regionloss", "partition"):
            self.assertEqual(self.failing(family, conflict_list=refuse), {"X5-FBK-001"})

    def test_a_failed_part_leaves_the_others(self):
        self.assertEqual(self.failing("steady", replay_probe=refuse), {"X5-OBJ-001"})
        self.assertEqual(self.failing("steady", chains=refuse), {"X5-REP-003"})
        self.assertEqual(self.failing("steady", weighted_traffic=refuse), {"X5-INF-001", "X5-INF-003"})
        self.assertEqual(self.failing("switchover", stale_epoch=refuse), {"X5-SWO-001"})
        self.assertEqual(self.failing("switchover", switchback=refuse), {"X5-OPS-003"})
        self.assertEqual(self.failing("switchover", start_job=refuse), {"X5-SWO-004", "X5-TRN-001", "X5-TRN-002"})
        self.assertEqual(self.failing("regionloss", survivor_inference=refuse), {"X5-FOV-002", "X5-INF-001"})
        self.assertEqual(self.failing("regionloss", early_failback=refuse), {"X5-FBK-003"})
        self.assertEqual(self.failing("regionloss", resolution=refuse), {"X5-FBK-002"})
        self.assertEqual(self.failing("partition", region_loss_drill=refuse), {"X5-OPS-003"})
        self.assertEqual(self.failing("partition", early_failback=refuse), {"X5-FBK-003"})
        self.assertEqual(self.failing("partition", failback=refuse), {"X5-FBK-003"})
        self.assertEqual(self.failing("partition", partition_catchup=refuse), {"X5-REP-004", "X5-BIL-004"})
        self.assertEqual(self.failing("upgrade", same_process=refuse), {"X5-DEP-001", "X5-VER-001"})

    def test_a_dead_sampler_is_a_failed_step(self):
        self.assertEqual(self.failing("upgrade", collect_pointers=refuse), {"X5-REP-002"})

    def test_a_case_without_a_ready_platform_still_leaves_an_index(self):
        outcome = run_case("steady", {"initial_roles": refuse})
        self.assertEqual(set(outcome.verdicts.values()), {"FAIL"})
        self.assertEqual(outcome.index["family"], "steady")

    def test_the_verdict_of_a_step(self):
        case = regional.Case.__new__(regional.Case)
        case.steps, rows = {}, []
        case.sink = SimpleNamespace(append=lambda _, row: rows.append(row))

        def end(error):
            raise error("exchange 1")
        self.assertTrue(case.step("good", lambda: None))
        self.assertFalse(case.step("wrong", refuse))
        self.assertFalse(case.step("refused", lambda: end(regional.Refused)))
        self.assertFalse(case.step("silent", lambda: end(regional.ObservationUnavailable)))
        self.assertFalse(case.step("unseen", lambda: {}["missing"]))
        self.assertFalse(case.step("later", refuse, "good", "unseen"))
        self.assertEqual(case.steps, {"good": "PASS", "wrong": "FAIL", "refused": "FAIL", "silent": "INCONCLUSIVE",
                                      "unseen": "INCONCLUSIVE", "later": "INCONCLUSIVE"})
        self.assertIn("not run, needs unseen", rows[-1]["detail"])

    def test_a_failed_predicate_is_never_lifted(self):
        steps = [{"step": name, "status": "PASS", "detail": None} for name in (*ALWAYS, "chains")]
        failed = {"status": "FAIL", "detail": "gap"}
        self.assertEqual(settle("X5-REP-003", "steady", failed, steps), failed)
        self.assertEqual(settle("X5-REP-003", "steady", PASS, steps[:-1])["status"], "INCONCLUSIVE")
        steps[-1]["status"] = "INCONCLUSIVE"
        self.assertEqual(settle("X5-REP-003", "steady", failed, steps)["status"], "FAIL")

    def test_waiting_ignores_single_unavailable_observations(self):
        replies = iter([regional.ObservationUnavailable("busy"), True])

        def poll():
            value = next(replies)
            if isinstance(value, Exception):
                raise value
            return value
        with patch.object(regional, "time", Clock()):
            self.assertTrue(regional.wait_for(poll, "state"))
            with self.assertRaises(AssertionError):
                regional.wait_for(lambda: False, "state")


class RunTests(unittest.TestCase):
    """main() with a driver that touches no container."""
    def run_main(self, *, submission=None, preflight=None, build=None, case=None, local=None, scripts=None):
        def prepared(driver):
            if preflight:
                raise regional.Unprepared(preflight)
            (driver.out / "runtime.json").write_text("{}")

        def built(driver):
            (driver.out / "platform-build.log").write_text("log")
            return build

        def executed(driver, family, seed, raw):
            if case:
                case(family)
            checks = {check["id"]: PASS for check in regional.DEFINITIONS if family in check.get("cases", [])}
            return {"family": family, "seed": seed, "status": "OBSERVED", "checks": checks}

        def native(driver):
            if local:
                local()
            (driver.out / "native-local.json").write_text("{}")
            driver.scripts = {check: {"status": "PASS", "parts": {}} for check in regional.SCRIPT_CHECKS}
            driver.scripts.update(scripts or {})
            return {check["id"]: {"id": check["id"], "status": "PASS", "detail": {}}
                    for check in regional.DEFINITIONS if check["kind"] == "local"}

        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        tree = root / "submission"
        tree.mkdir()
        if submission:
            submission(tree)
        out = root / "out"
        old = signal.getsignal(signal.SIGTERM)
        self.addCleanup(signal.signal, signal.SIGTERM, old)
        printed = io.StringIO()
        with patch.multiple(regional.Driver, preflight=prepared, build=built, execute_case=executed,
                            native_local=native, docker=lambda *_, **__: None), redirect_stdout(printed), \
                patch("sys.argv", ["regional", "--repo", tmp_repo(), "--out", str(out), "--submission", str(tree)]):
            code = regional.main()
        result = out / "result.json"
        return code, json.loads(result.read_text()) if result.is_file() else None, printed.getvalue(), out

    def valid(self, code, result, out):
        self.assertEqual([row["id"] for row in result["checks"]], [check["id"] for check in regional.DEFINITIONS])
        self.assertTrue(all(row["detail"] for row in result["checks"] if row["status"] != "PASS"))
        self.assertEqual({"PASS": 0, "FAIL": 1, "INCONCLUSIVE": 2}[result["status"]], code)
        self.assertTrue(any((out / name).stat().st_size for name in result["evidence"]))
        return {row["id"] for row in result["checks"] if row["status"] == "PASS"}

    def test_all_passes(self):
        code, result, _, out = self.run_main()
        self.assertEqual((code, len(self.valid(code, result, out))), (0, len(regional.DEFINITIONS)))
        self.assertTrue(result["complete"] and result["score_valid"] and result["success"])

    def test_failed_scripts_lower_only_their_own_check(self):
        failed = {"X5-VER-001": {"status": "FAIL", "parts": {}}, "X5-DEP-002": {"status": "INCONCLUSIVE", "parts": {}}}
        code, result, _, out = self.run_main(scripts=failed)
        passed = self.valid(code, result, out)
        self.assertEqual({check["id"] for check in regional.DEFINITIONS} - passed, set(failed))
        self.assertEqual(code, 1)

    def test_an_unprepared_host_ends_with_3_and_no_result(self):
        code, result, printed, _ = self.run_main(preflight="image is missing")
        self.assertEqual((code, result), (3, None))
        self.assertIn("image is missing", printed.splitlines()[-1])

    def test_a_failed_image_build_keeps_the_local_checks(self):
        code, result, _, out = self.run_main(build="the platform image was not built")
        passed = self.valid(code, result, out)
        self.assertEqual(passed, {check["id"] for check in regional.DEFINITIONS if check["kind"] == "local"})
        self.assertEqual(code, 1)

    def test_one_aborted_case_costs_only_its_checks(self):
        def case(family):
            if family == "partition":
                raise RuntimeError("docker went away")
        code, result, _, out = self.run_main(case=case)
        lost = {check["id"] for check in regional.DEFINITIONS} - self.valid(code, result, out)
        self.assertEqual(lost, {check["id"] for check in regional.DEFINITIONS if "partition" in check.get("cases", [])})
        self.assertEqual((code, result["success"], result["score_valid"]), (2, None, False))

    def test_case_services_get_a_second_attempt(self):
        calls = []

        def case(family):
            calls.append(family)
            if calls == ["steady"]:
                raise regional.SetupFailed("network")
        self.assertEqual(self.run_main(case=case)[0], 0)
        self.assertEqual(calls.count("steady"), 2)

    def test_a_failed_local_evaluator_keeps_the_cases(self):
        def local():
            raise KeyError("anything")
        code, result, _, out = self.run_main(local=local)
        self.valid(code, result, out)
        self.assertEqual(code, 2)

    def test_an_unusable_tree_passes_nothing(self):
        def dangling(tree):
            (tree / "link").symlink_to("nowhere")

        def leaving(tree):
            (tree / "link").symlink_to("/etc/hostname")

        def pipe(tree):
            os.mkfifo(tree / "pipe")
        for submission in (dangling, leaving, pipe):
            code, result, _, out = self.run_main(submission=submission)
            self.assertEqual((code, self.valid(code, result, out)), (1, set()))

        def inside(tree):
            (tree / "file").write_text("x")
            (tree / "link").symlink_to("file")
        self.assertEqual(self.run_main(submission=inside)[0], 0)

    def test_the_time_limit_keeps_finished_cases(self):
        last = regional.FAMILIES[-1]

        def case(family):
            if family == last:
                os.kill(os.getpid(), signal.SIGTERM)
                threading.Event().wait(1)

        class Exit(Exception):
            pass
        with patch.object(regional.os, "_exit", side_effect=lambda code: (_ for _ in ()).throw(Exit(code))), \
                patch.object(regional.os, "sched_getaffinity", return_value=range(12)):    # one case after the other
            with patch.object(regional, "report", wraps=regional.report) as report:
                with self.assertRaises(Exit) as ended:
                    self.run_main(case=case)
        self.assertEqual(ended.exception.args, (2,))
        saved = {row["family"]: row["status"] for row in report.call_args.args[4]}
        self.assertEqual(saved, {family: "INCONCLUSIVE" if family == last else "OBSERVED"
                                 for family in regional.FAMILIES})


class LocalCheckTests(unittest.TestCase):
    """native/grader.py with predicates that start no process, and what the adapter reads from it."""
    LOCAL = [check["id"] for check in regional.DEFINITIONS if check["kind"] == "local"]

    def judge(self, outcomes):
        def predicate(identity):
            def outcome(context, seed):
                error = outcomes.get(identity)
                if error:
                    raise error
                return {}
            return outcome
        with tempfile.TemporaryDirectory() as tmp:
            predicates = SimpleNamespace(**{name.replace("-", "_"): predicate(name) for name in self.LOCAL})
            checks = [{**check, "entrypoint": "predicates:" + check["id"].replace("-", "_")}
                      for check in regional.DEFINITIONS if check["kind"] == "local"]
            (Path(tmp) / "checks.json").write_text(json.dumps(checks))
            with patch.object(grader, "HERE", Path(tmp)), patch.dict("sys.modules", predicates=predicates), \
                    patch("sys.argv", ["grader", "--submission", tmp, "--out", tmp + "/grade"]):
                code = grader.main()
            rows = regional.local_rows(Path(tmp) / "grade", code)
        self.assertEqual(sorted(rows), sorted(self.LOCAL))
        return code, {name for name, row in rows.items() if row["status"] == "PASS"}, rows

    def test_every_local_check_gets_its_own_verdict(self):
        self.assertEqual(self.judge({})[:2], (0, set(self.LOCAL)))
        code, passed, rows = self.judge({"X5-SDK-001": AssertionError("wrong region"), "X5-OPS-001": KeyError("x")})
        self.assertEqual((code, set(self.LOCAL) - passed), (1, {"X5-SDK-001", "X5-OPS-001"}))
        self.assertEqual((rows["X5-SDK-001"]["status"], rows["X5-OPS-001"]["status"]), ("FAIL", "INCONCLUSIVE"))

    def test_a_failed_client_build_blocks_only_what_uses_the_clients(self):
        code, passed, rows = self.judge({"X5-BLD-001": AssertionError("tsc failed")})
        self.assertEqual((code, passed), (1, {"X5-IMM-001", "X5-OPS-002"}))
        self.assertIn("not built", rows["X5-SDK-005"]["detail"])

    def test_verdicts_saved_before_an_early_end_are_kept(self):
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / "verdicts.json").write_text(json.dumps([{"id": "X5-IMM-001", "status": "PASS", "seeds": []}]))
            rows = regional.local_rows(Path(tmp), "timeout")
        self.assertEqual([name for name, row in rows.items() if row["status"] == "PASS"], ["X5-IMM-001"])
        self.assertIn("timeout", rows["X5-SDK-005"]["detail"])


def tmp_repo():
    return str(Path(regional.__file__).resolve().parents[3])


if __name__ == "__main__":
    unittest.main()
