"""The planned requests against the reference coordinator, judged by the grader's own checks.

Every assertion also has to reject a changed answer.
"""
import base64
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

TASK = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(TASK / path) for path in ("tests/grading", "tests/driver", "solution/app/codebase/platform",
                                              "solution/app/codebase")]
import checks_adaptive
import checks_platform
import checks_rl
import checks_tenancy
from context import Context
from coordinator import Coordinator
from evidence import Case
from model import Incomplete, Violation
import plan
from probes import Probes, traverse
import sdk_matrix
import server
from smoke import Recorder, final_reads
import static_checks


class Platform:
    """The reference HTTP API without workers; the test itself moves the jobs."""

    def __init__(self, cleanup, family):
        directory = tempfile.TemporaryDirectory()
        cleanup(directory.cleanup)
        inventory = json.loads((TASK / "tests/driver/inventory.template.json").read_text())
        tokens = {}
        for tenant in inventory["tenants"]:
            tokens[tenant["name"]] = "token-" + tenant["name"]
            tenant.update(api_tokens=[tokens[tenant["name"]]], ostore_credential="o", reward_credential="r")
        schema = json.loads((TASK / "environment/app/task/interfaces/job.schema.json").read_text())
        self.open = lambda: Coordinator(inventory, directory.name + "/db", schema, 8192)
        self.model = self.open()
        cleanup(lambda: self.model.db.close())
        # LATEST names what the test has published, and the reward service has billed nothing.
        self.latest = {}
        for name, options in (("ObjectStore", {"return_value": Mock(latest=self.latest.get)}),
                              ("request", {"return_value": (200, {}, b'{"billed":0}')})):
            patcher = patch.object(server, name, **options)
            patcher.start()
            cleanup(patcher.stop)
        http = self.server = server.Server(("127.0.0.1", 0), server.Handler)
        http.channel, http.model, http.key = "api", self.model, b"key"
        http.tokens = {"admin": ("admin", None), "metrics": ("metrics", None)} | {
            token: ("tenant", name) for name, token in tokens.items()}
        thread = threading.Thread(target=http.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
        thread.start()
        cleanup(http.server_close)
        cleanup(http.shutdown)
        self.family, self.log = family, Path(directory.name) / "http.jsonl"
        self.http = Recorder(self.log, "127.0.0.1", http.server_address[1], tokens | {"admin": "admin", "metrics": "metrics"})
        self.probes = Probes(self.http, time.monotonic() + 60, held=lambda *_: True)

    def restart(self):
        """Replace the coordinator, as after a kill of the control Pod."""
        self.model.db.close()
        self.model = self.server.model = self.open()

    def publish(self, job, version):
        self.latest[job] = {"version": version, "manifest_sha256": "a", "retained": True}, "etag", []
        self.model.call(lambda: self.model.published(self.model.get(job), *self.latest[job]))

    def end(self, job, state="SUCCEEDED", error=None):
        """Decide how a job ends. No process works for it, so it ends at once."""
        self.model.call(lambda: self.model.stop(self.model.get(job), state, error=error))

    def case(self, jobs):
        case = Case(None, self.family + ":29", {"family": self.family, "seed": 29, "status": "completed", "jobs": jobs})
        case._cache["http"] = [json.loads(line) for line in self.log.read_text().splitlines()]
        context = Context(None, None, None, None)
        context.evidence = SimpleNamespace(case=lambda *_, **__: case)
        return context, case


def answer(case, identifier, status=None, **fields):
    """Change the recorded answer of one request."""
    row, = [row for row in case.http_records() if row["id"] == identifier]
    body = json.loads(base64.b64decode(row["response"]["body_b64"]))
    target = body.get("error") or body
    target.update(fields)
    row["response"]["body_b64"] = base64.b64encode(json.dumps(body).encode()).decode()
    row["response"]["status"] = status or row["response"]["status"]


class CleanJob(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        platform = cls.platform = Platform(cls.addClassCleanup, "clean")
        planned = plan.case_plan("clean", 29)
        job, stages = planned["jobs"][0], planned["job_probes"]
        platform.probes.run(planned["validation_probes"])
        _, body = platform.http.request("submit.clean", "POST", "/v1/jobs", job["tenant"], job["spec"], job["idempotency_key"])
        name, initial = body["job_id"], job["spec"]["initial_version"]
        platform.probes.jobs["J"] = {"job_id": name, "tenant": job["tenant"]}
        platform.publish(name, initial)
        platform.probes.run(stages["running"])
        for version in range(1, 9):
            platform.publish(name, initial + version)

        def commit(updates):
            row = platform.model.get(name)
            row["updates_applied"] = updates
            platform.model.checkpointed(row, {"version": initial + updates, "updates_applied": updates, "manifest_sha256": "b"}, [])
        for updates in (4, 8):
            platform.model.call(commit, updates)
        platform.probes.run(stages["late"])
        platform.end(name)
        platform.probes.run(stages["closing"])
        final_reads(platform.http, name, job["tenant"])
        cls.job = {"job_id": name, "tenant": job["tenant"], "plan_index": 0, "spec": job["spec"]}
        cls.initial = initial

    def setUp(self):
        self.assertEqual(self.platform.probes.skipped, {})
        self.context, self.case = self.platform.case([self.job])

    def rejects(self, call, *args):
        with self.assertRaises(Violation):
            call(*args)

    def validation(self):
        with patch.object(checks_platform, "ObjectLog", return_value=SimpleNamespace(writes=[])):
            self.case._cache["reward_log"] = []
            return checks_platform.job_validation(self.context, 29)

    def test_idempotent_submission(self):
        self.validation()
        for change in (("clean.idem.replay", None, {"job_id": "j-other"}), ("clean.idem.conflict", 201, {}),
                       ("clean.page.jobs#0", None, {"items": [{"job_id": self.job["job_id"]}, {"job_id": "j-second"}]})):
            with self.subTest(change[0]):
                self.setUp()
                answer(self.case, change[0], change[1], **change[2])
                self.rejects(self.validation)

    def test_resume_is_refused_while_running_and_after_success(self):
        check = (checks_platform._job_probes, self.context, self.case, 29, "clean.life.")
        check[0](*check[1:])
        answer(self.case, "clean.life.resume.succeeded", 200)
        self.rejects(*check)

    def generate(self, name, deleted=()):
        """The timing-dependent answers, with every version up to 8 published before any request."""
        log = SimpleNamespace(latest_history=lambda *_: [{"value": {"version": self.initial}, "end_ns": 0}],
                              deletions=lambda *_: deleted)
        view = SimpleNamespace(job_id=self.job["job_id"], published_versions_required=lambda: set(
            range(self.initial, self.initial + 17)))
        exchange = self.case.http(name)
        request = json.loads(exchange.request_body)
        with patch.object(checks_platform, "ObjectLog", return_value=log), \
                patch.object(Context, "tenant_bucket", return_value="bucket"):
            return checks_platform._generate_expectation(self.context, self.case, self.job, view, exchange, request)

    def test_generate_error_table(self):
        check = (checks_platform._job_probes, self.context, self.case, 29, "clean.err.")
        check[0](*check[1:])
        self.assertIsNone(self.generate("clean.err.future"))
        # 410 may come just before the last object is gone, but not for a version that stays.
        self.assertIsNone(self.generate("clean.err.evicted", [(self.initial, {"end_ns": 1 << 62})]))
        self.assertIsNone(self.generate("clean.err.evicted", [(self.initial, {"end_ns": 1})]))
        self.rejects(self.generate, "clean.err.evicted")
        answer(self.case, "clean.err.future", 404, code="VERSION_NOT_FOUND")
        self.rejects(self.generate, "clean.err.future")
        for name, fields in (("before", {"retryable": True}), ("beyond", {"code": "VERSION_NOT_PUBLISHED"}),
                             ("prompt", {"field": "sample_index"}), ("index", {"field": "version"}), ("ended", {"code": "NOT_FOUND"})):
            with self.subTest(name):
                self.setUp()
                answer(self.case, "clean.err." + name, **fields)
                self.rejects(checks_platform._job_probes, self.context, self.case, 29, "clean.err.")

    def test_small_pages(self):
        check = (checks_rl._small_pages, self.context, self.case, self.job)
        check[0](*check[1:])
        self.assertGreater(len(self.case.http_prefix("clean.page.versions#")), 1)
        page = self.case.http("clean.page.versions#1").json()
        answer(self.case, "clean.page.versions#1", items=page["items"][1:])
        self.rejects(*check)
        self.case._cache["http"] = [row for row in self.case.http_records() if not row["id"].startswith("clean.page.")]
        with self.assertRaises(Incomplete):
            check[0](*check[1:])


class DecisionPages(unittest.TestCase):
    def test_short_event_pages_around_the_first_put(self):
        original = server.Handler.pages
        for bound in (0, 1):
            for limit in (5, 100):
                with self.subTest(bound=bound, limit=limit):
                    platform = Platform(self.addCleanup, "adaptive_a")
                    spec = plan.jobs("adaptive_a", 29)[0]["spec"]
                    http = platform.http
                    _, job = http.request("new", "POST", "/v1/jobs", "orchid", spec, "new")
                    name, initial = job["job_id"], spec["initial_version"]
                    for n in range(6):
                        platform.publish(name, initial + n)
                    model = platform.model

                    def prefetch():
                        model.save(dict(model.get(name), updates_applied=5))
                        for pos in (24, 25):
                            model.db.execute("INSERT INTO groups_ VALUES (?,?,?,?,?)", (name, pos, initial + 5, "x", "y"))

                    model.call(prefetch)

                    def pages(handler, kind, tenant, j, query):
                        return original(handler, kind, tenant, j, dict(query, limit=[str(limit)]))

                    with patch.object(server.Handler, "pages", pages):
                        for tag in ("before", "after"):
                            traverse(http, "adaptive." + tag, f"/v1/jobs/{name}/events?limit=100", "orchid",
                                     "after_seq", "next_after_seq")
                            action = "apply" if tag == "before" else "repeat"
                            status, _ = http.request("adaptive." + action, "PUT", f"/v1/jobs/{name}/staleness",
                                                     "orchid", {"versions": bound, "effective_update": 6}, "decision")
                            self.assertEqual(status, 200)
                    _, case = platform.case([job])
                    before, after = [checks_adaptive._events_at(case, tag) for tag in ("before", "after")]
                    self.assertEqual(len(before), 8)
                    self.assertEqual(before, after[:len(before)])
                    self.assertEqual([(e["position"], e["reason"]) for e in after[len(before):]],
                                     [] if bound else [(24, "stale"), (25, "stale")])
                    if limit == 5:
                        answer(case, "adaptive.after#1", items=case.http("adaptive.after#1").json()["items"][1:])
                        with self.assertRaisesRegex(Violation, "gap-free"):
                            checks_adaptive._events_at(case, "after")


class ResumeQuota(unittest.TestCase):
    def test_resume_needs_an_active_slot(self):
        for state in ("CANCELLED", "FAILED"):
            with self.subTest(state=state):
                platform = Platform(self.addCleanup, "tenancy")
                specs = plan.tenancy_specs(29)

                def submit(symbol):
                    status, response = platform.http.request(symbol, "POST", "/v1/jobs", "cobalt", specs[symbol], symbol)
                    self.assertEqual(status, 201)
                    return response["job_id"]

                first = submit("CO1")
                platform.end(first, state, {"code": "REWARD_FAILED"} if state == "FAILED" else None)
                # With the worker fleet occupied a PENDING job must also count against max_active_jobs.
                if state == "FAILED":
                    _, busy = platform.model.call(platform.model.submit, "orchid", "busy", plan.jobs("clean", 29)[0]["spec"])
                second = submit("CO2")
                self.assertEqual(platform.model.get(second)["state"], "PENDING" if state == "FAILED" else "RUNNING")
                path = f"/v1/jobs/{first}/resume"
                before = platform.model.get(first)
                status, body = platform.http.request("full", "POST", path, "cobalt", {})
                self.assertEqual(status, 429)
                self.assertEqual((body["error"]["code"], body["error"]["retryable"]), ("QUOTA_EXCEEDED", False))
                platform.restart()
                self.assertEqual(platform.model.get(first), before)
                platform.model.call(platform.model.cancel, "cobalt", second)
                if state == "FAILED":
                    platform.end(busy["job_id"])
                status, body = platform.http.request("free", "POST", path, "cobalt", {})
                self.assertEqual((status, body["job_id"]), (200, first))
                self.assertEqual(platform.model.get(first)["state"], "RUNNING")


class Tenancy(unittest.TestCase):
    """Cancel, failure, restarts and resumes in the planned order. The jobs have no processes that could delay an end."""

    @classmethod
    def setUpClass(cls):
        platform = cls.platform = Platform(cls.addClassCleanup, "tenancy")
        jobs = platform.probes.jobs

        def progress(probe, probes):
            step = probe["id"]
            if step == "ten.submit.B":
                for symbol in "AB":
                    platform.publish(jobs[symbol]["job_id"], jobs[symbol]["spec"]["initial_version"])
            for fault in plan.faults("tenancy", 29):
                if fault["kind"] == "kill_pods" and fault["after"] == step:
                    platform.restart()
                    probes.faults[fault["id"]] = time.monotonic()
            if step == "ten.stop.resume":
                for symbol in "BC":
                    platform.end(jobs[symbol]["job_id"])
                platform.end(jobs["CO1"]["job_id"], "FAILED", {"code": "REWARD_FAILED", "message": "m"})
            if step == "ten.fail.resume":
                for symbol in ("A", "CO2", "CO1"):
                    platform.end(jobs[symbol]["job_id"])
        # Nothing needs time to happen here, and the burst needs workers.
        pauses = ("delay_s", "settle_s")
        planned = [probe | {"when": {key: value for key, value in (probe["when"] or {}).items() if key not in pauses}}
                   for probe in plan.tenancy_probes(29) if probe["id"] != "ten.ratelimit"]
        platform.probes.run(planned, on_probe=progress)
        for job in jobs.values():
            final_reads(platform.http, job["job_id"], job["tenant"])

    def setUp(self):
        self.assertEqual(self.platform.probes.skipped, {})
        self.context, self.case = self.platform.case(list(self.platform.probes.jobs.values()))

    def job(self, symbol):
        return next(job for job in self.case.jobs() if job["symbol"] == symbol)

    def rejected(self, check, changes):
        """`check` accepts the recorded answers and none of these changes to one of them."""
        check()
        for name, status, fields in changes:
            with self.subTest(name):
                self.setUp()
                answer(self.case, name, status, **fields)
                with self.assertRaises(Violation):
                    check()

    def test_cancel_and_resume_of_a_queued_job(self):
        def check(started_ns=None):
            resumed = self.case.http("ten.life.resume").start_ns
            self.case._cache["_audit"] = [{"at_ns": started_ns or resumed, "record": {"job_id": self.job("CO2")["job_id"]}}]
            checks_platform._pending_job_operations(self.context, 29)
        self.rejected(check, [("ten.life." + name, status, {}) for name, status in (
            ("resume.pending", 200), ("cancel.again", 409), ("resume", 409))])
        self.setUp()
        with self.assertRaisesRegex(Violation, "started before its resume"):
            check(self.case.http("ten.life.resume").start_ns - 1)

    def test_stopped_jobs_stay_stopped_until_their_resume(self):
        def check():
            for symbol, state in (("A", "CANCELLED"), ("CO1", "FAILED")):
                resume = checks_tenancy._answer(self.context, self.case, 29, checks_tenancy.RESUMES[symbol])
                _, body = checks_tenancy._stopped(self.case, self.job(symbol), state, resume.start_ns)
                self.assertEqual((body["error"] or {}).get("code"), "REWARD_FAILED" if state == "FAILED" else None)
                checks_tenancy._transitions(self.context, self.case, self.job(symbol), [
                    (None, "PENDING"), ("PENDING", "RUNNING"), ("RUNNING", state), (state, "PENDING"), ("PENDING", "RUNNING"),
                    ("RUNNING", "SUCCEEDED")])
            for name in ("ten.stop.again", "ten.crash.job", "ten.crash.cancelled"):
                checks_tenancy._answer(self.context, self.case, 29, name)
            for symbol, name in (("A", "ten.stop.events"), ("B", "ten.crash.events")):
                checks_tenancy._keeps_events(self.context, self.case, self.job(symbol), name)
        self.rejected(check, [("ten.stop.again", None, {"state": "RUNNING"}), ("ten.crash.cancelled", None, {"state": "PENDING"}),
                              ("ten.crash.job", None, {"state": "PENDING"}), ("ten.stop.resume", 409, {}),
                              ("ten.fail.resume", 409, {}), ("ten.crash.events", None, {"items": []})])

    def test_quota_survives_the_control_pod(self):
        def check():
            killed = {"id": "kill-control", "kind": "kill_pods", "role": "control", "applied_ns": self.case.http("ten.stop.cancel").end_ns}
            self.case.data["faults"] = [killed]
            with patch.object(checks_platform, "_quota_burst", return_value={}):
                self.assertGreater(checks_platform.quotas(self.context, 29)["quota_read_s"], 0)
        self.rejected(check, [("ten.quota.get", None, {"max_active_jobs": 1}), ("ten.quota.second", 429, {}),
                              ("ten.quota.oversize", None, {"code": "RATE_LIMITED"})])

    def test_tenant_listing(self):
        def check():
            self.case._cache.update(ostore_log=[], pods=[], audit=[])
            with patch.object(Context, "inventory", return_value={"tenants": []}), patch.object(Context, "require_workload"):
                checks_platform.tenant_isolation(self.context, 29)
        first = self.case.http("ten.page.orchid#0").json()
        self.rejected(check, [("ten.page.orchid#1", None, {"items": first["items"]})])

    def test_skipped_version(self):
        expect = next(p["expect"] for p in plan.tenancy_probes(29) if p["id"] == "ten.gen.skipped")
        self.rejected(lambda: checks_platform._probe_ok(self.case, "ten.gen.skipped", expect),
                      [("ten.gen.skipped", 409, {"code": "VERSION_NOT_PUBLISHED", "retryable": True})])


class CommandLine(unittest.TestCase):
    def run_cli(self, app):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        output = Path(directory.name)
        (output / "cli").mkdir()
        shutil.copyfile(TASK / app / "codebase/sdk/python/rlpost_sdk.py", output / "cli/rlpost_sdk.py")
        shutil.copyfile(TASK / app / "codebase/cli/rlpostctl.py", output / "cli/rlpostctl")
        (output / "cli/rlpostctl").chmod(0o755)
        stage = sdk_matrix.SdkStage(output, output)
        stage.languages, stage.output, stage.node = ["python"], output, None
        stage.environment = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
        with patch.dict(os.environ, CB_X3_SDK_IMAGE=""):
            return stage.run_cli()

    def test_reference_passes_and_each_deviation_fails(self):
        outcomes = self.run_cli("solution/app")
        self.assertEqual(sdk_matrix._check_cli(outcomes), len(outcomes))
        rounded = outcomes["get"]["stdout"].replace("9223372036854775778", "9.223372036854775778e18")
        self.assertNotEqual(rounded, outcomes["get"]["stdout"])
        for name, change in (("get", {"stdout": rounded}), ("submit", {"stdout": outcomes["submit"]["stdout"] * 2}),
                             ("api-error", {"stderr": "NOT_FOUND"}), ("usage-error", {"exit_code": 1}),
                             ("transport-error", {"exit_code": 1}), ("cancel", {"requests": []}),
                             ("list", {"stderr": "sdk-token-29-0123456789abcdef"})):
            with self.subTest(name), self.assertRaises(Violation):
                sdk_matrix._check_cli(outcomes | {name: outcomes[name] | change})

    def test_starting_tool_fails(self):
        with self.assertRaises(Violation):
            sdk_matrix._check_cli(self.run_cli("environment/app"))


class SelfTestReport(unittest.TestCase):
    def test_report_needs_a_test_case(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "junit.xml"
            for text, valid in (("<testsuite><testcase/><testcase/></testsuite>", True), ("<testsuite/>", False),
                                ("<testsuite", False), ("<report><testcase/></report>", False), (None, False)):
                with self.subTest(text):
                    path.write_text(text) if text else path.unlink()
                    if valid:
                        self.assertEqual(static_checks.report_cases(path), 2)
                    else:
                        with self.assertRaises(Violation):
                            static_checks.report_cases(path)


if __name__ == "__main__":
    unittest.main()
