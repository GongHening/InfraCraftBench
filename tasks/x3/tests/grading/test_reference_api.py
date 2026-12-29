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
from unittest.mock import patch

TASK = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(TASK / path) for path in ("tests/grading", "tests/driver", "solution/app/codebase/platform",
                                              "solution/app/codebase")]
import checks_platform
import checks_rl
from context import Context
from coordinator import Coordinator
from evidence import Case
from model import Incomplete, Violation
import plan
from probes import Probes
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
        self.model = Coordinator(inventory, directory.name + "/db", schema, 8192)
        cleanup(self.model.db.close)
        http = server.Server(("127.0.0.1", 0), server.Handler)
        http.channel, http.model, http.key = "api", self.model, b"key"
        http.tokens = {"admin": ("admin", None), "metrics": ("metrics", None)} | {
            token: ("tenant", name) for name, token in tokens.items()}
        thread = threading.Thread(target=http.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
        thread.start()
        cleanup(http.server_close)
        cleanup(http.shutdown)
        self.family, self.log = family, Path(directory.name) / "http.jsonl"
        self.http = Recorder(self.log, "127.0.0.1", http.server_address[1], tokens | {"admin": "admin", "metrics": "metrics"})
        self.probes = Probes(self.http, time.monotonic() + 60)

    def update(self, job, change):
        def apply():
            row = self.model.get(job)
            change(row)
            self.model.save(row)
        self.model.call(apply)

    def publish(self, job, version):
        def change(row):
            item = json.dumps({"version": version, "manifest_sha256": "a", "retained": True})
            self.model.db.execute("INSERT INTO versions VALUES (?,?,?,?)", (job, version, item, "[]"))
            row["latest_published_version"] = version
            self.model.event(row, "version_published", version=version, manifest_sha256="a")
        self.update(job, change)

    def end(self, job):
        self.model.call(lambda: (self.model.transition(self.model.get(job), "SUCCEEDED"), self.model.schedule()))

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

        def commit(row):
            row["updates_applied"] = 8
            platform.model.prune(row)
        platform.update(name, commit)
        platform.probes.run(stages["late"])
        for version in (4, 8):
            platform.model.call(platform.model.db.execute, "INSERT INTO checkpoints VALUES (?,?,?,?)",
                                (name, initial + version, json.dumps({"version": initial + version}), "[]"))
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


class Tenancy(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        platform = cls.platform = Platform(cls.addClassCleanup, "tenancy")
        jobs = platform.probes.jobs

        def progress(identifier, _):
            if identifier == "ten.submit.B":
                for symbol in "AB":
                    platform.publish(jobs[symbol]["job_id"], jobs[symbol]["spec"]["initial_version"])
            if identifier == "ten.life.resume":
                for symbol in plan.TENANCY_JOBS:
                    platform.end(jobs[symbol]["job_id"])
        # The burst needs workers, and the control Pod is not killed here.
        planned = [probe | {"when": None if "after_probe" in (probe["when"] or {}) else probe["when"]}
                   for probe in plan.tenancy_probes(29) if probe["id"] not in ("ten.ratelimit", "ten.quota.get")]
        platform.probes.run(planned, on_probe=progress)
        for job in jobs.values():
            final_reads(platform.http, job["job_id"], job["tenant"])

    def setUp(self):
        self.assertEqual(self.platform.probes.skipped, {})
        self.context, self.case = self.platform.case(list(self.platform.probes.jobs.values()))
        self.resumed = self.case.http("ten.life.resume").start_ns

    def operations(self, begin_ns=None):
        view = SimpleNamespace(generations=[SimpleNamespace(begin_ns=begin_ns or self.resumed)])
        with patch.object(Context, "view", return_value=view):
            checks_platform._pending_job_operations(self.context, 29)

    def test_cancel_and_resume_of_a_queued_job(self):
        self.context.require_ended(self.case)
        self.operations()
        with self.assertRaisesRegex(Violation, "group of the cancelled job"):
            self.operations(self.resumed - 1)
        for name, status in (("resume.pending", 200), ("cancel.again", 409), ("resume", 409)):
            with self.subTest(name):
                self.setUp()
                answer(self.case, "ten.life." + name, status)
                with self.assertRaises(Violation):
                    self.operations()

    def test_every_planned_job_has_to_succeed(self):
        job, = [job for job in self.case.jobs() if job["symbol"] == "CO1"]
        answer(self.case, "final.job." + job["job_id"], state="FAILED")
        self.context.require_ended(self.case, ("A", "B"))
        with self.assertRaises(Violation):
            self.context.require_ended(self.case)
        self.case.jobs().remove(job)
        with self.assertRaises(Incomplete):
            self.context.require_ended(self.case)

    def test_tenant_listing(self):
        self.case._cache.update(ostore_log=[], pods=[], audit=[])
        with patch.object(Context, "inventory", return_value={"tenants": []}):
            checks_platform.tenant_isolation(self.context, 29)
            page = self.case.http("ten.page.orchid#0").json()
            answer(self.case, "ten.page.orchid#1", items=page["items"])
            with self.assertRaisesRegex(Violation, "one job per page"):
                checks_platform.tenant_isolation(self.context, 29)

    def test_skipped_version(self):
        expect = next(p["expect"] for p in plan.tenancy_probes(29) if p["id"] == "ten.gen.skipped")
        checks_platform._probe_ok(self.case, "ten.gen.skipped", expect)
        answer(self.case, "ten.gen.skipped", 409, code="VERSION_NOT_PUBLISHED", retryable=True)
        with self.assertRaises(Violation):
            checks_platform._probe_ok(self.case, "ten.gen.skipped", expect)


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
