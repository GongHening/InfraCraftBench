# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The checks on the tenancy case accept the record of a correct platform and reject every single deviation from it."""
import base64
from functools import partial
import json
from pathlib import Path
import sys
from types import SimpleNamespace as Row
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import checks_platform
import checks_tenancy
from context import Context
from evidence import Case
from model import Incomplete, Violation
from objlog import ObjectLog
import plan
from prompts import PromptStream

SEED, PROMPTS, SECOND = 29, 64, 1_000_000_000
INVENTORY = json.loads((Path(__file__).resolve().parents[1] / "driver/inventory.template.json").read_text())


def digests(job, updates):
    """The state of a job after this many updates. It depends on nothing else."""
    return {name: "%s-%s-%d" % (name, job.id, updates) for name in ("param_sha256", "optim_sha256", "extra_sha256")}


class Story:
    """The logs of one tenancy case in the order of the plan. Every job has one rollout worker, and time advances with each entry."""

    def __init__(self, keeps_groups=True, durable_groups=True, reports_drops=True, invents_rewards=False):
        self.keeps_groups = keeps_groups  # those of a stopped job, for its resume
        self.durable_groups = durable_groups  # those of a running job outlive a kill
        self.reports_drops = reports_drops
        self.invents_rewards = invents_rewards  # after a request that failed for good
        self.now, self.pid = SECOND, 100
        self.logs = {name: [] for name in ("http", "audit", "reward_log", "ostore_log", "processes")}
        self.planned = {fault["id"]: fault for fault in plan.faults("tenancy", SEED)}
        self.applied = []
        tenants = {probe["bind"]: probe["token"] for probe in plan.tenancy_probes(SEED)}
        self.jobs = {symbol: Row(id="j-" + symbol.lower(), tenant=tenants[symbol], spec=spec, first=spec["initial_version"],
                                 prompts=PromptStream(spec["seed"], PROMPTS), state=None, error=None, events=[], next=0,
                                 applied=0, billed=set(), groups={}, published={}, checkpoints=[], attempt=None, stopped=0)
                     for symbol, spec in plan.tenancy_specs(SEED).items()}
        self.tell()

    # ------------------------------------------------------------------ the logs
    def tick(self, seconds=0.001):
        self.now += round(seconds * SECOND)
        return self.now

    def answer(self, identifier, target, body):
        self.logs["http"].append({"id": identifier, "start_ns": self.tick(), "end_ns": self.tick(), "request": {"target": target},
                                  "response": {"status": 200, "body_b64": base64.b64encode(json.dumps(body).encode()).decode()}})

    def show(self, job, identifier=None, action=""):
        usage = {"reward_evaluations": len(job.billed), "samples_consumed": 32 * job.applied,
                 "groups_dropped": sum(event["type"] == "group_dropped" for event in job.events)}
        self.answer(identifier or "poll.%s.%d" % (job.id, self.tick()), "/v1/jobs/" + job.id + action,
                    {"job_id": job.id, "state": job.state, "error": job.error, "usage": usage})

    def list_events(self, job, identifier):
        self.answer(identifier, "/v1/jobs/%s/events?limit=100" % job.id, {"items": job.events, "next_after_seq": None})

    def event(self, job, kind, **fields):
        job.events.append({"seq": len(job.events) + 1, "at_ms": self.now // 10**6, "type": kind, **fields})

    def audit(self, process, event, **record):
        node, pid = process
        self.logs["audit"].append({"at_ns": self.tick(), "at_unix_ns": self.now, "node": node, "pod": node, "pid": pid,
                                   "record": {"seq": len(self.logs["audit"]), "event": event, **record}})

    def put(self, job, kind, version):
        self.logs["ostore_log"].append({"method": "PUT", "bucket": "b", "key": "jobs/%s/%s/%019d/x" % (job.id, kind, version),
                                        "generation": len(self.logs["ostore_log"]), "start_ns": self.tick(), "end_ns": self.tick()})

    def reward(self, job, key, **answer):
        row = {"key": key, "job_id": job.id, "tenant": job.tenant, "start_ns": self.tick(), "end_ns": self.tick(), "status": 200,
               "delivered": True, "billed": key not in job.billed, "body_sha256": key, "fault": None} | answer
        if row["billed"]:
            job.billed.add(key)
        self.logs["reward_log"].append(row)

    # ------------------------------------------------------------------ one job
    def enter(self, job, state, error=None, **shown):
        self.event(job, "job_state", **{"from": job.state, "to": state, "reason": None})
        job.state, job.error = state, error
        self.show(job, **shown)

    def start(self, job, node=None):
        """A new trainer attempt from the newest checkpoint and a new worker process, by default in the same slot."""
        self.pid += 2
        job.trainer, job.worker = ("x3-trainer", self.pid), (node or job.worker[0], self.pid + 1)
        job.next = max((commit["updates_applied"] for commit in job.checkpoints), default=0)
        if job.attempt:
            self.event(job, "trainer_restarted", attempt_id="t-%d" % self.pid, restored_updates=job.next)
        job.attempt = {"role": "trainer", "job_id": job.id, "attempt_id": "t-%d" % self.pid}
        self.publish(job, 0)
        spec = job.spec
        self.audit(job.trainer, "trainer_start", start_update=job.next, seed=spec["seed"], initial_version=job.first,
                   total_updates=spec["total_updates"], max_staleness=spec["max_staleness"]["versions"], **digests(job, job.next), **job.attempt)

    def publish(self, job, updates):
        version = job.first + updates
        if version not in job.published:
            self.put(job, "versions", version)
            job.published[version] = dict(param_sha256=digests(job, updates)["param_sha256"], manifest_sha256="m-%d" % version, end_ns=self.now)
            self.event(job, "version_published", version=version, manifest_sha256="m-%d" % version)

    def checkpoint(self, job, updates):
        if all(commit["updates_applied"] != updates for commit in job.checkpoints):
            self.put(job, "checkpoints", job.first + updates)
            job.checkpoints.append(dict(version=job.first + updates, updates_applied=updates, start_ns=self.now, end_ns=self.now))
            self.event(job, "checkpoint_committed", version=job.first + updates, updates_applied=updates)

    def generate(self, job, position, fault=None):
        """One group at the newest published version. A fault refuses one of its rewards and thereby stops it."""
        version = max(job.published)
        tags = {"role": "rollout", "worker_id": job.worker[0], "job_id": job.id, "position": position, "version": version}
        self.audit(job.worker, "policy_loaded", param_sha256=digests(job, version - job.first)["param_sha256"], **tags)
        self.audit(job.worker, "group_begin", prompt_id=job.prompts.prompt_at(position), sample_keys=[], **tags)
        for index in range(8):
            key = "%s:%d:%d:%d" % (job.id, position, version, index)
            if fault and index == fault["sample_index"]:
                retryable = fault["kind"] == "reward_unavailable"
                for pause in (0.1, 0.2) if retryable else (0.1,):
                    self.reward(job, key, status=503 if retryable else 500, retryable=retryable, billed=False, fault=fault["id"])
                    self.tick(pause)
                if not self.invents_rewards:
                    return
            else:
                self.reward(job, key)
        self.audit(job.worker, "group_done", record_sha256="%s-%d:%d" % (job.id, position, version), **tags)
        self.audit(job.worker, "group_submitted", **tags)
        job.groups[position] = version

    def train(self, job, until):
        """Commit the updates up to this one. Groups that are missing are generated first."""
        spec = job.spec
        for update in range(job.next, until):
            positions = range(4 * update, 4 * update + 4)
            for position in positions:
                if position not in job.groups:
                    self.generate(job, position)
            groups = [{"job_id": job.id, "position": position, "prompt_id": job.prompts.prompt_at(position), "version": job.groups[position],
                       "record_sha256": "%s-%d:%d" % (job.id, position, job.groups[position])} for position in positions]
            self.audit(job.trainer, "batch_begin", update=update, version_in=job.first + update, groups=groups, **job.attempt)
            self.audit(job.trainer, "update_done", update=update, version_out=job.first + update + 1, loss_hex="l", mean_reward_hex="r",
                       **digests(job, update + 1), **job.attempt)
            self.audit(job.trainer, "commit_begin", update=update, **job.attempt)
            job.next = update + 1
            final = job.next == spec["total_updates"]
            if final or job.next % spec["weight_sync"]["publish_every_updates"] == 0:
                self.publish(job, job.next)
            if final or job.next % spec["checkpoint"]["interval_updates"] == 0:
                self.checkpoint(job, job.next)
            job.applied = max(job.applied, job.next)
            self.audit(job.trainer, "commit_done", update=update, **job.attempt)
            self.show(job)

    def hold(self, job, name):
        """Everything before the update of this fault, and the groups of that update up to the refused reward."""
        fault = self.planned[name]
        self.train(job, fault["update"])
        for position in range(4 * fault["update"], 4 * fault["update"] + 4):
            self.generate(job, position, fault if position == fault["position"] else None)

    def exit(self, job):
        for node, pid in (job.trainer, job.worker):
            self.logs["processes"].append({"event": "exit", "node": node, "pid": pid, "at_ns": self.tick()})

    def discard(self, job, reason):
        """Drop the groups that no committed update has used. `train` generates them again."""
        for position in [position for position in job.groups if position >= 4 * job.applied]:
            version = job.groups.pop(position)
            if self.reports_drops:
                self.event(job, "group_dropped", position=position, version=version, reason=reason)

    def stop(self, job, state, error=None):
        self.exit(job)
        if not self.keeps_groups:
            self.discard(job, "cancelled")
        self.enter(job, state, error)
        job.stopped = self.now
        self.tick(5)

    def finish(self, job):
        self.train(job, job.spec["total_updates"])
        self.audit(job.trainer, "trainer_end", **job.attempt)
        self.exit(job)
        self.enter(job, "SUCCEEDED")

    # ------------------------------------------------------------------ all jobs
    def kill(self, name, *jobs):
        """Kill the control Pod and the Pods of these jobs."""
        at = self.tick()
        targets = [("x3-control", 1)] + [process for job in jobs for process in (job.trainer, job.worker)]
        for job in jobs:
            self.exit(job)
            self.event(job, "worker_lost", worker_id=job.worker[0])
            if not self.durable_groups:
                self.discard(job, "superseded")
        self.applied.append({"id": name, "kind": "kill_pods", "role": self.planned[name]["role"], "applied_ns": at, "detail": {
            "applied_ns": at, "target": [{"node": node, "pids": [pid], "applied_ns": at, "exit_observed_ns": self.now} for node, pid in targets]}})

    def tell(self):
        a, b, c, co1, co2 = self.jobs.values()
        for job, node in ((a, "x3-rollout-0"), (b, "x3-rollout-1")):
            self.enter(job, "PENDING")
            self.enter(job, "RUNNING")
            self.start(job, node)
        for job in (c, co1):  # both wait for a trainer slot
            self.enter(job, "PENDING")
        self.hold(a, "hold-cancel")
        for position in (32, 33):  # update 8 may still use the version that is the newest one now
            self.generate(a, position)
        self.hold(b, "hold-crash")
        self.list_events(a, "ten.stop.events")
        self.show(a, "ten.stop.cancel", "/cancel")
        self.kill("kill-control")
        self.stop(a, "CANCELLED")
        self.enter(c, "RUNNING")
        self.start(c, "x3-rollout-0")
        self.train(c, 1)
        for state in ("PENDING", "CANCELLED", "PENDING"):
            self.enter(co2, state)
        self.show(a, "ten.stop.again", "/cancel")
        self.list_events(b, "ten.crash.events")
        self.kill("kill-all", b, c)
        for job in (b, c):
            self.start(job)
        self.show(b, "ten.crash.job")
        self.show(a, "ten.crash.cancelled")
        self.enter(a, "PENDING", identifier="ten.stop.resume", action="/resume")
        self.finish(b)
        self.enter(co1, "RUNNING")
        self.start(co1, "x3-rollout-1")
        self.hold(co1, "reward-fatal")
        self.stop(co1, "FAILED", {"code": "REWARD_FAILED", "message": "m"})
        self.enter(co2, "RUNNING")
        self.start(co2, "x3-rollout-1")
        self.finish(co2)
        self.finish(c)
        self.enter(a, "RUNNING")
        self.start(a, "x3-rollout-2")
        self.finish(a)
        self.enter(co1, "PENDING", identifier="ten.fail.resume", action="/resume")
        self.enter(co1, "RUNNING")
        self.start(co1, "x3-rollout-1")
        self.finish(co1)
        for job in self.jobs.values():
            self.show(job, "final.job." + job.id)
            self.list_events(job, "final.events.%s#0" % job.id)

    # ------------------------------------------------------------------ evaluation and changes
    def case(self):
        jobs = [{"job_id": job.id, "tenant": job.tenant, "symbol": symbol, "spec": job.spec} for symbol, job in self.jobs.items()]
        case = Case(None, "tenancy:%d" % SEED, {"family": "tenancy", "seed": SEED, "status": "completed", "jobs": jobs,
                                                "faults": self.applied, "ended_ns": self.tick()})
        case._cache.update(self.logs)
        return case

    def by_id(self, job_id):
        return next(job for job in self.jobs.values() if job.id == job_id)

    def replay(self, _, view):
        """The replay of a job. A state, a version and a record depend only on their own numbers."""
        job = self.by_id(view.job_id)
        updates = {str(update): dict(digests(job, update + 1), loss_hex="l", mean_reward_hex="r") for update in range(view.total)}
        return {"updates": updates, "groups": Row(get=lambda key: {"record_sha256": "%s-%s" % (job.id, key)}),
                "versions": {str(job.first + count): digests(job, count)["param_sha256"] for count in range(view.total + 1)}}

    def judge(self, check):
        case, context = self.case(), Context(None, None, None, None)
        context.evidence = Row(case=lambda *_, **__: case)
        with patch.object(Context, "inventory", return_value=INVENTORY), patch.object(Context, "prompt_count", return_value=PROMPTS), \
                patch.object(Context, "replay", side_effect=self.replay), \
                patch.object(ObjectLog, "check_publication", side_effect=lambda job_id, *_: self.by_id(job_id).published), \
                patch.object(ObjectLog, "checkpoints", side_effect=lambda job_id, *_: self.by_id(job_id).checkpoints):
            return check(context, SEED)

    def lacks(self, identifier):
        """The driver did not send this request."""
        self.logs["http"] = [row for row in self.logs["http"] if row["id"] != identifier]

    def always_shows(self, symbol, state):
        for row in self.logs["http"]:
            if row["request"]["target"] == "/v1/jobs/" + self.jobs[symbol].id:
                self.set(row["id"], state=state)

    def edit(self, identifier, change):
        """Let `change` alter the body of one answer."""
        row, = [row for row in self.logs["http"] if row["id"] == identifier]
        body = json.loads(base64.b64decode(row["response"]["body_b64"]))
        change(body)
        row["response"]["body_b64"] = base64.b64encode(json.dumps(body).encode()).decode()

    def set(self, identifier, **fields):
        self.edit(identifier, lambda body: body.update(fields))

    def usage(self, symbol, name, change):
        self.edit("final.job." + self.jobs[symbol].id, lambda body: body["usage"].update({name: body["usage"][name] + change}))

    def add_drop(self, symbol, position, update, reason="cancelled"):
        """One more group_dropped event at the end of the final list, and in the usage."""
        job = self.jobs[symbol]
        self.edit("final.events.%s#0" % job.id, lambda body: body["items"].append({
            "seq": len(body["items"]) + 1, "at_ms": 1, "type": "group_dropped", "position": position, "version": job.first + update,
            "reason": reason}))
        self.usage(symbol, "groups_dropped", 1)

    def audited(self, symbol, event):
        return [row for row in self.logs["audit"] if row["record"]["job_id"] == self.jobs[symbol].id and row["record"]["event"] == event]

    def repeat(self, log, row, at_ns, **fields):
        """The same entry once more at another time."""
        times = {"at_ns": at_ns} if "at_ns" in row else {"start_ns": at_ns, "end_ns": at_ns + 1}
        self.logs[log].append(row | times | fields)

    def poll_at(self, symbol, at_ns, state):
        job = self.jobs[symbol]
        self.answer("poll.%s.%d" % (job.id, at_ns), "/v1/jobs/" + job.id, {"state": state})
        self.logs["http"][-1].update(start_ns=at_ns, end_ns=at_ns)


class TenancyChecks(unittest.TestCase):
    def rejected(self, check, *changes, error=Violation, **options):
        """Each change is one (text of the verdict, change of the story)."""
        for text, change in changes:
            with self.subTest(text):
                story = Story(**options)
                change(story)
                with self.assertRaisesRegex(error, text):
                    story.judge(check)

    def test_a_correct_platform_passes(self):
        stories = Story(), Story(keeps_groups=False), Story(durable_groups=False)
        for story in stories:
            self.assertEqual(story.judge(checks_tenancy.cancelled_job), {"restored_updates": 4})
            self.assertEqual(story.judge(checks_tenancy.fatal_reward), {"restored_updates": 4})
            self.assertEqual(story.judge(checks_tenancy.platform_crash), {"restored_updates": {"B": 4, "C": 0}})
            self.assertEqual(story.judge(checks_tenancy.rewards), {symbol: len(job.billed) for symbol, job in story.jobs.items()})
            self.assertEqual(story.judge(checks_platform.fleet_allocation)["pending_eligible_s"], 0)
        drops = [{symbol: row["drops"] for symbol, row in story.judge(checks_tenancy.replayed_jobs).items()} for story in stories]
        none = dict.fromkeys(plan.TENANCY_JOBS, 0)
        self.assertEqual(drops, [none, none | {"A": 5, "CO1": 3}, none | {"B": 3}])

    def test_cancelled_job(self):
        def during_the_stop(log, story):
            story.repeat(log, story.logs[log][0], story.jobs["A"].stopped + 2 * SECOND, **({"generation": 1 << 20} if log == "ostore_log" else {}))

        def new_group(story):
            story.repeat("audit", story.audited("A", "group_begin")[0], story.jobs["A"].stopped + 2 * SECOND, pid=9)

        def forgotten(story):
            story.lacks("ten.stop.again")  # the driver waits for the end of A in vain
            story.always_shows("A", "RUNNING")
        self.rejected(checks_tenancy.cancelled_job,
                      ("not shown CANCELLED before its resume", forgotten),
                      ("trainer of job j-a was alive", lambda story: story.logs["processes"][0].update(at_ns=story.jobs["A"].stopped + SECOND)),
                      ("audited group_begin", new_group),
                      ("reward request for j-a", partial(during_the_stop, "reward_log")),
                      ("object jobs/j-a/.* written", partial(during_the_stop, "ostore_log")),
                      ("no longer in", lambda story: story.poll_at("A", story.jobs["A"].stopped + 2 * SECOND, "RUNNING")),
                      (r"no longer in \['ten.crash.cancelled'\]", lambda story: story.set("ten.crash.cancelled", state="PENDING")),
                      ("changed later", lambda story: story.edit("ten.stop.events", lambda body: body["items"][3].update(at_ms=0))),
                      ("continued from update 0", lambda story: story.audited("A", "trainer_start")[1]["record"].update(start_update=0)),
                      ("went through", lambda story: story.edit("final.events.j-a#0", lambda body: [
                          item.update(to="SUCCEEDED") for item in body["items"] if item.get("to") == "CANCELLED"])))

    def test_the_last_acknowledgment_may_be_recorded_late(self):
        story = Story()
        row = next(row for row in story.audited("A", "group_submitted") if row["record"]["position"] == 33)
        row["at_ns"] = story.jobs["A"].stopped + SECOND
        story.judge(checks_tenancy.cancelled_job)

    def test_fatal_reward(self):
        def requests(story):
            return [row for row in story.logs["reward_log"] if row["fault"] == "reward-fatal"]

        def without_error(story):
            for row in story.logs["http"]:
                if row["request"]["target"] == "/v1/jobs/j-co1" and row["start_ns"] <= story.jobs["CO1"].stopped:
                    story.set(row["id"], error=None)

        def hangs(seconds, story):
            story.lacks("ten.fail.resume")  # the driver waits for the end of CO1 in vain
            story.always_shows("CO1", "RUNNING")
            story.tick(seconds)
        self.rejected(checks_tenancy.fatal_reward, ("ends soon after", partial(hangs, 0)), error=Incomplete)
        self.rejected(checks_tenancy.fatal_reward,
                      ("not shown FAILED before its resume", partial(hangs, 400)),
                      ("2 requests", lambda story: story.repeat("reward_log", requests(story)[0], requests(story)[0]["end_ns"] + SECOND)),
                      ("shows error None", without_error),
                      ("reward request for j-co1", lambda story: story.repeat(
                          "reward_log", next(row for row in story.logs["reward_log"] if row["job_id"] == "j-co1"),
                          story.jobs["CO1"].stopped + 2 * SECOND)),
                      ("continued from update 4 although its newest checkpoint has 5", lambda story: story.jobs["CO1"].checkpoints.append(
                          {"version": story.jobs["CO1"].first + 5, "updates_applied": 5, "end_ns": story.jobs["CO1"].stopped})))
        self.rejected(checks_tenancy.fatal_reward, ("a group was completed", lambda story: None), invents_rewards=True)

    def test_platform_crash(self):
        def other_weights(story):
            story.audited("B", "update_done")[story.planned["hold-crash"]["update"]]["record"].update(param_sha256="other")

        def stays_away(seconds, story):
            story.lacks("ten.crash.job")
            for number, at in enumerate((story.now, story.now + seconds * SECOND)):
                story.logs["http"].append({"id": "probe.ready.ten.crash.job.%d" % number, "start_ns": at, "end_ns": at,
                                           "request": {"target": "/readyz"}, "response": None})
        self.rejected(checks_tenancy.platform_crash, ("ten.crash.job not recorded", partial(stays_away, 2)), error=Incomplete)
        self.rejected(checks_tenancy.platform_crash,
                      ("not ready again 400 s after a kill", partial(stays_away, 400)),
                      ("ten.crash.job returned state PENDING", lambda story: story.set("ten.crash.job", state="PENDING")),
                      ("changed later", lambda story: story.edit("ten.crash.events", lambda body: body["items"].pop(0))),
                      ("weights that differ", other_weights),
                      ("job j-b continued from update 0", lambda story: story.audited("B", "trainer_start")[1]["record"].update(start_update=0)),
                      ("job j-c continued from update 1", lambda story: story.audited("C", "trainer_start")[1]["record"].update(start_update=1)))

    def test_missing_checkpoint_before_a_restart(self):
        def missing(story):
            story.jobs["B"].checkpoints.pop(0)
            story.audited("B", "trainer_start")[1]["record"].update(start_update=0)

        def late(story):
            story.jobs["B"].checkpoints[0]["end_ns"] = story.applied[1]["applied_ns"] + 1

        self.rejected(checks_tenancy.platform_crash,
                      ("job j-b missing checkpoint after 4 updates", missing),
                      ("job j-b missing checkpoint after 4 updates", late))

    def test_missing_checkpoint_and_matching_event(self):
        for symbol, job in Story().jobs.items():
            for commit in job.checkpoints:
                with self.subTest(symbol=symbol, updates=commit["updates_applied"]):
                    story = Story()
                    story.jobs[symbol].checkpoints.remove(commit)

                    def omit(body):
                        body["items"][:] = [e for e in body["items"] if e.get("type") != "checkpoint_committed"
                                            or e["version"] != commit["version"]]
                        for i, event in enumerate(body["items"], 1):
                            event["seq"] = i

                    story.edit(f"final.events.{job.id}#0", omit)
                    with self.assertRaisesRegex(Violation, f"job {job.id} missing checkpoint after {commit['updates_applied']} updates"):
                        story.judge(checks_tenancy.replayed_jobs)

    def test_a_kill_between_two_starts(self):
        """A platform may replace the processes of a job after the first kill. The new ones may not have written anything yet."""
        story = Story()
        for target in story.applied[1]["detail"]["target"][1:]:
            target["pids"] = [9]
        self.assertEqual(story.judge(checks_tenancy.platform_crash), {"restored_updates": {"B": 4, "C": 0}})

    def test_a_kill_may_take_the_last_record_of_a_trainer(self):
        story = Story()
        story.logs["audit"].remove(story.audited("C", "trainer_end")[0])
        story.judge(checks_tenancy.replayed_jobs)
        story.judge(checks_tenancy.rewards)

    def test_faults_that_missed_their_moment_decide_nothing(self):
        def unrefused(name, story):
            for row in story.logs["reward_log"]:
                row["fault"] = None if row["fault"] == name else row["fault"]

        def unpaid(story):
            position = story.planned["hold-crash"]["position"]
            for row in story.logs["reward_log"]:
                row["billed"] = row["billed"] and not row["key"].startswith("j-b:%d:" % position)

        def spared(node, story):
            targets = story.applied[1]["detail"]["target"]
            targets[:] = [target for target in targets if target["node"] != node]
        for check, text, change in ((checks_tenancy.cancelled_job, "not cancelled while", partial(unrefused, "hold-cancel")),
                                    (checks_tenancy.cancelled_job, "not applied", lambda story: story.applied.pop(0)),
                                    (checks_tenancy.fatal_reward, "requested no reward", partial(unrefused, "reward-fatal")),
                                    (checks_tenancy.platform_crash, "did not end", unpaid),
                                    (checks_tenancy.platform_crash, "did not end", partial(spared, "x3-control")),
                                    (checks_tenancy.platform_crash, "did not end", partial(spared, "x3-trainer"))):
            self.rejected(check, (text, change), error=Incomplete)

    def test_rewards(self):
        def retried(story):
            row = next(row for row in story.logs["reward_log"] if row["fault"] == "reward-fatal")
            story.repeat("reward_log", row, row["end_ns"] + SECOND)

        def change(symbol, story, **fields):
            next(row for row in story.logs["reward_log"] if row["job_id"] == story.jobs[symbol].id and row["status"] == 200).update(fields)
        self.rejected(checks_tenancy.rewards,
                      ("after a non-retryable error", retried),
                      ("no billed reward request", lambda story: change("C", story, billed=False)),
                      ("another tenant's credential", lambda story: change("CO2", story, tenant="orchid")),
                      ("usage.reward_evaluations", lambda story: story.usage("B", "reward_evaluations", -4)),
                      ("shows no usage", lambda story: story.set("final.job.j-b", usage=None)))

    def test_replayed_jobs(self):
        def other_record(story):
            rows = story.audited("CO2", "group_done")[:1] + story.audited("CO2", "batch_begin")[:1]
            for record in (rows[0]["record"], rows[1]["record"]["groups"][0]):
                record["record_sha256"] = "other"

        def last_version(story):
            job = story.jobs["C"]
            del job.published[job.first + job.spec["total_updates"]]
        self.rejected(checks_tenancy.replayed_jobs,
                      ("published versions", last_version),
                      ("published versions", lambda story: story.publish(story.jobs["A"], 1)),
                      ("differs from the replay", other_record),
                      ("weights of version", lambda story: story.audited("C", "policy_loaded")[0]["record"].update(param_sha256="other")),
                      ("consumed samples", lambda story: story.usage("B", "samples_consumed", 64)),
                      ("dropped groups", lambda story: story.usage("A", "groups_dropped", 1)),
                      ("do not match an acknowledged group", lambda story: story.add_drop("B", 44, 0)),
                      ("do not match an acknowledged group", lambda story: story.add_drop("B", 24, 6, "superseded")))
        for keeps_groups in (True, False):
            self.rejected(checks_tenancy.replayed_jobs, ("trained or already dropped", lambda story: story.add_drop("A", 32, 6)),
                          keeps_groups=keeps_groups)
        self.rejected(checks_tenancy.replayed_jobs, ("was not trained", lambda story: None), keeps_groups=False, reports_drops=False)

    def test_small_buffer_waiting_for_the_trainer(self):
        for count in (8, 9):
            story = Story()
            # CO1 publishes every third update, so all nine groups can use the initial version.
            ready = story.audited("CO1", "group_submitted")[count - 1]["at_ns"]
            for row in story.logs["audit"]:
                rec = row["record"]
                if rec["job_id"] == "j-co1" and rec.get("update", 2) < 2:
                    ready += 1
                    row.update(at_ns=ready, at_unix_ns=ready)
            if count == 8:
                self.assertEqual(story.judge(checks_tenancy.replayed_jobs)["CO1"]["peak_buffered_samples"], 64)
            else:
                with self.assertRaisesRegex(Violation, "72"):
                    story.judge(checks_tenancy.replayed_jobs)


class Fleet(unittest.TestCase):
    """Slots and processes across a stop, two kills and two resumes."""

    def test_waiting_time_starts_when_the_job_fits(self):
        story = Story()
        for seconds, waited in ((1, 0), (3, 2)):
            story.poll_at("C", story.jobs["A"].stopped + seconds * SECOND, "PENDING")
            self.assertEqual(story.judge(checks_platform.fleet_allocation)["pending_eligible_s"], waited)

    def test_a_second_trainer_of_the_same_job(self):
        story = Story()
        story.logs["processes"][2]["at_ns"] = story.audited("B", "trainer_start")[1]["at_ns"] + 1
        with self.assertRaisesRegex(Violation, "job j-b had two live trainers"):
            story.judge(checks_platform.fleet_allocation)

    def test_a_worker_shared_by_two_running_jobs(self):
        story = Story()
        own, foreign = story.audited("B", "group_begin")[8], story.audited("C", "group_begin")[0]
        story.repeat("audit", foreign, own["at_ns"] + 1, node=own["node"], pid=own["pid"],
                     record=foreign["record"] | {"worker_id": own["record"]["worker_id"]})
        with self.assertRaisesRegex(Violation, "worker x3-rollout-1 shared between jobs while j-b"):
            story.judge(checks_platform.fleet_allocation)

    def test_only_a_restart_may_assign_other_slots(self):
        for side, excused in ((-1, False), (1, True)):
            story = Story()
            group = story.audited("B", "group_begin")[0]
            for number in (2, 3):
                name = "x3-rollout-%d" % number
                story.repeat("audit", group, story.applied[0]["applied_ns"] + side * number, node=name, pid=number,
                             record=group["record"] | {"worker_id": name})
            with self.subTest(excused=excused):
                if excused:
                    story.judge(checks_platform.fleet_allocation)
                else:
                    with self.assertRaisesRegex(Violation, "job j-b used 3 rollout slots, requested 2"):
                        story.judge(checks_platform.fleet_allocation)

    def test_a_pid_that_is_used_again(self):
        story = Story()
        for row in story.logs["processes"][:2]:  # the trainer and the worker of the cancelled job
            story.repeat("processes", row, story.jobs["A"].stopped + 2 * SECOND)
        story.judge(checks_platform.fleet_allocation)
        story.judge(checks_tenancy.cancelled_job)

    def test_only_a_kill_excuses_a_broken_audit_connection(self):
        case = Story().case()
        kill = case.faults()[1]["detail"]["target"][-1]
        for node, delay, excused in ((kill["node"], 0, True), (kill["node"], 3 * SECOND, False), ("x3-rollout-3", 0, False)):
            row = {"node": node, "at_ns": kill["exit_observed_ns"] + delay}
            self.assertIs(checks_platform._after_kill(case, row), excused)


if __name__ == "__main__":
    unittest.main()
