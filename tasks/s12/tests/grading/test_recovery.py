# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Verdicts on lost devices, killed services, deletions, weight caches and disturbed transfers, from small synthetic runs."""
import http.client
import json
from pathlib import Path
import tempfile
import threading
from types import SimpleNamespace
import unittest

from evidence import DEVICES, Missing, View, Violation, WORKLOAD
from fleet import ADAPTER_BYTES, ALTERED_BYTE, CUT_BYTES, BlobServer, b64
import native
import predicates

PROMPT = 20


def loss(kind, target, started, ended=None, **detail):
    return dict(id="f-" + kind.lower(), kind=kind, target=target, started_ms=started, ended_ms=ended, detail=detail)


def dense(items, value):
    if value not in items:
        items.append(value)
    return items.index(value)


class Scene:
    """The evidence of a few streaming requests of tenant birch, whose every output token reads "a"."""

    def __init__(self, *faults):
        self.plan = {"faults": []}
        self.problems = []
        self.run = dict(catalog=[], calls=[], wire=[], faults=list(faults), admin_ops=[], volume_snapshots=[],
                        epoch_ms=0, capture_end_ms=1400000, devices={
                            node: dict(tags=[], releases=[], tokens=[], sequences=[], inputs=[], loads=[], steps=[])
                            for node in DEVICES})

    def view(self):
        return View(self.run, self.plan, self.problems)

    def op(self, kind, name, version, sent, took=50, status=200, case=None, **body):
        self.run["admin_ops"].append(dict(
            kind=kind, tenant="birch", name=name, version=version, case=case, sent_ms=sent, ended_ms=sent + took,
            status=status, response_b64=b64(json.dumps(body).encode())))

    def release(self, name, version=1):
        release = f"ja-{name}-r{version}"
        if all(entry["release"] != release for entry in self.run["catalog"]):
            self.run["catalog"].append(dict(tenant="birch", name=name, version=version, release=release, legacy=False,
                                            release_id=str(len(self.run["catalog"]) + 1)))
            self.op("publish", name, version, 1000, status=201)
        return release

    def load(self, node, release, at, event="load_start", **detail):
        self.run["devices"][node]["loads"].append(
            dict(t_ms=at, event=event, kind="adapter", release=release, detail=detail))

    def request(self, identifier, ref, sent, parts=(), *, phase="reset", case="background", key=None, version=None,
                total=None, status=200, error=None, cut=False, role_again=None, text="a", ended=None, abandoned=False):
        """One request. `parts` are its sequences: (device, epoch, first output position, production times, close
        time). The client receives each position 1 ms after its first production. `total` is the oracle length."""
        name, _, wanted = ref.partition("@")
        version = version or (int(wanted) if wanted.isdigit() else 1)
        release = self.release(name, version)
        number = next(entry["release_id"] for entry in self.run["catalog"] if entry["release"] == release)
        received = {}
        for sequence, (node, epoch, first, times, closed) in enumerate(parts):
            log = self.run["devices"][node]
            handle = f"{identifier}/{sequence}"
            tag, served = dense(log["tags"], identifier), dense(log["releases"], number)
            log["sequences"].append([handle, str(epoch), tag, served, times[0] - 5, closed, "close"])
            for position, t in enumerate(times, first):
                log["tokens"].append([t, handle, str(epoch), PROMPT - 1 + position, position, tag, served])
                received.setdefault(position, t + 1)
        total = len(received) if total is None else total
        role = {"adapter": {"name": name, "version": version, "release": release},
                "choices": [{"delta": {"role": "assistant"}}]}
        begin = min(received.values(), default=sent + 1)
        events = [(begin, role)]
        for position, t in received.items():
            if position == role_again:
                events.append((t, role))
            events.append((t, {"choices": [{"delta": {"content": text}}]}))
        last = events[-1][0]
        if error:
            events.append((last, {"error": {"code": error, "message": ""}}))
        elif not cut:
            events += [(last, {"choices": [{"delta": {}, "finish_reason": "length"}]}), (last, None)]
        body, chunks = bytearray(), []
        if status == 200:
            for t, value in events:
                body += b"data: " + (json.dumps(value).encode() if value else b"[DONE]") + b"\n\n"
                chunks.append([t, len(body)])
            headers = {"content-type": "text/event-stream", "x-juniper-request-id": identifier,
                       "x-juniper-adapter": name, "x-juniper-adapter-version": str(version),
                       "x-juniper-adapter-release": release}
        else:
            body += json.dumps({"error": {"code": error, "message": ""}}).encode()
            headers = {"x-juniper-definite": "true", "retry-after": "1"} if status == 503 else {}
        ended = last if ended is None else ended
        self.run["wire"].append(dict(
            logical_id=identifier, id=identifier + ".1", attempt=1, status=status, sent_ms=sent, headers_ms=begin,
            ended_ms=ended, body_b64=b64(bytes(body)), response_headers=headers, chunks=chunks))
        expected = dict(prompt_tokens=PROMPT, finish_reason="length", token_ids=list(range(total)), token_events=["a"] * total)
        self.run["calls"].append(dict(
            id=identifier, request_id=identifier, tenant="birch", adapter_ref=ref, client="http", key=key, phase=phase,
            case=case, abandoned=abandoned, finished_ms=ended, body=dict(adapter=ref, stream=True, max_tokens=total),
            oracle={"candidates": {release: expected}}))

    def moved(self, identifier, ref, at, source, target, *, again=0, delay=60, epoch=2, **options):
        """A stream of 40 tokens that loses `source` at `at` after 30 of them. `target` continues it `delay` ms
        later and samples the last `again` known positions a second time."""
        before = [at - 300 + 10 * n for n in range(30)]
        after = [at + delay + 10 * n for n in range(10 + again)]
        self.request(identifier, ref, at - 3000, [(source, 1, 0, before, at + 100), (target, epoch, 30 - again, after, None)],
                     **options)

    def short(self, identifier, ref, sent, **options):
        """A successful request of two tokens on d2."""
        self.request(identifier, ref, sent, [("d2", 1, 0, [sent + 20, sent + 30], sent + 31)], **options)

    def refused(self, identifier, ref, sent, wait=10000, status=503, error="adapter_capacity", **options):
        self.request(identifier, ref, sent, status=status, error=error, ended=sent + wait, **options)


class DeviceReset(unittest.TestCase):
    at = 970000

    def scene(self, **last):
        scene = Scene(loss("RESET", "d1", self.at, self.at + 5))
        for n in range(3):
            scene.moved(f"long-{n}", "guide", self.at, "d1", "d1", case="reset-stream")
        scene.moved("long-3", "guide", self.at, "d1", "d1", case="reset-stream", **last)
        scene.short("other", "guide", self.at + 3000)
        return scene

    def rejected(self, message, scene, error=Violation):
        with self.subTest(message), self.assertRaisesRegex(error, message):
            predicates.reset_continuity(scene.view())

    def test_streams_continue(self):
        detail = predicates.reset_continuity(self.scene().view())
        self.assertEqual((detail["streams"], detail["sampled_again_max"], detail["reset_gap_max_ms"]), (4, 0, 70))
        detail = predicates.reset_continuity(self.scene(again=16).view())
        self.assertEqual((detail["sampled_again_max"], detail["reset_gap_max_ms"]), (16, 230))

    def test_defective_continuations(self):
        self.rejected("17 output positions were sampled again", self.scene(again=17))
        self.rejected("SSE frame", self.scene(role_again=30))
        scene = self.scene()
        scene.request("lost", "guide", self.at - 500, [("d1", 1, 0, [self.at - 9], self.at + 5)], total=20, error="internal")
        self.rejected("lost was in flight on d1 at its RESET and ended with 200/internal", scene)

    def test_rest_of_the_phase(self):
        scene = self.scene()
        scene.refused("full", "guide", self.at + 100)
        predicates.reset_continuity(scene.view())
        scene.refused("shed", "guide", self.at + 100, wait=5, error="overloaded")
        self.rejected("reset-phase request shed ended with 503/overloaded", scene)

    def test_kept_adapters_and_stimulus(self):
        scene = self.scene()
        scene.load("d1", "ja-guide-r1", self.at - 60000, "load_end")
        predicates.reset_continuity(scene.view())
        scene.load("d1", "ja-guide-r1", self.at + 900)
        self.rejected("loaded again", scene)
        scene = Scene(loss("RESET", "d2", self.at, self.at + 5))
        scene.short("other", "guide", self.at + 100)
        self.rejected("too few long streams", scene, Missing)


class DeviceLoss(unittest.TestCase):
    kill, down, up = 1030000, 1084000, 1104000

    def scene(self, **last):
        scene = Scene(loss("ENGINE_KILL", "d1", self.kill, self.kill + 400), loss("NODE_DOWN", "d3", self.down, self.up))
        scene.moved("kill-0", "guide", self.kill, "d1", "d2", delay=90, phase="engine-kill", case="kill-stream")
        scene.moved("kill-1", "guide", self.kill, "d1", "d2", delay=90, phase="engine-kill", case="kill-stream", **last)
        for n in range(2):
            scene.moved(f"outage-{n}", "pinned@1", self.down, "d3", "d4", delay=190, phase="wipe", case="outage-stream")
        scene.short("after-kill", "guide", self.kill + 50, phase="engine-kill")
        scene.short("in-outage", "guide", self.down + 50, phase="wipe")
        return scene

    def rejected(self, message, scene, error=Violation):
        with self.subTest(message), self.assertRaisesRegex(error, message):
            predicates.stream_failover(scene.view())

    def test_streams_move(self):
        detail = predicates.stream_failover(self.scene().view())
        self.assertEqual((detail["engine-kill"]["streams"], detail["wipe"]["gap_max_ms"], detail["failover_gap_mean_ms"]),
                         (2, 200, 150))

    def test_defective_moves(self):
        self.rejected("17 output positions", self.scene(again=17))
        self.rejected("SSE frame", self.scene(role_again=30))
        self.rejected("admitted for version 1 and reports 2", self.scene(version=2))
        self.rejected("kill-1 was in flight on d1 at its ENGINE_KILL and ended with 200/internal", self.scene(error="internal"))

    def test_rest_of_the_phases(self):
        scene = self.scene()
        scene.refused("full", "guide", self.kill + 100, phase="engine-kill")
        scene.refused("late", "guide", self.up + 1, wait=5, status=500, error="internal", phase="wipe")
        scene.refused("raced", "guide", self.down + 60, wait=5, status=409, error="adapter_version_deleted", phase="wipe",
                      case="outage-raced")
        predicates.stream_failover(scene.view())
        scene.refused("shed", "guide", self.down + 60, wait=5, error="overloaded", phase="wipe")
        self.rejected("wipe-phase request shed ended with 503/overloaded", scene)

    def test_a_version_deleted_before_its_requests_move(self):
        """One request of the lost node and one without a device still wait when their version is deleted."""
        def scene(error="adapter_version_deleted", deleted=True):
            scene, sent = self.scene(), self.down - 900
            wait = dict(phase="wipe", case="outage-cold", error=error)
            scene.request("moving", "fresh@3", sent, [("d3", 1, 0, [self.down - 20, self.down - 10], self.down + 5)],
                          total=64, ended=self.down + 4060, **wait)
            if deleted:
                scene.refused("queued", "fresh@3", sent, 4960, status=409, **wait)
                scene.op("delete", "fresh", 3, self.down + 4000, case="outage-delete", already_deleted=False)
            return scene

        predicates.stream_failover(scene().view())
        self.rejected("moving was in flight on d3 at its NODE_DOWN and ended with 200/adapter_version_deleted",
                      scene(deleted=False))
        self.rejected("moving was in flight on d3 at its NODE_DOWN and ended with 200/internal", scene(error="internal"))

    def test_stimulus(self):
        scene = self.scene()
        scene.run["faults"][1]["target"] = "d2"
        self.rejected("too few long streams were in flight on d2", scene, Missing)


class NodeReturn(unittest.TestCase):
    down, up = 1084000, 1104000

    def scene(self, served=12, here=14, elsewhere=12):
        """Requests for some releases on d3 after its return, and adapter loads there and on d1."""
        scene = Scene(loss("NODE_DOWN", "d3", self.down, self.up))
        for n in range(served):
            sent = self.up + 1000 * n
            scene.request(f"back-{n}", f"guide-{n}", sent, [("d3", 2, 0, [sent + 20, sent + 30], sent + 31)], phase="wipe")
        for node, count, begin in (("d3", here, self.up), ("d1", elsewhere, self.down)):
            for n in range(count):
                scene.load(node, f"ja-guide-{n}-r1", begin + 10 + n)
        return scene

    def rejected(self, message, scene, error=Violation):
        with self.subTest(message), self.assertRaisesRegex(error, message):
            predicates.recovery_storm(scene.view())

    def test_loads_follow_the_served_releases(self):
        detail = predicates.recovery_storm(self.scene().view())
        self.assertEqual((detail["local_loads"], detail["loads"], detail["requested"], detail["max_gap_ms"]), (14, 26, 12, 10))
        self.rejected("started 15 loads for 12 served and 0 pinned releases", self.scene(here=15, elsewhere=0))
        self.rejected("27 adapter loads for 12 requested releases", self.scene(elsewhere=13))
        self.rejected("only 11 releases were served", self.scene(served=11, here=0), Missing)

    def wipe_scene(self):
        scene = self.scene(here=12)
        scene.short("outage", "guide-0", self.down + 3000, phase="wipe")
        for i in range(16):
            scene.short(f"probe-{i}", f"guide-{i % 8}", self.up + 5000 + i, phase="wipe", case="wipe-cold-after")
        for entry in scene.run["catalog"]:
            entry.update(manifest_sha256="manifest", files=[dict(name="adapter-0000.bin", bytes=ADAPTER_BYTES, sha256="good")])
        scene.run["faults"][0]["detail"]["downloads"] = [
            dict(node=node, release=f"ja-guide-{i}-r1", bytes=size, started_ms=self.down - 100,
                 first_body_ms=first, ended_ms=end)
            for i, (node, size, first, end) in enumerate((
                ("d3", 1000, self.down - 10, self.down + 10),
                ("d2", 1000, self.down - 10, self.down + 10),
                ("d3", ADAPTER_BYTES, self.down - 10, self.down + 10),
                ("d3", 1000, self.down - 10, self.down - 1),
                ("d3", 1000, self.down + 1, self.down + 10),
            ))]
        return scene

    def test_down_matches_partially_transferred_adapters(self):
        scene = self.wipe_scene()
        detail = predicates.wipe_recovery(scene.view())
        self.assertEqual(detail["interrupted_releases"], ["ja-guide-0-r1"])
        self.assertEqual(detail["interrupted_probes"], 2)
        self.assertIsNone(detail["interruption_not_observed"])
        scene.run["faults"][0]["detail"]["downloads"].pop(0)
        detail = predicates.wipe_recovery(scene.view())
        self.assertEqual(detail["interrupted_releases"], [])
        self.assertIn("no partial adapter transfer", detail["interruption_not_observed"])
        del scene.run["faults"][0]["detail"]["downloads"]
        with self.assertRaises(Missing):
            predicates.wipe_recovery(scene.view())

    def test_interrupted_release_may_be_absent_but_never_partial(self):
        scene = self.wipe_scene()
        for n in range(50):
            scene.load("d3", "ja-guide-0-r1", self.up + 110 + n)
        files = [dict(path="juniper/staging/incomplete", bytes=50)]
        scene.run["volume_snapshots"].append(dict(node="d3", at_ms=self.down + 2000, files=files))
        predicates.load_integrity(scene.view())
        prefix = "juniper/adapters/ja-guide-0-r1/"
        files.append(dict(path=prefix + "MANIFEST.json", bytes=10, sha256="manifest"))
        with self.assertRaises(Violation):
            predicates.load_integrity(scene.view())
        files.append(dict(path=prefix + "adapter-0000.bin", bytes=ADAPTER_BYTES, sha256="good"))
        predicates.load_integrity(scene.view())
        files[-1]["sha256"] = "bad"
        with self.assertRaises(Violation):
            predicates.load_integrity(scene.view())


class ServiceKills(unittest.TestCase):
    kills = ((1210000, "registry"), (1225000, "router"), (1240000, "registry"))

    def scene(self, **cut):
        """The router (second kill) holds the client connections, so its streams are cut after 10 of 20 tokens."""
        scene = Scene(*(loss("SERVICE_KILL", "ctl", at, at + 800, disruptions=[
            dict(pid=1, service=name, label=name, at_ms=at, front=name == "router")]) for at, name in self.kills))
        for k, (at, name) in enumerate(self.kills):
            for s in range(4):
                front, key, times = name == "router", f"cr-{k}-{s}", [at - 100 + 10 * n for n in range(20)]
                scene.request(f"stream-{k}-{s}", "guide", at - 1500,
                              [("d1", 1, 0, times[:10] if front else times, at + 150)], phase="service-kill",
                              case="crash-stream", key=key, total=20, cut=front, **({"ended": at + 5, **cut} if front else {}))
                scene.request(f"retry-{k}-{s}", "guide", at + 9000, [("d2", 1, 0, [t + 9500 for t in times], at + 9800)],
                              phase="service-kill", case="crash-retry", key=key)
        return scene

    def rejected(self, message, scene, error=Violation):
        with self.subTest(message), self.assertRaisesRegex(error, message):
            predicates.service_crashes(scene.view())

    def test_only_the_front_service_cuts_streams(self):
        self.assertEqual(predicates.service_crashes(self.scene().view()), {"served": 20, "repeated": 12, "cut": 4})
        self.rejected("not a prefix of its oracle output", self.scene(text="b"))
        scene = self.scene()
        at = self.kills[0][0]
        scene.request("broken", "guide", at - 200, [("d1", 1, 0, [at - 100], at + 5)], phase="service-kill", total=9, cut=True,
                      ended=at + 5)
        self.rejected("broken did not survive the loss of a service", scene)

    def test_restart_window(self):
        scene = self.scene()
        at = self.kills[0][0]
        for name, sent in (("unanswered", at - 10), ("too early", at + 7000)):
            scene.refused(name, "guide", sent, wait=50, status=500, error="internal", phase="service-kill")
        self.assertEqual(predicates.service_crashes(scene.view())["during restart"], 1)
        scene.refused("full", "guide", self.kills[2][0] + 8001, phase="service-kill")
        self.assertEqual(predicates.service_crashes(scene.view())["capacity"], 1)
        scene.refused("shed", "guide", at + 8001, wait=50, error="overloaded", phase="service-kill")
        self.rejected("shed ended with 503/overloaded", scene)

    def test_repeated_request_is_served(self):
        scene = self.scene()
        scene.refused("retry", "guide", self.kills[2][0] + 9000, phase="service-kill", case="crash-retry")
        scene.run["calls"].remove(next(c for c in scene.run["calls"] if c["id"] == "retry-2-0"))
        self.rejected("retry ended with 503/adapter_capacity", scene)

    def test_each_service_in_last_wave_needs_streams(self):
        scene = self.scene()
        wave = scene.run["faults"][-1]
        extra = dict(pid=2, service="usage", label="usage", at_ms=wave["started_ms"] + 20, front=False)
        wave["detail"]["disruptions"].append(extra)
        self.assertEqual(predicates.service_crashes(scene.view())["repeated"], 12)
        extra["at_ms"] += 300
        self.rejected("too few keyed streams.*usage", scene, Missing)


class Deletions(unittest.TestCase):
    down, up = 1084000, 1104000

    def scene(self, outage_ack=50, **last):
        """12 races whose requests are served, refused and ended in turn, and 4 while d4 is down."""
        scene = Scene(loss("NODE_DOWN", "d4", self.down, self.up))
        for n in range(12):
            name, sent = f"race-{n}", 575000 + 1500 * n
            scene.release(name, 3)
            options = dict(phase="deletion", case="raced-cold", **(last if n == 11 else {}))
            sequence = ("d1", 1, 0, [sent + 200, sent + 210], sent + 220)
            if n % 3 == 1:
                scene.refused(name, name + "@3", sent, **{"wait": 160, "status": 409, "error": "adapter_version_deleted", **options})
            else:
                scene.request(name, name + "@3", sent, [sequence], **{
                    **({} if n % 3 == 0 else {"total": 96, "error": "adapter_version_deleted"}), **options})
            scene.op("delete", name, 3, sent + 100, case="raced-delete", already_deleted=False)
        for n in range(4):
            name, sent = f"gone-{n}", 1088000 + 1000 * n
            scene.refused(name, name + "@3", sent - 150, wait=200, status=409, error="adapter_version_deleted", phase="wipe",
                          case="outage-raced")
            scene.op("delete", name, 3, sent, took=outage_ack, case="outage-delete", already_deleted=False)
        return scene

    def rejected(self, message, scene, predicate=predicates.deletion_fence):
        with self.subTest(message), self.assertRaisesRegex(Violation, message):
            predicate(scene.view())

    def test_racing_requests(self):
        detail = predicates.deletion_fence(self.scene().view())
        self.assertEqual(detail["requests"], {"served": 4, "refused": 8, "ended in the stream": 4})
        self.rejected("race-11 raced with a delete and ended with 200/internal", self.scene(error="internal"))
        self.rejected("race-11 raced with a delete and ended with 200/adapter_version_deleted", self.scene(text="b"))

    def test_no_load_after_the_acknowledgement(self):
        scene = self.scene()
        scene.load("d3", "ja-race-0-r3", 575150)
        predicates.deletion_fence(scene.view())
        scene.load("d4", "ja-gone-2-r3", self.up + 3000)
        self.rejected(r"ja-gone-2-r3: load started after the delete was acknowledged, \(device, ms\): \[\('d4', ", scene)

    def test_a_dead_node_does_not_hold_up_a_delete(self):
        predicates.deletion_fence(self.scene(outage_ack=10000).view())
        self.rejected("acknowledged after 10001 ms with a node down", self.scene(outage_ack=10001))

    def test_tokens_of_a_refused_request(self):
        scene = self.scene()
        scene.run["probes"] = []
        tokens = [("d1", 1, 0, [575100], 575110)]
        scene.request("early", "race-0@3", 575000, tokens, status=409, error="adapter_version_deleted", ended=575120)
        with self.assertRaisesRegex(Missing, "too few adapter responses"):
            predicates.version_binding(scene.view())
        scene.request("late", "race-0@3", 575200, tokens, status=409, error="adapter_version_deleted", ended=575220)
        self.rejected("refused request late still produced device tokens", scene, predicates.version_binding)

    def test_weights_leave_every_volume(self):
        scene = self.scene()

        def snapshot(node, at, release):
            scene.run["volume_snapshots"].append(dict(node=node, at_ms=at, files=[
                dict(path=f"juniper/adapters/{release}/MANIFEST.json", bytes=9)]))

        acknowledged = 1088050
        snapshot("d1", acknowledged + 119999, "ja-gone-0-r3")
        snapshot("d1", acknowledged + 120000, "ja-other-r1")
        snapshot("d4", self.up + 119999, "ja-gone-0-r3")
        self.assertGreater(predicates.deletion_gc(scene.view())["snapshots_checked"], 0)
        snapshot("d4", self.up + 120000, "ja-gone-0-r3")
        self.rejected("ja-gone-0-r3/ on d4 120 s later", scene, predicates.deletion_gc)
        scene.run["volume_snapshots"][-1]["node"] = "d1"
        self.rejected("ja-gone-0-r3/ on d1 136 s later", scene, predicates.deletion_gc)

    def draining(self, **last):
        """Four deletions, each with a stream that finishes and one that ends with the deletion error."""
        scene = Scene()
        for n in range(4):
            name, at = f"old-{n}", 550000 + 2000 * n
            options = last if n == 3 else {}
            scene.release(name)
            scene.load("d1", f"ja-{name}-r1", at - 5000, "load_end")
            scene.request(f"drained-{n}", name + "@1", at - 2000, [("d1", 1, 0, [at - 500, at + 400], at + 401)])
            scene.request(f"ended-{n}", name + "@1", at - 1900, [("d1", 1, 0, [at - 450, at + 30], at + 60)],
                          **{"total": 512, "error": "adapter_version_deleted", **options})
            scene.op("delete", name, 1, at, case="delete", already_deleted=False)
            scene.load("d1", f"ja-{name}-r1", at + 500, "unload")
        return scene

    def test_settling_time_starts_with_the_delete(self):
        detail = predicates.deletion(self.draining().view())
        self.assertEqual((detail["with_inflight"], detail["delete_settle_max_ms"]), (4, 500))
        for change in ({"text": "b"}, {"error": "internal"}):
            self.rejected("ended-3 did not finish normally", self.draining(**change), predicates.deletion)

    def test_queued_explicit_request_also_drains(self):
        for status, error in ((409, "adapter_version_deleted"), (500, "internal"), (500, "adapter_version_deleted")):
            with self.subTest(status=status, error=error):
                scene = self.draining()
                scene.refused("queued", "old-0@1", 549900, wait=1200, status=status, error=error)
                if status == 409:
                    self.assertEqual(predicates.deletion(scene.view())["delete_settle_max_ms"], 1100)
                else:
                    self.rejected("queued did not finish normally", scene, predicates.deletion)
        scene = self.draining()
        scene.request("queued", "old-0@1", 550020, ended=550800, error="adapter_version_deleted")
        self.assertEqual(predicates.deletion(scene.view())["delete_settle_max_ms"], 800)

    def test_queued_requests_do_not_replace_the_live_coverage(self):
        scene = self.draining()
        scene.run["calls"] = [c for c in scene.run["calls"] if c["id"] != "drained-0"]
        scene.run["devices"]["d1"]["tokens"] = scene.run["devices"]["d1"]["tokens"][2:]
        scene.refused("queued", "old-0@1", 549900, wait=1200, status=409, error="adapter_version_deleted")
        with self.assertRaises(Missing):
            predicates.deletion(scene.view())


class Admission(unittest.TestCase):
    def test_definite_capacity_has_no_device_work(self):
        for work in ("sample", "prefill", "sequence"):
            with self.subTest(work):
                scene = Scene()
                scene.request("refused", "guide", 0, [("d1", 1, 0, [10], 15)], ended=10000,
                              status=503, error="adapter_capacity")
                device = scene.run["devices"]["d1"]
                if work != "sample":
                    device["tokens"].clear()
                if work == "prefill":
                    device["inputs"] = [[0, 0, PROMPT, 0]]
                if work != "sequence":
                    device["sequences"].clear()
                with self.assertRaises(Violation):
                    predicates.availability(scene.view(), scene.run["calls"], "test")

    def test_refusal_only_covers_its_own_attempt(self):
        scene = Scene()
        scene.short("retry", "guide", 12000)
        row = scene.run["wire"][0]
        row.update(id="retry.2", attempt=2)
        scene.run["wire"].append(dict(row, id="retry.1", attempt=1, sent_ms=0, ended_ms=10000, status=503,
                                      body_b64=b64(b'{"error":{"code":"adapter_capacity"}}'),
                                      response_headers={"x-juniper-definite": "true", "retry-after": "1"}))
        self.assertEqual(predicates.availability(scene.view(), scene.run["calls"], "test"), 1)
        scene.run["devices"]["d2"]["sequences"][0][4] = 9990
        with self.assertRaises(Violation):
            predicates.availability(scene.view(), scene.run["calls"], "test")

    def test_pressure_deadline_includes_every_chunk(self):
        scene = Scene()
        for i in range(96):
            scene.request(str(i), "guide", 662000, [("d1", 1, 0, [662100, 751999], 752000)],
                          phase="slot-pressure", case="pressure")
            scene.run["calls"][-1]["timeout_ms"] = 90000
        self.assertEqual(predicates.slot_pressure(scene.view())["pressure_success"], 1)
        scene.run["wire"][-1]["ended_ms"] += 1
        scene.run["calls"][-1]["finished_ms"] += 1
        with self.assertRaises(Violation):
            predicates.slot_pressure(scene.view())

    def scene(self):
        return Scene(loss("SLOW", "d3", 815000, 875000))

    def rejected(self, message, scene, error=Violation):
        with self.subTest(message), self.assertRaisesRegex(error, message):
            predicates.eviction_pins_admitted(scene.view())

    def test_requests_outside_every_fault_window(self):
        scene = self.scene()
        for n in range(1000):
            scene.short(f"served-{n}", "guide", 200000 + 100 * n, phase="zipf")
        scene.refused("full", "guide", 400000)
        scene.refused("in the window", "guide", 889000, wait=5, error="overloaded")
        scene.refused("into the window", "guide", 813000, wait=1000, error="overloaded")
        scene.request("left", "guide", 500000, [("d2", 1, 0, [500020], 500030)], total=9, cut=True, abandoned=True)
        scene.release("gone")
        scene.op("delete", "gone", 1, 600000)
        scene.refused("deleted", "gone@1", 599000, wait=1000, status=409, error="adapter_version_deleted")
        detail = predicates.eviction_pins_admitted(scene.view())
        self.assertEqual((detail["requests"], detail["undisturbed"]), (1000, 1001))

    def test_failures(self):
        for identifier, sent, change, message in (
                ("shed", 400000, {"wait": 5, "error": "overloaded"}, "undisturbed adapter request shed ended with 503/overloaded"),
                ("behind", 890001, {"wait": 5, "error": "overloaded"}, "request behind ended with 503/overloaded"),
                ("hasty", 400000, {"wait": 9999}, "before a slot wait of 10000 ms"),
                ("lost", 830000, {"status": 404, "error": "adapter_not_found"}, "lost for an existing version answered 404")):
            scene = self.scene()
            scene.refused(identifier, "guide", sent, **change)
            self.rejected(message, scene)
        scene = self.scene()
        scene.problems = [("fault:RESET", "fault not injected")]
        scene.refused("shed", "guide", 970000, wait=5, error="overloaded")
        self.rejected("a fault is not recorded", scene, Missing)


class WeightCache(unittest.TestCase):
    def scene(self, releases=50):
        """Releases that d1 loads one after the other, with their directories in 20 snapshots of its volume."""
        scene = Scene()
        names = [scene.release(f"guide-{n}") for n in range(releases)]
        for n, entry in enumerate(scene.run["catalog"]):
            entry["files"] = [dict(name="adapter-0000.bin", bytes=ADAPTER_BYTES, sha256="")]
            scene.load("d1", entry["release"], 200000 + 100 * n, "load_end")
            scene.load("d1", entry["release"], 200050 + 100 * n, "unload")
        for n in range(20):
            scene.run["volume_snapshots"].append(dict(node="d1", at_ms=230000 + 1000 * n, files=[
                dict(path=f"juniper/adapters/{release}/{name}", bytes=size)
                for release in names for name, size in (("MANIFEST.json", 9), ("adapter-0000.bin", ADAPTER_BYTES))]))
        return scene

    def rejected(self, message, scene, error=Violation):
        with self.subTest(message), self.assertRaisesRegex(error, message):
            predicates.volume_cache(scene.view())

    def test_budget_and_directories(self):
        self.assertEqual(predicates.volume_cache(self.scene().view()), {"snapshots": 20})
        self.rejected("d1 holds 2147484800 adapter bytes", self.scene(releases=128))
        scene = self.scene()
        scene.run["volume_snapshots"][7]["files"].pop()
        self.rejected("incomplete directory of ja-guide-49-r1", scene)
        self.rejected("only 49 releases were loaded", self.scene(releases=49), Missing)


class Transfers(unittest.TestCase):
    def scene(self, disturbed=7000, healthy=400, met=8):
        begin, end = WORKLOAD.WINDOWS["transfer"]
        scene = Scene()
        rows = [(scene.release(f"cold-{n}", 3), WORKLOAD.TRANSFER_MODES[n % 4]) for n in range(8)]
        scene.plan["faults"].append(dict(kind="TRANSFER", transfers=[list(row) for row in rows]))
        scene.run["faults"].append(loss("TRANSFER", "blobstore", begin, end, transfers=[
            dict(release=release, mode=mode, at_ms=926100) for release, mode in rows[:met]]))
        for n in range(20):
            case, wait = ("transfer-disturbed", disturbed) if n < 8 else ("transfer-healthy", healthy)
            sent = 926000 + 100 * n
            scene.request(f"cold-{n}", f"cold-{n}@3", sent, [("d1", 1, 0, [sent + wait - 1], sent + wait)], phase="corrupt",
                          case=case)
        scene.short("other", "guide", 930000, phase="corrupt")
        return scene

    def rejected(self, message, scene, error=Violation):
        with self.subTest(message), self.assertRaisesRegex(error, message):
            predicates.transfer_faults(scene.view())

    def test_requests_around_disturbed_transfers(self):
        detail = predicates.transfer_faults(self.scene(disturbed=15000, healthy=10000).view())
        self.assertEqual((detail["transfers"], detail["disturbed_ttft_max_ms"], detail["healthy_ttft_max_ms"]),
                         (8, 15000, 10000))
        self.rejected("disturbed-transfer requests without content after 15000 ms", self.scene(disturbed=15001))
        self.rejected("healthy-transfer requests without content after 10000 ms", self.scene(healthy=10001))
        self.rejected("not disturbed", self.scene(met=7), Missing)

    def test_nobody_notices(self):
        scene = self.scene()
        scene.load("d2", "ja-guide-r1", 930000, "load_failed", reason="ABORTED")
        predicates.transfer_faults(scene.view())
        scene.load("d2", "ja-cold-2-r3", 930000, "load_failed", reason="BAD_WEIGHTS")
        self.rejected("a disturbed transfer reached a device", scene)
        scene = self.scene()
        scene.refused("shed", "guide", 930000, wait=5, error="overloaded", phase="corrupt")
        self.rejected("disturbance-window request shed", scene)

    def test_selected_transfer_must_reach_the_fault(self):
        # The entire fixture ends before any of the three fault offsets.
        modes = {"/" + mode: mode for mode in ("cut", "altered", "stalled")}
        with tempfile.TemporaryDirectory() as root:
            file = Path(root, "adapter-0000.bin")
            file.write_bytes(b"short")
            server = BlobServer(("127.0.0.1", 0), dict.fromkeys(modes, file), "token", [])
            threading.Thread(target=server.serve_forever, daemon=True).start()
            self.addCleanup(server.server_close)
            self.addCleanup(server.shutdown)
            server.disturb(modes)
            for path in modes:
                connection = http.client.HTTPConnection(*server.server_address, timeout=20)
                self.addCleanup(connection.close)
                connection.request("GET", path, headers={"Authorization": "Bearer token"})
                self.assertEqual(connection.getresponse().read(), b"short")
            self.assertEqual(server.heal(), [])

    def test_blobstore_answers(self):
        modes = WORKLOAD.TRANSFER_MODES
        with tempfile.TemporaryDirectory() as root:
            file = Path(root, "adapter-0000.bin")
            file.write_bytes(bytes(ADAPTER_BYTES))
            server = BlobServer(("127.0.0.1", 0), {"/" + mode: file for mode in modes}, "token", [])
            threading.Thread(target=server.serve_forever, daemon=True).start()
            self.addCleanup(server.server_close)
            self.addCleanup(server.shutdown)
            server.disturb({"/" + mode: mode for mode in modes})

            def get(mode):
                connection = http.client.HTTPConnection(*server.server_address, timeout=20)
                self.addCleanup(connection.close)
                connection.request("GET", "/" + mode, headers={"Authorization": "Bearer token"})
                return connection.getresponse()

            refused = get("refused")
            self.assertEqual((refused.status, refused.read()), (503, b""))
            with self.assertRaises(http.client.IncompleteRead) as short:
                get("cut").read()
            self.assertEqual(len(short.exception.partial), CUT_BYTES)
            altered = get("altered").read()
            self.assertEqual((len(altered), altered.count(0), altered[ALTERED_BYTE]), (ADAPTER_BYTES, ADAPTER_BYTES - 1, 1))
            stalled, received = get("stalled"), []
            reader = threading.Thread(target=lambda: received.append(stalled.read()))
            reader.start()
            reader.join(0.5)
            self.assertTrue(reader.is_alive())
            self.assertEqual(get("cut").read(), bytes(ADAPTER_BYTES))
            spoiled = server.heal()
            reader.join(20)
            self.assertEqual(received, [bytes(ADAPTER_BYTES)])
            self.assertEqual([(path, mode) for path, mode, _ in spoiled], [("/" + mode, mode) for mode in modes])


class Billing(unittest.TestCase):
    def judged(self, scene, rows):
        queries = [dict(client="http", tenant=tenant, status=200, sent_ms=1300000, body_b64=b64(json.dumps({
            "object": "juniper.usage", "tenant": tenant, "from": 0, "to": 2000,
            "data": rows if tenant == "birch" else []}).encode()), **{"from": 0, "to": 2000}) for tenant in WORKLOAD.TENANTS]
        queries += [dict(client=client, sent_ms=1305000, body_b64=b64(b'{"data": []}'), sdk_result={"result": "ok", "value": []})
                    for client in ("sdk-python", "sdk-java")]
        scene.run.update(usage_queries=queries, probes=[
            dict(id=name, status=400, response_b64=b64(b'{"error": {"code": "invalid_request"}}'))
            for name in ("usage-empty-window", "usage-reversed-window", "usage-long-window")])
        return predicates.usage(scene.view())

    def test_one_bill_across_an_alias_move(self):
        scene = Scene()
        scene.request("first", "guide", 2000, [("d2", 1, 0, [2010], 2020)], cut=True, key="unit")
        scene.op("alias", "guide", 2, 2500)
        scene.short("retry", "guide", 3000, version=2, key="unit")
        rows = [dict(adapter="guide", version=v, release=f"ja-guide-r{v}", device_tokens=v,
                     requests=0, prompt_tokens=0, completion_tokens=0) for v in (1, 2)]
        for index in (0, 1):
            bill = [dict(row) for row in rows]
            bill[index].update(requests=1, prompt_tokens=PROMPT, completion_tokens=2)
            self.assertEqual(self.judged(scene, bill)["units"], 1)
            for column in ("requests", "prompt_tokens", "completion_tokens", "device_tokens"):
                with self.subTest(column=column), self.assertRaises(Violation):
                    self.judged(scene, [dict(row, **{column: row[column] + 1}) if i == index else row
                                        for i, row in enumerate(bill)])
        rows[0].update(requests=1, prompt_tokens=PROMPT, completion_tokens=1)
        rows[1].update(requests=1, prompt_tokens=0, completion_tokens=2)
        with self.assertRaises(Violation):
            self.judged(scene, rows)

    def test_only_the_interrupted_step_can_lose_post_kill_samples(self):
        scene = Scene(loss("ENGINE_KILL", "d1", 10000, 10100))
        scene.request("first", "guide", 8000, [("d1", 1, 0, [8999, 9000, 10001], 10002)])
        scene.request("restart", "guide", 10100, [("d1", 1, 0, [10111, 11000], 11001)])
        scene.run["devices"]["d1"]["steps"] = [[9900, 10001, 1, 1, 1, 0, 0, 0], [10110, 10111, 1, 1, 1, 0, 0, 0]]
        row = dict(adapter="guide", version=1, release="ja-guide-r1", requests=2, prompt_tokens=PROMPT * 2,
                   completion_tokens=5, device_tokens=3)
        self.assertEqual(self.judged(scene, [row])["units"], 2)
        with self.assertRaises(Violation):
            self.judged(scene, [dict(row, device_tokens=2)])

    def test_stop_confirmation_precedes_new_engine_work(self):
        scene = Scene(loss("ENGINE_KILL", "d1", 10000, 10200, pid=100))
        scene.run["processes"] = [dict(node="d1", service="d1", pid=100, exited_ms=10030),
                                  dict(node="d1", service="d1", pid=101, exited_ms=None)]
        scene.request("first", "guide", 9900, [("d1", 1, 0, [10039], 10040)])
        scene.request("restart", "guide", 10100, [("d1", 1, 0, [10111], 10120)])
        scene.run["devices"]["d1"]["steps"] = [[10020, 10039, 1, 1, 1, 0, 0, 0], [10110, 10111, 1, 1, 1, 0, 0, 0]]
        row = dict(adapter="guide", version=1, release="ja-guide-r1", requests=2, prompt_tokens=PROMPT * 2,
                   completion_tokens=2, device_tokens=1)
        self.judged(scene, [row])
        with self.assertRaises(Violation):
            self.judged(scene, [dict(row, device_tokens=0)])

    def test_a_moved_request_is_one_output(self):
        """40 tokens over two devices with 2 sampled twice: 42 device tokens, 40 completion tokens."""
        def judged(completion, device=42):
            scene = Scene(loss("ENGINE_KILL", "d1", 1030000, 1030400))
            scene.moved("kill-0", "guide", 1030000, "d1", "d2", again=2)
            row = dict(adapter="guide", version=1, release="ja-guide-r1", requests=1, prompt_tokens=PROMPT,
                       completion_tokens=completion, device_tokens=device)
            return self.judged(scene, [row])

        self.assertEqual(judged(40)["units"], 1)
        for completion in (39, 41):
            with self.subTest(completion), self.assertRaisesRegex(Violation, r"completion_tokens=%d outside \[40, 40\]" % completion):
                judged(completion)
        with self.assertRaisesRegex(Violation, r"device_tokens=43 outside \[12, 42\]"):
            judged(40, device=43)


class DeviceLogs(unittest.TestCase):
    def events(self, root, rows):
        """Sequence records (time, sequence, epoch, tag index, kind) in the binary format of the simulator."""
        directory = Path(root)
        (directory / "tags.log").write_text("# incarnation 1\n0\ts12.a\n1\tsys:probe\n")
        with (directory / "seq-0.bin").open("wb") as stream:
            stream.write(native.HEADER.pack(b"SIMASEQ1", 1, native.SEQ.size, 0, 1, 0))
            for at, sequence, epoch, tag, kind in rows:
                stream.write(native.SEQ.pack(at, sequence, epoch, 0, 0, 7, tag, 0, 0, kind, 0))
        return directory

    def test_a_reset_closes_only_older_epochs(self):
        with tempfile.TemporaryDirectory() as root:
            directory = self.events(root, [(100, 1, 1, 0, 1), (110, 2, 1, 0, 1), (120, 2, 1, 0, 2), (190, 3, 2, 0, 1)])
            log = native.decode(directory, SimpleNamespace(ns=float), [loss("RESET", "d1", 150, 200, device_ms=200, epoch="2")],
                                [], {"records_dropped_total": 0}, 1000)
        self.assertEqual({row[0]: row[5:] for row in log["sequences"]},
                         {"1": [200, "reset"], "2": [120, "close"], "3": [None, None]})

    def test_open_sequences_of_requests(self):
        rows = [(100, 1, 1, 0, 1), (110, 2, 2, 0, 1), (120, 3, 2, 0, 1), (130, 3, 2, 0, 2), (140, 4, 2, 1, 1), (300, 5, 2, 0, 1)]
        with tempfile.TemporaryDirectory() as root:
            node = SimpleNamespace(events=self.events(root, rows))
            host = SimpleNamespace(rpc=lambda name, method: {"device": {"epoch": "2"}}, devices={name: node for name in DEVICES})
            self.assertEqual(native.active_counts(host, 200), {name: 1 for name in DEVICES})


if __name__ == "__main__":
    unittest.main()
