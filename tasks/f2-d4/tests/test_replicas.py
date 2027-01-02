"""F2-D4 replica faults with synthetic client, device and node-agent observations."""
from concurrent.futures import Future
import json
from pathlib import Path
import random
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, call, patch

from native_grader.context import Inconclusive, InfraError, TestFailure
from native_grader.f2 import replicas, wire
from native_grader.f2.clients import SECOND, TRANSIT
from native_grader.f2.context import InferenceContext

LOSS = 10 * SECOND
RESUME = LOSS + 12 * SECOND
NODE = SimpleNamespace(name="n2", address="10.0.0.2")
PEER = "10.0.0.1:80"


def fixture():
    ctx = Mock(rng=random.Random(17), faults=[], endpoints={"services": {"llm": [PEER, "10.0.0.2:80"]}})
    ctx.check = wire.require
    return ctx


def stream():
    """Two tokens produced before the pause. Only the first reached the client then."""
    ctx = object.__new__(InferenceContext)
    oracle = Mock()
    ctx._get_cluster = lambda: SimpleNamespace(oracle=oracle)
    ctx.validate, ctx.note = Mock(), Mock()
    ctx.faults = [[LOSS, RESUME]]
    texts = ["", "ab", "c"]
    oracle.expected.return_value = (dict(prompt_tokens=7, completion_tokens=3, tokens=[11, 12, 13],
                                         text="abc", finish_reason="length"), texts)
    oracle.model_id.return_value = 42

    def chunk(delta, reason=None):
        return dict(id="chat", created=1, model="m", object="chat.completion.chunk",
                    choices=[dict(index=0, delta=delta, finish_reason=reason)])

    events = [chunk({"role": "assistant"}), *(chunk({"content": text}) for text in texts),
              chunk({}, "length"), "[DONE]"]
    limit = LOSS + 5 * SECOND
    r = wire.Response(status=200, tag="active", endpoint=PEER, body={"model": "m", "stream": True},
                      sent_ns=LOSS - TRANSIT - 1, sent_complete_ns=LOSS - TRANSIT, ended_ns=limit + 8,
                      events=events, event_ns=[LOSS - 50, LOSS - 20, LOSS + 1, limit, limit + 2, limit + 3])

    def token(node, i, when):
        return dict(node=node, position=6 + i, token=11 + i, produced_ns=when, model_release=42, lora_release=0,
                    incarnation=1, step_id=i, seq=4)

    tokens = [token("n2", 0, LOSS - 30), token("n2", 1, LOSS - 10),
              token("n3", 1, LOSS + 2), token("n3", 2, LOSS + 3)]
    ctx.produced = Mock(return_value={"active": tokens})
    return ctx, r, tokens


class ContinuityTests(unittest.TestCase):
    def test_selection_prefers_a_remote_producer_with_an_open_sequence(self):
        ctx, pool = fixture(), Mock()
        nodes = {f"n{i}": SimpleNamespace(name=f"n{i}", address=f"10.0.0.{i}") for i in (1, 2, 3)}
        ctx.cluster.node = nodes.get
        ctx.devices = [SimpleNamespace(node=name) for name in nodes]
        ctx.rng.shuffle = lambda values: None

        def submit(chat, body, *, address, on_event, verify):
            self.assertEqual(address, PEER)
            on_event(wire.Response(tag="active", event_ns=[1, 2], sent_complete_ns=1, endpoint=address))
            return Future()

        pool.submit.side_effect = submit
        rows = [[{"seqs_open": opened, "tokens_produced": 2}] for opened in (1, 0, 1)]
        with patch.object(replicas, "lasting", return_value={}), patch.object(replicas, "accounting", return_value=rows), \
             patch.object(replicas.time, "monotonic_ns", return_value=LOSS), \
             patch.object(replicas.time, "sleep", side_effect=AssertionError("no eligible target")):
            observed = set()
            target, address, _ = replicas.active_streams(ctx, pool, count=1, observed=observed)
        self.assertEqual(observed, {"active"})
        self.assertEqual((target.name, address), ("n3", PEER))

    def test_local_first_ingress_keeps_a_live_stream_during_peer_loss(self):
        for count, limit in ((12, 1024), (8, 3072)):
            ctx, pool = fixture(), Mock()
            nodes = {f"n{i}": SimpleNamespace(name=f"n{i}", address=f"10.0.0.{i}") for i in (1, 2, 3)}
            ctx.cluster.node = nodes.get
            ctx.devices = [SimpleNamespace(node=name) for name in nodes]
            ctx.params = {"device": {"kv_capacity_tokens": 21504}}
            ctx.rng.shuffle = lambda values: None
            requests = []

            def submit(chat, body, *, address, on_event, verify):
                requests.append(body)
                on_event(wire.Response(tag=str(len(requests)), event_ns=[1, 2], sent_complete_ns=1, body=body))
                return Future()

            def accounting(ctx, tags):
                return [[dict(seqs_open=int(i == 0), tokens_produced=2) for _ in tags] for i in range(3)]

            pool.submit.side_effect = submit
            with patch.object(replicas, "lasting", side_effect=lambda ctx, n, **kw: dict(messages=n, **kw)), \
                    patch.object(replicas, "accounting", side_effect=accounting), \
                    patch.object(replicas.time, "monotonic_ns", side_effect=[LOSS, LOSS + 2 * SECOND]), \
                    patch.object(replicas.time, "sleep"):
                observed = set()
                target, address, jobs = replicas.active_streams(ctx, pool, count=count, max_tokens=limit,
                                                               observed=observed)
            self.assertEqual((address, len(jobs), observed), (PEER, count, set()))
            self.assertNotEqual(target.address, PEER.split(":")[0])
            self.assertGreater(sum(b["messages"] for b in requests), 21504)
            blocks = sum((b["messages"] + b["max_tokens"] + 15) // 16 for b in requests)
            self.assertLessEqual(blocks + 182, 2150)
            self.assertEqual(max(b["max_tokens"] for b in requests), limit)

    def test_no_migration_is_needed_only_if_the_lost_replica_never_produced(self):
        ctx, r, tokens = stream()
        produced, active = replicas.check_continuity(ctx, [r], LOSS)
        self.assertEqual(replicas.interrupted_streams(ctx, NODE, produced, active, LOSS, set()), active)
        for token in tokens:
            token["node"] = "n1"
        self.assertEqual(replicas.interrupted_streams(ctx, NODE, produced, active, LOSS, set()), {})
        with self.assertRaises(Inconclusive):
            replicas.interrupted_streams(ctx, NODE, produced, active, LOSS, {"active"})
        r.event_ns[3] += 1
        with self.assertRaisesRegex(TestFailure, "token 3"):
            replicas.check_continuity(ctx, [r], LOSS)

    def test_buffered_event_and_repeated_production_are_not_next_token(self):
        ctx, r, _ = stream()
        produced, active = replicas.check_continuity(ctx, [r], LOSS)
        self.assertEqual(active, {"active": 7})
        replicas.check_transfer(ctx, NODE, produced, active, LOSS, RESUME)
        r.event_ns[3] += 1
        with self.assertRaisesRegex(TestFailure, "token 3"):
            replicas.check_continuity(ctx, [r], LOSS)

    def test_only_recomputing_an_old_position_does_not_prove_transfer(self):
        ctx, r, tokens = stream()
        tokens[-1]["node"] = NODE.name
        produced, active = replicas.check_continuity(ctx, [r], LOSS)
        with self.assertRaises(Inconclusive):
            replicas.check_transfer(ctx, NODE, produced, active, LOSS, RESUME)

    def test_short_transit_never_proves_live_work(self):
        ctx, r, _ = stream()
        r.sent_complete_ns += 1
        with self.assertRaises(Inconclusive):
            replicas.check_continuity(ctx, [r], LOSS)
        replicas.check_continuity(ctx, [r], LOSS, require_live=False)

    def test_every_response_must_match_oracle_and_device(self):
        for defect in ("503", "duplicate", "missing", "different boundaries", "wrong production"):
            with self.subTest(defect=defect), self.assertRaises(TestFailure):
                ctx, r, tokens = stream()
                if defect == "503":
                    r.status = 503
                elif defect == "duplicate":
                    r.events.insert(2, r.events[1])
                elif defect == "missing":
                    del r.events[1]  # empty token, so the concatenated text still agrees
                elif defect == "different boundaries":
                    r.events[2]["choices"][0]["delta"]["content"] = "a"
                    r.events[3]["choices"][0]["delta"]["content"] = "bc"
                else:
                    tokens[-1]["token"] = 99
                replicas.check_continuity(ctx, [r], LOSS)

    def test_first_token_uses_complete_send_and_includes_1024(self):
        ctx = fixture()
        short = wire.Response(body={"stream": True}, expected={"prompt_tokens": 1024, "completion_tokens": 1},
                              sent_ns=LOSS, sent_complete_ns=LOSS + 2, event_ns=[LOSS + 4, LOSS + 5 * SECOND + 2])
        long = wire.Response(body={"stream": True}, expected={"prompt_tokens": 1025, "completion_tokens": 1},
                             sent_complete_ns=LOSS + 3, event_ns=[LOSS + 9, RESUME])
        after = wire.Response(sent_complete_ns=RESUME + 30 * SECOND)
        replicas.check_first_tokens(ctx, [short, long, after], LOSS, RESUME)
        with self.assertRaises(Inconclusive):
            replicas.check_first_tokens(ctx, [short], LOSS, RESUME)
        short.event_ns[1] += 1
        with self.assertRaisesRegex(TestFailure, "first token"):
            replicas.check_first_tokens(ctx, [short, long, after], LOSS, RESUME)

    def test_interrupted_pause_always_resumes(self):
        ctx = fixture()
        ctx.cluster.pause_services.return_value = LOSS
        ctx.cluster.resume_services.return_value = RESUME
        with patch.object(replicas, "active_streams", return_value=(NODE, PEER, [])), \
             patch.object(replicas, "wait_until", side_effect=RuntimeError("interruption")), \
             self.assertRaisesRegex(RuntimeError, "interruption"):
            replicas.pause_continuity(ctx)
        ctx.cluster.resume_services.assert_called_once_with(NODE)
        self.assertEqual(ctx.faults, [[LOSS, RESUME]])


class FencingTests(unittest.TestCase):
    def judge(self, step_started, peer_time, *, omit=False):
        device = Mock(node="n2")
        produced = {"a": [dict(node="n2", incarnation=1, step_id=7, seq=4, produced_ns=LOSS - 5),
                          dict(node="n3", produced_ns=peer_time)]}
        # Step 8 finishes after the grace period and samples nothing.
        device.completed_entries.return_value = [] if omit else [
            ("a", 1, (7, 2, LOSS - 10), (7, 4, 1, 1, 0)),
            ("a", 1, (8, 2, step_started, 0, RESUME + 2 * SECOND), (8, 5, 0, 256, 1))]
        replicas.check_fencing(fixture(), device, produced, LOSS, RESUME)

    def test_step_start_not_release_or_sampling_controls_grace(self):
        self.judge(RESUME + SECOND - 1, LOSS + 1)
        with self.assertRaisesRegex(TestFailure, "Step 8"):
            self.judge(RESUME + SECOND, LOSS + 1)

    def test_an_earlier_or_future_peer_production_does_not_fence(self):
        self.judge(RESUME + SECOND, LOSS - 1)
        self.judge(RESUME + SECOND, RESUME + SECOND + 1)
        with self.assertRaises(TestFailure):
            self.judge(RESUME + 2 * SECOND, RESUME + SECOND + 1)

    def test_missing_step_log_is_not_a_pass(self):
        with self.assertRaises(InfraError):
            self.judge(RESUME + SECOND, LOSS + 1, omit=True)


class RestartTests(unittest.TestCase):
    def setUp(self):
        self.ctx = fixture()
        self.targets = {"worker": 12, "router": 57}
        self.services = {name: dict(state="exited", exit_code=0, pid=pid) for name, pid in self.targets.items()}
        self.events = [
            dict(service="worker", pid=12, kind="signal", detail="TERM", time_ms=100),
            dict(service="router", pid=57, kind="signal", detail="TERM", time_ms=110),
            dict(service="worker", pid=12, kind="exit", detail="exit_code=0", time_ms=20100),
            dict(service="router", pid=57, kind="exit", detail="exit_code=0", time_ms=20110),
        ]

    def test_signals_all_groups_and_verifies_pid(self):
        cluster = self.ctx.cluster
        cluster.events.return_value = self.events
        cluster.signal.side_effect = lambda name, sig, **kwargs: {"signal": sig, "pid": self.targets[name]}
        _, cursor = replicas._terminate(self.ctx, NODE, self.targets)
        self.assertEqual(cursor, len(self.events))
        self.assertEqual(cluster.signal.call_args_list, [call(name, "TERM", node=NODE, group=True) for name in self.targets])
        cluster.signal.side_effect = lambda *args, **kwargs: {"signal": "TERM", "pid": 12}
        with self.assertRaises(TestFailure):
            replicas._terminate(self.ctx, NODE, self.targets)

    def test_rolling_restart_sends_a_request_while_down_and_keeps_peers_running(self):
        ctx = self.ctx
        ctx.cluster.services.return_value = {
            "n1": [dict(name="unchanged", pid=93, state="running")],
            "n2": [dict(name=name, pid=pid, state="running") for name, pid in self.targets.items()],
        }
        ctx.cluster.events.return_value = []
        ctx.cluster.signal.side_effect = lambda name, sig, **kwargs: {"signal": sig, "pid": self.targets[name]}
        sequence = []

        def streams(ctx, pool, *, observed):
            observed.add("active")
            job = Future()
            job.set_result(wire.Response(tag="active"))
            return NODE, PEER, [job]

        def chat(body, *, address, on_sent, verify):
            self.assertEqual(address, PEER)
            response = wire.Response(endpoint=address, sent_complete_ns=LOSS + 4)
            if on_sent:
                sequence.append("sent")
                on_sent(response, Mock())
            return response

        def restart(ctx, node, before):
            self.assertEqual(node, NODE)
            self.assertEqual(before["n1", "unchanged"], 93)
            sequence.append("up")
            return RESUME

        ctx.chat.side_effect = chat
        active = {"active": [{"node": "n2", "produced_ns": LOSS - 5}]}, {"active": 7}
        with patch.object(replicas, "active_streams", side_effect=streams), \
             patch.object(replicas, "_await_exits", return_value=LOSS + 3), \
             patch.object(replicas, "up_after_restart", side_effect=restart), \
             patch.object(replicas, "_ready", return_value=RESUME), patch.object(replicas, "check_restarted"), \
             patch.object(replicas, "check_continuity", return_value=active), patch.object(replicas, "check_rejoined"), \
             patch.object(replicas.time, "monotonic_ns", side_effect=[LOSS, LOSS + 5]):
            replicas.rolling_restart(ctx)
        self.assertEqual(sequence, ["sent", "up"])
        self.assertEqual(ctx.faults, [[LOSS, RESUME]])
        self.assertEqual(ctx.cluster.signal.call_args_list,
                         [call(name, "TERM", node=NODE, group=True) for name in self.targets])

    def test_each_service_has_its_own_agent_deadline(self):
        elapsed = replicas.check_exits(self.ctx, self.targets, self.services, self.events)
        self.assertEqual(elapsed, {"worker": 20000, "router": 20000})
        self.events[2]["time_ms"] += 1
        with self.assertRaisesRegex(TestFailure, "20001 ms"):
            replicas.check_exits(self.ctx, self.targets, self.services, self.events)
        replicas.check_exits(self.ctx, self.targets, self.services, self.events, limit_ms=60000)

    def test_missing_event_and_unsuccessful_or_replaced_process(self):
        for bad in (self.events[:-1], self.events[1:]):
            with self.assertRaises(TestFailure):
                replicas.check_exits(self.ctx, self.targets, self.services, bad)
        for change in ({"pid": 58}, {"state": "backoff"}, {"exit_code": 143}):
            bad = {**self.services, "router": {**self.services["router"], **change}}
            with self.assertRaises(TestFailure):
                replicas.check_exits(self.ctx, self.targets, bad, self.events)

    def test_gaps_between_tokens_ignore_role_and_finish(self):
        r = wire.Response(tag="a", body={"stream": True}, expected={"completion_tokens": 3},
                          event_ns=[1, LOSS - 1, LOSS + 1, LOSS + 5 * SECOND + 1, RESUME + SECOND])
        replicas.check_gaps(self.ctx, [r], LOSS, RESUME)
        r.event_ns[3] += 1
        with self.assertRaisesRegex(TestFailure, "consecutive tokens"):
            replicas.check_gaps(self.ctx, [r], LOSS, RESUME)

    def test_repeated_up_preserves_peers_and_address_sets(self):
        ctx = self.ctx
        ctx.pkg = Path(__file__).resolve().parents[1] / "environment"
        ctx.endpoints["services"].update(admin=["10.0.0.2:81"], metrics=["10.0.0.1:82"])
        before = {("n1", "front"): 52, ("n2", "work"): 81}
        services = {"n1": [dict(name="front", state="running", pid=52)],
                    "n2": [dict(name="work", state="running", pid=82)]}
        ctx.cluster.services.return_value = services
        ctx.cluster.deployer.return_value = SimpleNamespace(returncode=0)
        with tempfile.TemporaryDirectory() as root:
            ctx.cluster.deploy_dir = Path(root)
            path = Path(root) / "endpoints.json"
            endpoints = {**ctx.endpoints["services"], "llm": list(reversed(ctx.endpoints["services"]["llm"]))}
            path.write_text(json.dumps({"services": endpoints}))
            replicas.up_after_restart(ctx, NODE, before)
            ctx.cluster.deployer.assert_called_once_with(
                ["up", "--inventory", str(Path(root) / "inventory.json"), "--out", str(path)], 30)
            with self.assertRaisesRegex(TestFailure, "replaced"):
                services["n1"][0]["pid"] = 50
                replicas.check_restarted(ctx, NODE, before)
            services["n1"][0]["pid"] = 52
            with self.assertRaisesRegex(TestFailure, "stopped"):
                services["n2"][0]["state"] = "exited"
                replicas.check_restarted(ctx, NODE, before)
            endpoints["llm"] = [PEER]
            path.write_text(json.dumps({"services": endpoints}))
            with self.assertRaisesRegex(TestFailure, "addresses"):
                replicas.check_restarted(ctx, NODE, before)
            ctx.cluster.deployer.side_effect = subprocess.TimeoutExpired("up", 30)
            with self.assertRaisesRegex(TestFailure, "30 seconds"):
                replicas.up_after_restart(ctx, NODE, before)

    def test_ready_must_include_every_admin_address(self):
        ctx = self.ctx
        ctx.endpoints["services"]["admin"] = ["a", "b"]
        ctx.last_load_ns.return_value = RESUME
        ctx.cal = {"proc_recover_ms": 15000}

        def answer(address, *args, **kwargs):
            return wire.Response(endpoint=address, status=200 if address == "a" else 0, undelivered=address == "b")

        with patch.object(replicas.time, "monotonic_ns", return_value=RESUME + 15 * SECOND), \
             patch.object(wire, "request", side_effect=answer), self.assertRaisesRegex(TestFailure, "not ready"):
            replicas._ready(ctx, RESUME, Mock())

    def test_rejoin_counts_device_time_for_mix_tags_only(self):
        ctx = self.ctx
        records = [wire.Response(tag=f"mix{i}") for i in range(12)]
        with patch.object(replicas, "wait_until") as until, patch.object(replicas, "closed", return_value=records) as run:
            ctx.charged.return_value = [1, 4, 5]
            replicas.check_rejoined(ctx, RESUME)
            until.assert_called_once_with(RESUME + 30 * SECOND)
            run.assert_called_once_with(ctx, "MIX", 12, 6, full_window=True)
            ctx.charged.assert_called_once_with([r.tag for r in records])
            for shares in ([9, 45, 46], [0, 0, 0], [1, 1]):
                ctx.charged.return_value = shares
                with self.assertRaises(TestFailure):
                    replicas.check_rejoined(ctx, RESUME)
