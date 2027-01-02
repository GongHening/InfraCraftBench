# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The cache volume of a node across restarts, without a network. A restart is a second Cache on the same directory."""
import hashlib
import json
from pathlib import Path
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

APP = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(APP / "bramble"), str(APP / "loader")]

from bramble_loader.manifest import CHUNK, manifest
from cache import Cache, size_under
from common import ApiError
from controller import Controller
from node import Node
from transfer import Transfer

FULL, TAIL = b"f" * CHUNK, b"tail"


def digest(data):
    return hashlib.sha256(data).hexdigest()


def release(version, **files):
    """The manifest of a release with these files, given as lists of chunks, and all its chunks by digest."""
    entries = [{"name": name, "bytes": sum(map(len, parts)), "sha256": digest(b"".join(parts)),
                "chunks": [digest(part) for part in parts]} for name, parts in sorted(files.items())]
    return manifest("m", version, entries), {digest(part): part for parts in files.values() for part in parts}


def order(rollout, content, previous=None, model="m"):
    return {"rollout": rollout, "model": model, "version": content["version"], "root": content["merkle_root"],
            "previous": previous}


class CacheTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.dir = Path(directory.name)
        self.restart()

    def restart(self, capacity=2**30):
        self.cache = Cache(self.dir, capacity)
        self.cache.lock.acquire()  # every caller holds it

    def download(self, content, chunks):
        """Stages a release and stores the given chunks of it."""
        root = content["merkle_root"]
        places = self.cache.begin(root, content).places
        self.assertTrue(self.cache.stage(root))
        for key, data in chunks.items():
            self.cache.write(root, places[key], data)
            self.cache.add(root, key)
        return root

    def publish(self, content, chunks):
        root = self.download(content, chunks)
        self.cache.seal(root)
        self.cache.publish(root)
        self.cache.flush()
        return root

    def test_chunk_is_found_under_any_name_and_offset(self):
        self.publish(*release("v1", a=[FULL, TAIL], b=[b"other"]))
        for data in (FULL, TAIL, b"other"):
            self.assertEqual(self.cache.read(digest(data)), data)
        self.assertIsNone(self.cache.read(digest(b"unknown")))

    def test_duplicate_chunk_is_written_everywhere(self):
        root = self.publish(*release("v1", a=[FULL, FULL, TAIL], b=[FULL]))
        self.assertEqual((self.dir / "releases" / root / "a").read_bytes(), FULL + FULL + TAIL)
        self.assertEqual(self.cache.releases[root].bytes, 3 * CHUNK + len(TAIL))

    def test_resume_repairs_repeated_chunk_from_either_surviving_copy(self):
        content, _ = release("v1", a=[TAIL], b=[TAIL])
        root = self.download(content, {})
        key = digest(TAIL)
        for survivor in ("a", "b", None):
            with self.subTest(survivor=survivor):
                for name in ("a", "b"):
                    self.cache.write(root, [(name, 0, len(TAIL))], TAIL if name == survivor else b"tall")
                self.restart()
                transfer = Transfer(self.node(), root)
                self.assertTrue(transfer.stage(content))
                with patch.object(transfer, "source", return_value=None) as source:
                    transfer.attempt(key)
                if survivor:
                    source.assert_not_called()
                    transfer.cache.seal(root)
                    self.assertEqual(transfer.cache.releases[root].bytes, 2 * len(TAIL))
                else:
                    source.assert_called_once_with(key)
                    self.assertIsNone(transfer.cache.read(key))

    def test_damaged_copy_is_not_used_while_another_one_is(self):
        root = self.publish(*release("v1", a=[TAIL]))
        path = self.dir / "releases" / root / "a"
        path.write_bytes(b"tall")
        self.assertIsNone(self.cache.read(digest(TAIL)))
        self.publish(*release("v2", b=[b"new"], c=[TAIL]))
        self.assertEqual(self.cache.read(digest(TAIL)), TAIL)

    def test_seal_rejects_a_missing_chunk(self):
        content, chunks = release("v1", a=[FULL, TAIL])
        del chunks[digest(TAIL)]
        root = self.download(content, chunks)
        with self.assertRaises(ValueError):
            self.cache.seal(root)

    def test_interrupted_download_keeps_what_it_had_stored(self):
        content, _ = release("v1", a=[FULL, TAIL])
        root = self.download(content, {digest(FULL): FULL})
        self.restart()
        self.assertNotIn(root, self.cache.releases)
        self.assertIsNone(self.cache.read(digest(FULL)))
        self.cache.begin(root, content)
        self.assertTrue(self.cache.stage(root))
        self.assertEqual([self.cache.is_staged(root, key) for key in (digest(FULL), digest(TAIL))], [True, False])

    def test_abandoned_download_leaves_nothing_behind(self):
        content, _ = release("v1", a=[FULL, TAIL])
        root = self.download(content, {digest(FULL): FULL})
        self.cache.abandon({root})
        self.assertEqual(self.cache.read(digest(FULL)), FULL)
        self.cache.abandon(())
        self.assertNotIn(root, self.cache.releases)
        self.assertIsNone(self.cache.read(digest(FULL)))
        self.assertEqual(size_under(self.dir), 0)

    def test_abandoned_download_gives_its_space_back_after_a_restart(self):
        self.download(*release("v1", a=[FULL, TAIL]))
        self.restart(capacity=CHUNK + 2**16)
        content, chunks = release("v2", a=[b"g" * CHUNK])
        self.cache.begin(content["merkle_root"], content)
        self.assertFalse(self.cache.stage(content["merkle_root"]))
        self.cache.abandon({content["merkle_root"]})
        self.assertLess(size_under(self.dir), 2**16)
        self.publish(content, chunks)

    def test_recovery_discards_a_release_that_does_not_match(self):
        good, bad = self.publish(*release("v1", a=[TAIL])), self.publish(*release("v2", a=[FULL]))
        path = self.dir / "releases" / bad / "a"
        path.write_bytes(FULL[:-1] + b"!")
        self.restart()
        self.assertEqual(list(self.cache.releases), [good])
        self.assertFalse(path.parent.exists())

    def node(self):
        return Node({"cache_dir": str(self.dir), "capacity_bytes": 2**30, "controller_url": "",
                     "origin_url": "", "peers": {}, "id": "n1"})

    def test_damaged_active_root_is_absent_from_reports_and_the_next_rollback(self):
        content, chunks = release("v1", a=[TAIL])
        root = self.publish(content, chunks)
        good, other = release("v2", a=[b"good"])
        self.publish(good, other)
        self.cache.activate(order("old", content))
        self.cache.activate(order("independent", good, model="other"))
        self.cache.flush()
        (self.dir / "releases" / root / "a").write_bytes(b"tall")
        node = self.node()
        with self.assertRaises(ApiError) as error:
            node.lookup(["v1", "models", "m", "active"])
        self.assertEqual(error.exception.status, 404)
        controller = Controller({"cluster_id": "unit", "nodes": [{"id": node.id}],
                                 "controller": {"origin_url": "", "state_dir": str(self.dir)}})
        node.tell = lambda _, body: controller.report(dict(body, node=node.id))
        node.send_report()
        self.assertEqual(controller.node_list()[0]["active"], {"other": good["merkle_root"]})
        wire, _ = controller.accept({"model": "m", "version": "v2", "root": good["merkle_root"],
                                     "strategy": "all", "canary": [], "soak_seconds": 0})
        self.assertEqual(json.loads(wire)["previous_root"], {node.id: None})
        rollout = controller.rollouts[json.loads(wire)["id"]]
        node.apply(controller.orders(node.id, ""))
        self.assertEqual(node.lookup(["v1", "models", "m", "active"])["root"], good["merkle_root"])
        with controller.lock:
            controller.abort(rollout)
        node.apply(controller.orders(node.id, ""))
        node.send_report()
        self.assertEqual(rollout.state, "rolled_back")
        self.assertEqual(controller.node_list()[0]["active"], {"other": good["merkle_root"]})
        self.assertIsNone(self.node().cache.state["active"].get("m"))

    def test_retry_backoff_and_failure_count_survive_restart(self):
        content, _ = release("v1", a=[TAIL])
        root, key = content["merkle_root"], digest(TAIL)
        transfer = Transfer(self.node(), root)
        with patch("transfer.time.time", return_value=100) as wall, patch("transfer.backoff", return_value=6):
            with patch.object(transfer, "fetch", return_value=(503, b"")):
                for _ in range(6):
                    wall.return_value += 10
                    transfer.request(key, "origin")
            wall.return_value += 2
            resumed = Transfer(self.node(), root)
            with patch.object(resumed, "source", return_value="origin"), patch.object(resumed, "fetch", return_value=(503, b"")) as fetch:
                due = resumed.attempt(key)
                fetch.assert_not_called()
                self.assertGreater(due, time.monotonic() + 1.975)
                self.assertLessEqual(resumed.delayed_until(key, "peer"), time.monotonic())
                self.assertLessEqual(resumed.delayed_until(digest(FULL), "origin"), time.monotonic())
                wall.return_value += 5
                fetch.return_value = (503, b"")
                with patch("transfer.backoff", return_value=6) as retry:
                    resumed.attempt(key)
                retry.assert_called_once_with(7)
                wall.return_value += 7
                fetch.return_value = (200, TAIL)
                self.assertEqual(resumed.request(key, "origin"), TAIL)
                self.assertLessEqual(Transfer(self.node(), root).delayed_until(key, "origin"), time.monotonic())

    def test_eviction_is_least_recently_used_and_only_if_it_helps(self):
        roots = [self.publish(*release(f"v{i}", a=[bytes([i]) * CHUNK])) for i in range(4)]
        lease = self.cache.grant(roots[0], "engine", 5000)
        pin = self.cache.grant(roots[1], "engine")
        self.restart(capacity=4 * CHUNK + 2**16)
        self.assertFalse(self.cache.reserve(3 * CHUNK))
        self.assertEqual(set(self.cache.releases), set(roots))
        self.assertTrue(self.cache.reserve(CHUNK))
        self.assertNotIn(roots[2], self.cache.releases)
        with patch("cache.time.time", return_value=time.time() + 5):
            self.assertTrue(self.cache.reserve(3 * CHUNK))
        self.assertEqual(set(self.cache.releases), {roots[1]})
        self.assertNotIn(lease, self.cache.state["leases"])
        self.assertIn(pin, self.cache.state["leases"])

    def test_abort_restores_only_its_own_model(self):
        (old, chunks), (new, more) = release("v1", a=[TAIL]), release("v2", a=[b"new"])
        before, after = self.publish(old, chunks), self.publish(new, more)
        for model in ("m", "other"):
            self.cache.activate(order(model + "-1", old, model=model))
            self.cache.activate(order(model + "-2", new, before, model))
        self.cache.withdraw(order("m-2", new, before))
        self.cache.withdraw(order("m-2", new, before))
        self.cache.flush()
        self.restart()
        self.assertEqual(self.cache.state["active"], {"m": before, "other": after})
        self.assertEqual(self.cache.state["previous"], {"m": after, "other": before})
        self.assertEqual(self.cache.state["activation"]["m"], {"version": "v1"})


if __name__ == "__main__":
    unittest.main()
