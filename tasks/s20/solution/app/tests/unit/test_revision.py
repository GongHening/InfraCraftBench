# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Small two-version fixtures, independent of the trainer and deployed data."""
import copy
import hashlib
import json
import shutil
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from helpers import tiny_dataset
from test_coordinator import coord
from test_frames import frame
from wrenloader.dataplan import build, canonical, documents
from wrenloader.loader import RESERVE, Loader
from wrenloader.order import Order, Unpublished
from wrenloader.shardio import write_records


def layout(sizes):
    sources = [{"name": name, "shards": [{"samples": n}]} for name, n in zip(("a", "b", "c"), sizes)]
    summary = {"sources": sources, "dataset_manifest_sha256": hashlib.sha256(canonical(sources)).hexdigest()}
    return {"plan": summary, "plan_id": hashlib.sha256(canonical(summary)).hexdigest()}


class RevisionOrderTest(unittest.TestCase):
    def test_paused_sources_and_partial_epochs(self):
        old, new = layout([4, 5, 6]), layout([3, 4, 7])
        revision = {"from_step": 1, "manifest_sha256": new["plan"]["dataset_manifest_sha256"]}
        mixture = [{"from_step": 0, "weights": {"a": 1, "b": 1, "c": 0}},
                   {"from_step": 1, "weights": {"a": 0, "b": 1, "c": 1}},
                   {"from_step": 2, "weights": {"a": 1, "b": 1, "c": 1}}]
        order = Order(old, 7, mixture, revision)
        initial = order.state(0, 0, 4)
        self.assertEqual(initial["format"], "wren-loader-state-v3")
        self.assertTrue(all(x["plan_id"] == old["plan_id"] for x in initial["source_states"]))
        self.assertEqual({order.sample(p)["plan_id"] for p in range(33)}, {old["plan_id"]})
        for needs_revision in (lambda: order.sample(33), lambda: order.state(32, 0, 4)):
            with self.assertRaises(Unpublished):
                needs_revision()
        order.attach(new)
        self.assertEqual(initial, order.state(0, 0, 4))
        self.assertEqual(order.state(32, 3, 4)["source_states"], [
            {"plan_id": new["plan_id"], "epoch": 4, "offset": 0},
            {"plan_id": old["plan_id"], "epoch": 3, "offset": 1},
            {"plan_id": new["plan_id"], "epoch": 0, "offset": 0},
        ])
        self.assertEqual(order.sample(38)["plan_id"], old["plan_id"])
        self.assertEqual(order.sample(39)["plan_id"], new["plan_id"])
        epoch = [order.sample(p) for p in range(40, 48, 2)]
        self.assertTrue(all(x["source_epoch"] == 4 and x["plan_id"] == new["plan_id"] for x in epoch))
        self.assertEqual(sorted(x["index"] for x in epoch), list(range(4)))
        state = order.state(64, 3, 4)
        self.assertEqual(state["source_cursors"], [16, 32, 16])
        self.assertEqual([(s["epoch"], s["offset"]) for s in state["source_states"]], [(4, 0), (7, 0), (2, 2)])
        resumed = Order(old, 7, mixture, revision, new)
        p = resumed.restore_position(state)
        self.assertEqual(resumed.state(p, 1, 2), dict(state, rank=1, world_size=2))
        for key, value in (("epoch", 0), ("offset", 1), ("plan_id", old["plan_id"])):
            forged = copy.deepcopy(state)
            forged["source_states"][1][key] = value
            with self.assertRaises(ValueError):
                resumed.restore_position(forged)
        legacy = Order(old, 7, mixture)
        self.assertNotIn("plan_id", legacy.sample(40))
        self.assertNotIn("source_states", legacy.state(64, 1, 2))
        with self.assertRaises(ValueError):
            resumed.restore_position(legacy.state(64, 1, 2))


class PublicationTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.base = tiny_dataset(root / "base", {"a": [b"x" * 128], "b": [b"y" * 128, b"z" * 128, b"y" * 128, b""]})
        manifest = json.loads((self.base / "dataset.json").read_bytes())
        evaluation = bytes(129 * 2)
        (self.base / "eval.bin").write_bytes(evaluation)
        manifest["eval"] = {"path": "eval.bin", "sha256": hashlib.sha256(evaluation).hexdigest(),
                            "samples": 1, "sample_tokens": 129}
        (self.base / "dataset.json").write_bytes(canonical(manifest))
        self.revised = root / "revised"
        shutil.copytree(self.base, self.revised)
        shard = self.revised / "sources/a/extra.wrs"
        write_records(shard, [b"\xef\xbb\xbf" + b"y" * 128])
        raw = shard.read_bytes()
        manifest["sources"][0]["shards"].append({"name": "extra", "path": "sources/a/extra.wrs",
                                                  "sha256": hashlib.sha256(raw).hexdigest(),
                                                  "bytes": len(raw), "records": 1})
        (self.revised / "dataset.json").write_bytes(canonical(manifest))
        self.revision = {"from_step": 0, "manifest_sha256": hashlib.sha256(canonical(manifest)).hexdigest()}
        self.state_dir = root / "state"
        self.sid = next(i for i, s in enumerate(manifest["sources"]) if s["name"] == "b") << 48

    def coordinator(self):
        service = coord.Coordinator(self.base, self.state_dir, revision_root=self.revised)
        service.load()
        return service

    def test_damaged_append_leaves_no_publication(self):
        service = self.coordinator()
        path = self.revised / "sources/a/extra.wrs"
        raw = path.read_bytes()
        path.write_bytes(raw[:-1] + bytes([raw[-1] ^ 1]))
        with self.assertRaises(ValueError):
            service.publish(self.revision)
        recovered = self.coordinator()
        self.assertEqual(recovered.request("GET", "/v1/revision", {}, {})[0], 404)
        self.assertEqual(recovered.base, service.base)

    def test_publish_and_recover(self):
        service = self.coordinator()
        self.assertEqual(service.request("GET", "/v1/revision", {}, {})[0], 404)
        with self.assertRaises(ValueError):
            service.publish(dict(self.revision, manifest_sha256="0" * 64))
        status, published = service.publish(self.revision)
        self.assertEqual(status, 200)
        recovered = self.coordinator()
        self.assertEqual(recovered.publish(self.revision), (200, published))
        self.assertEqual(recovered.publish(dict(self.revision, from_step=1))[0], 409)
        full, lineage = build(self.revised)
        self.assertEqual(recovered.revised, (published, full, lineage))
        self.assertEqual(recovered.base[0], build(self.base)[0])
        path = f"/v1/samples/{self.sid}/documents"
        _, old = recovered.request("GET", path, {}, {})
        _, new = recovered.request("GET", path, {"plan": [published["plan_id"]]}, {})
        self.assertEqual(new, documents(full, lineage, self.sid))
        self.assertEqual((old["spans"][0]["record"], new["spans"][0]["record"]), (0, 1))
        self.assertEqual(recovered.request("GET", path, {"plan": ["unknown"]}, {})[0], 404)

    def test_one_of_several_proposals_wins(self):
        service = self.coordinator()
        proposals = [dict(self.revision, from_step=n % 2) for n in range(8)]
        together = threading.Barrier(len(proposals))

        def propose(revision):
            together.wait()
            return service.publish(revision)

        with ThreadPoolExecutor(len(proposals)) as pool:
            answers = list(pool.map(propose, proposals))
        winner = service.revised[0]
        for revision, answer in zip(proposals, answers):
            expected = (200, winner) if revision == winner["revision"] else (409, {"error": "REVISION_CONFLICT"})
            self.assertEqual(answer, expected)
        self.assertEqual(self.coordinator().revised, service.revised)

    def test_an_interrupted_write_is_no_publication(self):
        self.coordinator()
        (self.state_dir / "revision.json.tmp").write_bytes(b'[{"revision":')
        recovered = self.coordinator()
        self.assertEqual(recovered.request("GET", "/v1/revision", {}, {})[0], 404)
        # Nobody has published anything, so the first proposal has no claim and another one can win.
        other = dict(self.revision, from_step=1)
        self.assertEqual(recovered.publish(other)[0], 200)
        self.assertEqual(recovered.publish(self.revision)[0], 409)
        self.assertEqual(self.coordinator().revised, recovered.revised)

    def listen(self, server):
        thread = threading.Thread(target=server.serve_forever, args=(.05,), daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        return f"http://127.0.0.1:{server.server_port}"

    def loader(self, coordinator, rank=0, **revision):
        """A loader without workers. It packs every sample itself."""
        job = {"name": "job", "seed": 23, "max_steps": 2,
               "data": {"dataset": str(self.base), "revision": dict(self.revision, **revision),
                        "mixture": [{"from_step": 0, "weights": {"a": 1, "b": 1}}]}}
        loader = Loader(job, rank, 2, {"coordinator": coordinator, "workers": {}}, revision_root=self.revised,
                        state_root=self.state_dir / "trainer")
        self.addCleanup(loader.close)
        return loader

    def serve(self, service):
        server = coord.Server(("127.0.0.1", 0), coord.Handler)
        server.coordinator = service
        return self.listen(server)

    def test_fallback_cache_and_stale_success(self):
        service = self.coordinator()
        service.publish(self.revision)
        loader = self.loader(self.serve(service))
        self.assertTrue(loader.revision_ready.wait(5))
        loader.state_dict()
        with self.assertRaises(ValueError):
            loader.load_state_dict(loader.order.state(3 * 32, 0, 2))
        a, b = service.base[0]["plan_id"], service.revised[1]["plan_id"]
        old, new = {"plan_id": a, "sid": self.sid}, {"plan_id": b, "sid": self.sid}
        before, after, again = loader._rows([old, new, old])
        self.assertEqual(before, again)
        self.assertEqual(before, [4 + ord("y")] * 128 + [2])
        self.assertEqual(after, [4 + ord("z")] * 128 + [2])
        self.assertEqual(loader.fallback["b"], 3)
        replies = [(a, frame([(self.sid, before)])), (b, frame([(self.sid, after)]))]

        class Worker(BaseHTTPRequestHandler):
            def do_GET(self):
                plan_id, payload = replies.pop(0)
                self.send_response(200)
                self.send_header("Content-Length", str(len(payload)))
                self.send_header("X-Wren-Plan", plan_id)
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, *args):
                pass

        loader.workers = {"only": self.listen(ThreadingHTTPServer(("127.0.0.1", 0), Worker))}
        self.assertEqual(loader._rows([new]), [after])
        self.assertFalse(replies)
        self.assertEqual(loader.fallback["b"], 3)

    def test_nothing_is_packed_while_the_queue_lasts(self):
        pool = ThreadPoolExecutor(1)
        self.addCleanup(pool.shutdown)  # after the loader is closed, which ends a call that still waits
        loader = self.loader(self.serve(self.coordinator()))
        loader.degraded = True  # It has already waited for the workers.
        for _ in range(RESERVE + 1):
            loader.queue.put(None)
        rows = pool.submit(loader._rows, [{"sid": self.sid}])
        time.sleep(.5)
        self.assertFalse(rows.done())
        loader.queue.get()
        self.assertEqual(rows.result(10), [[4 + ord("y")] * 128 + [2]])
        self.assertEqual(loader.fallback["b"], 1)

    def test_loader_waits_at_the_boundary_for_the_publication(self):
        service = self.coordinator()
        loader = self.loader(self.serve(service), from_step=1)
        # Rank 0 of 2 has four micro-batches before the boundary. B is visible all the time.
        window = loader._window(0, 8)
        self.assertEqual([samples[0]["position"] for samples in window], [0, 8, 16, 24])
        with ThreadPoolExecutor(1) as pool:
            waiting = pool.submit(loader._window, 4, 8)
            time.sleep(.5)
            self.assertFalse(waiting.done())
            _, published = service.publish(dict(self.revision, from_step=1))
            revised = waiting.result(10)
        self.assertEqual([samples[0]["position"] for samples in revised], [32, 40, 48, 56])
        self.assertEqual({sample["plan_id"] for samples in revised for sample in samples}, {published["plan_id"]})

    def test_a_stored_receipt_replaces_the_coordinator(self):
        service = self.coordinator()
        nowhere = "http://127.0.0.1:1"
        without = self.loader(nowhere)
        self.assertFalse(without.revision_ready.wait(1.5))
        service.publish(self.revision)
        first = self.loader(self.serve(service))
        self.assertTrue(first.revision_ready.wait(5))
        second = self.loader(nowhere, rank=1)
        self.assertTrue(second.revision_ready.wait(5))
        self.assertIsNone(second.revision_error)
        self.assertEqual(second.state_dict(), dict(first.state_dict(), rank=1))

    def test_another_publication_is_an_error(self):
        service = self.coordinator()
        service.publish(self.revision)
        loader = self.loader(self.serve(service), from_step=1)
        self.assertTrue(loader.revision_ready.wait(5))
        with self.assertRaisesRegex(ValueError, "another revision"):
            loader._window(4, 1)


if __name__ == "__main__":
    unittest.main()
