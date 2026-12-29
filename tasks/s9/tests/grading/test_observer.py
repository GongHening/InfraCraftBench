# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Controller observations keep the rollout used by the outgoing GET."""
import json
import threading
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import cluster


class ObserverTest(unittest.TestCase):
    def test_active_timeout_preserves_the_previous_sample(self):
        server = SimpleNamespace(ids=["n"], node=lambda _: "http://node", clock=SimpleNamespace(now=lambda: 2.0))
        previous = {"t": 1.0, "node": "n", "root": "old-root", "status": 200}
        observer = SimpleNamespace(cluster=server, lock=threading.Lock(), stop_event=threading.Event(),
                                   rollout=None, active=[previous], release_roots={}, track_capacity=(), interval=0)

        def timeout(*args, **kwargs):
            observer.stop_event.set()
            raise TimeoutError()

        with patch("urllib.request.urlopen", side_effect=timeout):
            cluster.Observer.run(observer)
        self.assertEqual(observer.active, [previous])

    def test_rollout_switch_during_get(self):
        # Exercise one iteration directly, without a thread, deployment or HTTP.
        for body_id in ("previous", "unexpected"):
            with self.subTest(body_id=body_id):
                server = SimpleNamespace(controller="http://controller", ids=[],
                                         clock=SimpleNamespace(now=lambda: 1.0))
                observer = SimpleNamespace(cluster=server, lock=threading.Lock(), stop_event=threading.Event(),
                                           rollout="previous", controller=[], interval=0)

                def switch(method, url, timeout):
                    self.assertEqual((method, url), ("GET", "http://controller/v1/rollouts/previous"))
                    observer.rollout = "next"
                    observer.stop_event.set()
                    body = {"id": body_id, "root": "old-root", "state": "completed"}
                    return 200, json.dumps(body).encode(), {}

                with patch.object(cluster, "call", side_effect=switch):
                    cluster.Observer.run(observer)
                self.assertEqual(len(observer.controller), 1)
                self.assertEqual(observer.controller[0]["rollout"], "previous")
                self.assertEqual(observer.controller[0]["body"]["id"], body_id)


if __name__ == "__main__":
    unittest.main()
