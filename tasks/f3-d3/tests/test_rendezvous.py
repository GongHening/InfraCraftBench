"""The reference coordinator must keep TCPStore out of the worker client port pool."""
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'solution/app/codebase'))
try:
    from trainplat.gang import rendezvous_port
    from trainplat.nodes import AGENT_PORT, CONTROL_PORT
finally:
    sys.path.pop(0)


class RendezvousPortTests(unittest.TestCase):
    def test_listeners_do_not_overlap_agent_or_ephemeral_ports(self):
        ports = {rendezvous_port('job-00000000ffffffff', i) for i in range(1, 12001)}
        self.assertEqual(len(ports), 12000)
        self.assertGreater(min(ports), max(AGENT_PORT, CONTROL_PORT))
        self.assertLess(max(ports), 32768)

    def test_all_ranks_agree_and_a_retry_uses_a_fresh_port(self):
        job = 'job-0000000000002ede'
        ports = [rendezvous_port(job, 1) for _ in range(4)]
        self.assertEqual(len(set(ports)), 1)
        self.assertNotEqual(ports[0], rendezvous_port(job, 2))
