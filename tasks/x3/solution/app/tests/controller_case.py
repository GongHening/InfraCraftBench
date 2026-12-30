# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Fixture of the controller tests: a coordinator on a temporary database, without any process around it."""
import io
import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest

ROOT = Path(__file__).resolve().parents[1]
for part in ('task/workload', 'codebase/workload', 'codebase/platform', 'codebase'):
    sys.path.insert(0, str(ROOT / part))
from coordinator import Coordinator
from server import Handler


class ControllerCase(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / 'jobs.db'
        self.schema = json.loads((ROOT / 'task/interfaces/job.schema.json').read_text())
        quota = {'max_active_jobs': 2, 'max_rollout_workers': 4, 'max_buffered_samples': 256, 'max_inflight_generate': 1}
        self.inventory = {
            'tenants': [{'name': 'orchid', 'bucket': 'bucket', 'reward_credential': 'test', 'ostore_credential': 'test',
                         'quota': quota}],
            'nodes': [{'name': f'slot{index}', 'role': 'rollout'} for index in range(4)],
            'ostore_url': '', 'reward_url': '', 'otlp_traces_url': ''}
        self.c = self.open_controller()
        self.addCleanup(lambda: self.c.db.close())

    def open_controller(self):
        return Coordinator(self.inventory, self.path, self.schema, 32)

    def reopen(self):
        """Replace the coordinator, as after a kill of its Pod."""
        self.c.db.close()
        self.c = self.open_controller()

    def call(self, name, *args, **kwargs):
        return self.c.call(getattr(self.c, name), *args, **kwargs)

    def submit(self, spec, key='submit'):
        return self.call('submit', 'orchid', key, spec)[1]['job_id']

    def events(self, job):
        return [json.loads(row['data']) for row in self.c.items('SELECT data FROM events WHERE job=? ORDER BY seq', job)]

    def handler(self, body, **headers):
        """An HTTP handler that has received a request but no connection."""
        handler = Handler.__new__(Handler)
        handler.server = SimpleNamespace(model=self.c, channel='api', tokens={
            'own': ('tenant', 'orchid'), 'other': ('tenant', 'basalt')})
        handler.headers = {'Content-Length': str(len(body))} | headers
        handler.rfile = io.BytesIO(body)
        return handler
