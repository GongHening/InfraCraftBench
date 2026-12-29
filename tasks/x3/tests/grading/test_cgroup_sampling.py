"""Pod removal races while sampling the cgroup v2 hierarchy during fault injection."""
import errno
from io import StringIO
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'driver'))
import cgroups


class SamplingTest(unittest.TestCase):
    def test_removed_container_does_not_stop_observer(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            group = root / 'pod01.slice'
            child = group / 'removed.scope'
            child.mkdir(parents=True)
            (child / 'cgroup.procs').touch()
            (group / 'cgroup.procs').write_text('123\n')
            (group / 'memory.current').write_text('1024\n')
            (group / 'memory.peak').write_text('4096\n')
            original = Path.read_text

            def read(path):
                if path in (child / 'cgroup.procs', group / 'memory.peak'):
                    raise OSError(errno.ENODEV, 'No such device')
                return original(path)

            resources, processes = StringIO(), StringIO()
            observer = cgroups.Sampler({'node': root}, resources, processes)
            pod = {'spec': {'nodeName': 'node'}, 'metadata': {'uid': '01', 'name': 'worker'}}
            with patch.object(cgroups, 'CGROUPS', root), patch.object(Path, 'read_text', read), \
                    patch.object(cgroups, 'process', return_value=((123, 1), {'pid': 123})) as lookup:
                observer.sample([pod])
                lookup.assert_called_once_with(123, ['pod01.slice'])
                observer.sample([])
            row = json.loads(resources.getvalue())
            self.assertEqual(row['memory_bytes'], 1024)
            self.assertNotIn('memory_peak_bytes', row)
            self.assertEqual([json.loads(line)['observation'] for line in processes.getvalue().splitlines()],
                             ['first_seen', 'no_longer_seen'])

    def test_only_disappearing_cgroups_are_skipped(self):
        path = Mock()
        for code in (errno.ENOENT, errno.ENODEV):
            path.read_text.side_effect = OSError(code, 'removed')
            self.assertEqual(cgroups.read_pids(path), [])
        for code in (errno.EACCES, errno.EIO):
            path.read_text.side_effect = OSError(code, 'unreadable')
            with self.assertRaises(OSError):
                cgroups.read_pids(path)
