"""Record authenticated-service request boundaries in a dedicated fault trial."""
from __future__ import annotations

import importlib.util
import json
import os
from pathlib import Path
import sys
import time
from urllib.parse import unquote, urlsplit


def main():
    service, destination, *arguments = sys.argv[1:]
    mod = importlib.util.spec_from_file_location('x3_service', service)
    target = importlib.util.module_from_spec(mod)
    mod.loader.exec_module(target)
    report = Path(destination)
    kind = report.name.split('.')[0]
    original = target.Handler

    class ObservedHandler(original):
        def capture_start(self):
            key = self.headers.get('Idempotency-Key') if kind == 'reward' else None
            row = {'at_ns': time.monotonic_ns(), 'method': self.command, 'target': self.path,
                   'peer': self.client_address[0], 'key': key}
            line = (json.dumps(row, separators=(',', ':')) + '\n').encode()
            fd = os.open(report, os.O_APPEND | os.O_CREAT | os.O_WRONLY, 0o600)
            try:
                os.write(fd, line)
            finally:
                os.close(fd)

        def do_GET(self):
            path = unquote(urlsplit(self.path).path)
            if kind == 'ostore' and '/o/jobs/' in path:
                self.capture_start()
            super().do_GET()

        def do_POST(self):
            if kind == 'reward' and self.path == '/v1/reward':
                self.capture_start()
            super().do_POST()

    target.Handler = ObservedHandler
    sys.argv[:] = [service, *arguments]
    target.main()


if __name__ == '__main__':
    main()
