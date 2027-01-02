"""One persistent SDK adapter process per fixture client, with evaluator clocks."""
import ipaddress
import json
import os
from pathlib import Path
from queue import Empty, Queue
import select
import subprocess
import threading
import time
from urllib.parse import urlsplit


def reject_constant(value):
    raise ValueError('nonfinite number in an adapter frame: ' + value)


def cpu_slice(cpus, sdk):
    if len(cpus) < 2:
        return cpus
    offset = ('python', 'typescript').index(sdk)
    return cpus[offset::2]


class LoadClient:
    def __init__(self, facility, name, sdk, out, *, cpus):
        self.name = name
        self.failures = facility.adapter_failures
        self.out = Path(out)
        self.frames = Queue()
        self.sent_receipts = []
        self.pending = {}
        self.completed = {}
        self.process = None
        self.thread = None
        # Why the submission's adapter stopped working. Its unanswered calls then count as unsuccessful.
        self.failure = None
        self.container = f'{facility.name}-{name}'
        self.start_argv = [
            'docker', 'run', '-d', '--name', self.container, '--read-only',
            '--network', facility.name, '--cap-drop', 'ALL', '--user', '1000:1000',
            '--security-opt', 'no-new-privileges',
            '--cpuset-cpus', ','.join(map(str, cpus)),
            '-v', f'{facility.app}:/app:ro', facility.sdk_image, 'sleep', 'infinity',
        ]
        self.adapter_argv = ['docker', 'exec', '-i', self.container,
                             f'/app/.idd-build/sdk/{sdk}/sdk-load']

    def __enter__(self):
        try:
            subprocess.run(self.start_argv, capture_output=True, check=True, timeout=30)
        except BaseException:
            self.__exit__(None, None, None)
            raise
        return self

    def restrict_egress(self, config):
        pid = subprocess.check_output(['docker', 'inspect', '--format', '{{.State.Pid}}', self.container],
                                      text=True, timeout=10).strip()
        endpoints = {urlsplit(config[key]) for key in ('base_url', 'billing_url') if key in config}
        firewall = ['nsenter', '-t', pid, '-n', 'iptables', '-w']
        for endpoint in sorted(endpoints):
            address = str(ipaddress.IPv4Address(endpoint.hostname))
            port = endpoint.port or (443 if endpoint.scheme == 'https' else 80)
            subprocess.run([*firewall, '-A', 'OUTPUT', '-p', 'tcp', '-d', address,
                            '--dport', str(port), '-j', 'ACCEPT'], capture_output=True, check=True, timeout=10)
        subprocess.run([*firewall, '-P', 'OUTPUT', 'DROP'], capture_output=True, check=True, timeout=10)

    def start_adapter(self):
        with (self.out / f'{self.name}.stderr').open('wb') as stderr:
            self.process = subprocess.Popen(self.adapter_argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                            stderr=stderr)
        os.set_blocking(self.process.stdin.fileno(), False)
        self.thread = threading.Thread(target=self.read_frames, daemon=True)
        self.thread.start()

    def read_frames(self):
        try:
            with ((self.out / f'{self.name}.stdout').open('wb', buffering=262144) as raw,
                  (self.out / f'{self.name}.received.jsonl').open('w', buffering=262144) as times):
                for line in self.process.stdout:
                    at_ns = time.monotonic_ns()
                    raw.write(line)
                    frame = json.loads(line, parse_constant=reject_constant)
                    if not isinstance(frame, dict):
                        raise ValueError(f'{self.name}: expected a JSON object')
                    times.write(json.dumps({'at_ns': at_ns, 'id': frame.get('id')}) + '\n')
                    self.frames.put((at_ns, frame))
        except Exception as exc:
            self.frames.put(exc)
        finally:
            self.frames.put(EOFError(f'{self.name}: adapter stdout closed'))

    def request(self, command):
        message = json.dumps(command, separators=(',', ':'), allow_nan=False).encode() + b'\n'
        sent_ns = time.monotonic_ns()
        pipe = self.process.stdin.fileno()
        writable = select.poll()
        writable.register(pipe, select.POLLOUT)
        deadline = time.monotonic() + 10
        while message:
            if not writable.poll(max(0, deadline - time.monotonic()) * 1000):
                raise TimeoutError(f'{self.name}: adapter does not read its input')
            message = message[os.write(pipe, message):]
        self.sent_receipts.append((sent_ns, command))
        return sent_ns

    def receive(self, deadline):
        try:
            value = self.frames.get(timeout=max(0, deadline - time.monotonic()))
        except Empty as error:
            raise TimeoutError(f'{self.name}: adapter frame not received before timeout') from error
        if isinstance(value, Exception):
            raise value
        return value

    def connect(self, config):
        self.restrict_egress(config)
        self.start_adapter()
        try:
            self.request({'cmd': 'connect', 'config': config})
            if self.receive(time.monotonic() + 30)[1] != {'result': 'connected'}:
                raise ValueError(f'{self.name}: invalid connect response')
        except (OSError, ValueError, EOFError) as error:
            self.failure = f'{type(error).__name__}: {error}'

    def submit(self, call_id, args, at_epoch_ms):
        if call_id in self.pending or call_id in self.completed:
            raise ValueError(f'{self.name}: duplicate call identifier {call_id}')
        if self.failure:
            return self.abandon(call_id, time.monotonic_ns())
        try:
            sent_ns = self.request({'cmd': 'submit', 'id': call_id, 'args': args,
                                    'at_epoch_ms': at_epoch_ms})
        except OSError as error:
            self.failure = f'{type(error).__name__}: {error}'
            return self.abandon(call_id, time.monotonic_ns())
        self.pending[call_id] = sent_ns
        return sent_ns

    def abandon(self, call_id, submitted_ns):
        self.completed[call_id] = {'id': call_id, 'submitted_ns': submitted_ns, 'received_ns': time.monotonic_ns(),
                                   'submitted': call_id in self.pending,
                                   'sdk_result': {'result': 'no_result', 'detail': self.failure}}
        return submitted_ns

    def complete(self, at_ns, frame):
        call_id = frame.get('id')
        if not isinstance(call_id, str) or call_id not in self.pending or 'sdk_result' not in frame:
            raise ValueError(f'{self.name}: unexpected completion {call_id}')
        self.completed[call_id] = {
            'id': call_id,
            'submitted_ns': self.pending.pop(call_id),
            'received_ns': at_ns,
            'sdk_result': frame['sdk_result'],
        }

    def wait(self, call_id, timeout):
        deadline = time.monotonic() + timeout
        while call_id not in self.completed:
            self.complete(*self.receive(deadline))
        return self.completed[call_id]

    def drain(self, timeout):
        """The outcome of every submitted call. A call that the adapter left open has the result `no_result`."""
        if not self.failure:
            try:
                return self.finish(timeout)
            except (OSError, ValueError, EOFError, RuntimeError, subprocess.TimeoutExpired) as error:
                self.failure = f'{type(error).__name__}: {error}'
        while True:
            try:
                self.complete(*self.receive(0))
            except TimeoutError:
                break
            except (ValueError, EOFError):
                continue
        for call_id, submitted_ns in self.pending.items():
            self.abandon(call_id, submitted_ns)
        self.pending = {}
        return dict(self.completed)

    def finish(self, timeout):
        self.request({'cmd': 'drain'})
        self.process.stdin.close()
        deadline = time.monotonic() + timeout
        while True:
            at_ns, frame = self.receive(deadline)
            if frame == {'result': 'drained'}:
                if self.pending:
                    raise ValueError(f'{self.name}: adapter drained with unfinished calls')
                break
            self.complete(at_ns, frame)
        if self.process.wait(timeout=max(0, deadline - time.monotonic())):
            raise RuntimeError(f'{self.name}: adapter failed after drain')
        try:
            self.receive(deadline)
        except EOFError:
            return dict(self.completed)
        raise ValueError(f'{self.name}: unexpected frame after drain')

    def __exit__(self, *_):
        try:
            subprocess.run(['docker', 'rm', '-f', self.container], capture_output=True, timeout=15)
        except subprocess.TimeoutExpired:
            pass  # tests/execute removes the containers of the run by their label
        finally:
            if self.failure:
                self.failures.append(f'{self.name}: {self.failure}')
            with (self.out / f'{self.name}.sent.jsonl').open('w') as raw:
                for sent_ns, command in self.sent_receipts:
                    raw.write(json.dumps({'sent_ns': sent_ns, 'command': command}) + '\n')
            if self.process is not None:
                if self.process.poll() is None:
                    self.process.kill()
                self.process.wait(timeout=15)
                if self.thread is not None and self.thread.ident is not None:
                    self.thread.join(timeout=15)
                self.process.stdin.close()
                self.process.stdout.close()


def drain_all(adapters, timeout):
    """Outcomes by call. An adapter that hangs does not use up the time in which the others can answer."""
    deadline = time.monotonic() + timeout
    return {key: value for adapter in adapters.values()
            for key, value in adapter.drain(max(5, deadline - time.monotonic())).items()}
