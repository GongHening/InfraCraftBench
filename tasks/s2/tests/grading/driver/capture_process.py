"""Run HTTP capture on its own CPUs, independently of arrivals and faults."""
import multiprocessing
import os
import time
import traceback

from wire import Capture


class PrefixUnavailable(RuntimeError):
    """The live observer answered but the scheduled prefix barrier did not open."""


def capture_worker(pipe, facility, out, cpus):
    os.sched_setaffinity(0, set(cpus))
    capture = Capture(facility, 0, out, journal=True)
    # The gateway may contact billing before the trial has an origin.
    capture.epoch_offset_ns = time.time_ns() - time.monotonic_ns()
    closed = False
    try:
        capture.start()
        pipe.send(('ok', (capture.front_url, capture.billing_url)))
        while True:
            command, value = pipe.recv()
            if command == 'origin':
                capture.origin_ns, capture.epoch_offset_ns = value
                pipe.send(('ok', None))
            elif command == 'settlement':
                capture.start_settlement_relay()
                pipe.send(('ok', None))
            elif command == 'replays':
                pipe.send(('ok', capture.settlement_replays(value)))
            elif command == 'hold':
                capture.hold_settlement()
                pipe.send(('ok', None))
            elif command == 'release':
                pipe.send(('ok', capture.release_settlement()))
            elif command == 'watch':
                from continuation import PrefixBarrier
                from predicates import parse_wire
                identifiers, minimum, positions = value
                if positions:
                    with capture.lock:
                        capture.position_ids.update(identifiers)
                capture.observer = PrefixBarrier(identifiers, minimum, parse_wire)
                pipe.send(('ok', None))
            elif command == 'prefix':
                if capture.observer is None:
                    raise RuntimeError('no active continuation observation')
                # A behavioral timeout at this barrier must not discard the other channels.
                try:
                    prefix = capture.observer.wait(value)
                except RuntimeError as error:
                    pipe.send(('ok', (None, str(error))))
                else:
                    pipe.send(('ok', (prefix, None)))
            elif command == 'unwatch':
                capture.observer = None
                pipe.send(('ok', None))
            elif command == 'drain':
                try:
                    capture.await_idle(value)
                except TimeoutError:
                    pipe.send(('ok', False))
                else:
                    pipe.send(('ok', True))
            elif command == 'finish':
                for timeout in (15, 15):
                    try:
                        capture.await_idle(timeout)
                    except TimeoutError as error:
                        failure = str(error)
                        capture.interrupt()
                    else:
                        break
                else:
                    with capture.lock:
                        capture.dropped += capture.active_connections
                        capture.errors.append({'at_ms': capture.elapsed(), 'detail': failure})
                # Idle is a point-in-time observation. Background health checks
                # can arrive while the parent samples the devices. Stop the
                # listeners, join all handlers and close both journals before
                # returning their final count and any late capture errors.
                capture.close()
                closed = True
                pipe.send(('ok', capture.flush_journal()))
                break
            elif command == 'close':
                break
            else:
                raise ValueError(f'unknown capture command {command}')
    except EOFError:
        pass
    except Exception:
        pipe.send(('error', traceback.format_exc()))
    finally:
        if not closed:
            capture.close()
        pipe.close()


class CaptureProcess:
    def __init__(self, facility, out, cpus):
        self.context = multiprocessing.get_context('fork')
        self.parent, child = self.context.Pipe()
        self.process = self.context.Process(target=capture_worker, args=(child, facility, out, cpus))
        self.process.start()
        child.close()
        try:
            self.front_url, self.billing_url = self.receive(60)
        except BaseException:
            self.close()
            raise

    def receive(self, timeout):
        if not self.parent.poll(timeout):
            raise TimeoutError('independent HTTP capture worker did not answer in time')
        status, value = self.parent.recv()
        if status != 'ok':
            raise RuntimeError(value)
        return value

    def set_origin(self, ns, epoch_offset_ns):
        self.parent.send(('origin', (ns, epoch_offset_ns)))
        self.receive(10)

    def start_settlement(self):
        self.parent.send(('settlement', None))
        self.receive(15)

    def await_replays(self, tenants):
        self.parent.send(('replays', tenants))
        return self.receive(20)

    def hold_settlement(self):
        self.parent.send(('hold', None))
        self.receive(5)

    def release_settlement(self):
        """End the outage. Returns the number of requests to billing that it refused."""
        self.parent.send(('release', None))
        return self.receive(5)

    def watch(self, identifiers, minimum, *, positions=False):
        self.parent.send(('watch', (identifiers, minimum, positions)))
        self.receive(5)

    def wait_for_prefixes(self, timeout):
        self.parent.send(('prefix', timeout))
        prefix, error = self.receive(timeout + 5)
        if error is not None:
            raise PrefixUnavailable(error)
        return prefix

    def unwatch(self):
        self.parent.send(('unwatch', None))
        self.receive(5)

    def await_idle(self, timeout):
        """Whether every exchange ended in time. One that did not stays in the capture."""
        self.parent.send(('drain', timeout))
        return self.receive(timeout + 5)

    def finish(self):
        self.parent.send(('finish', None))
        return self.receive(180)

    def close(self):
        if self.process.is_alive():
            try:
                self.parent.send(('close', None))
            except (BrokenPipeError, OSError):
                pass
            self.process.join(20)
            if self.process.is_alive():
                self.process.terminate()
                self.process.join(5)
        self.parent.close()
