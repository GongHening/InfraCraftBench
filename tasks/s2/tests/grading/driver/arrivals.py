"""Schedule fixture rows independently of service responses."""
from dataclasses import dataclass
import time


@dataclass(frozen=True)
class ClockSample:
    before_ns: int
    epoch_ns: int
    after_ns: int

    @classmethod
    def read(cls):
        before_ns = time.monotonic_ns()
        epoch_ns = time.time_ns()
        return cls(before_ns, epoch_ns, time.monotonic_ns())

    @property
    def offset_ns(self):
        return self.epoch_ns - (self.before_ns + self.after_ns) // 2

    def maximum_difference_ms(self, other):
        uncertainty_ns = (self.after_ns - self.before_ns + other.after_ns - other.before_ns) / 2
        return (abs(other.offset_ns - self.offset_ns) + uncertainty_ns) / 1e6


def since(origin_ns):
    """Milliseconds of the trial that have passed."""
    return (time.monotonic_ns() - origin_ns) / 1e6


def wait_until(target_ns):
    remaining_ns = target_ns - time.monotonic_ns()
    while remaining_ns > 0:
        time.sleep(min(remaining_ns / 1e9, .25))
        remaining_ns = target_ns - time.monotonic_ns()


def submit_arrivals(rows, clients, origin_ns, clock):
    """Submit each logical call when it is due and retain the actual pipe times."""
    last_ns = origin_ns
    submissions = {}
    for row in rows:
        scheduled_ns = origin_ns + round(row['at_ms'] * 1e6)
        if scheduled_ns < last_ns:
            raise ValueError('arrival times are out of order')
        last_ns = scheduled_ns
        args = {
            **row['body'],
            'request_id': row['id'],
            'idempotency_key': row['key'],
            'traffic_class': row['traffic_class'],
        }
        # The adapter's own JSON parser must carry integers beyond JavaScript's
        # exact range as decimal strings; the SDK entry points render raw int64 JSON.
        seed = args.get('seed')
        if type(seed) is int and abs(seed) > (1 << 53) - 1:
            args['seed'] = str(seed)
        wait_until(scheduled_ns)
        at_epoch_ms = (scheduled_ns + clock.offset_ns) // 1_000_000
        sent_ns = clients[row['client']].submit(row['id'], args, at_epoch_ms)
        if sent_ns < scheduled_ns:
            raise RuntimeError(f"early submission for {row['id']}")
        submissions[row['id']] = sent_ns
    return submissions
