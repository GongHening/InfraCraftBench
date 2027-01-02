"""Read request evidence from the evaluator's SimAccel device."""
from cbtools.runtime.simaccel import Device as SimAccelDevice


class Device(SimAccelDevice):
    def token_events(self, tag):
        return self.productions([tag])[tag]

    def productions(self, tags):
        """The token events of each tag, from one look at the log."""
        self.sync()
        return {tag: list(self._events.get(tag, [])) for tag in tags}

    def step_lateness(self, start_ns, end_ns):
        """Nearest-rank P99 for completed Steps in a replay, including warm-up."""
        self.sync()
        # simaccel_admin.proto StepRecord: t_release_ns is field 5,
        # late_ns and wake_late_ns are signed fields 8 and 9.
        steps = [s for s in self.steps.values() if start_ns <= s[4] <= end_ns]
        if not steps:
            return None
        rank = (99 * len(steps) + 99) // 100
        return {'steps': len(steps),
                'wake_late_p99_ns': sorted(s[8] for s in steps)[rank-1],
                'release_late_p99_ns': sorted(s[7] for s in steps)[rank-1]}

    def tags(self):
        """The accounting of every tag that the device has seen."""
        offset = 0
        while True:
            page = self.rpc('ListTagStats', {'first_tag_id': offset, 'limit': 10000})
            yield from page['tag']
            offset = int(page['next_tag_id'])
            if offset >= int(page['tags_total']):
                return

    def total_charged(self):
        return sum(int(tag['device_ns']) for tag in self.tags())
