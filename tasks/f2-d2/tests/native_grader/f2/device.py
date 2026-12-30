"""Read request evidence from the evaluator's SimAccel device."""
from cbtools.runtime.simaccel import Device as SimAccelDevice


class Device(SimAccelDevice):
    def token_events(self, tag):
        return self.productions([tag])[tag]

    def productions(self, tags):
        """The token events of each tag, from one look at the log."""
        self.sync()
        return {tag: list(self._events.get(tag, [])) for tag in tags}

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
