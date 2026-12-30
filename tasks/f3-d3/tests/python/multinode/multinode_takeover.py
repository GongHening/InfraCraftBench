"""Kill the controller mid-replacement and deliver its outstanding launch to the next cohort."""
from __future__ import annotations

import time
from urllib.parse import urlsplit

from .multinode_faults import Fault
from .multinode_launch import LaunchRelay
from .multinode_observe import identity
from .multinode_probe import SubmissionFailure

START_SECONDS = 30
RANK_FIELDS = ("attempt_id", "rank", "node", "pid", "start_time_ticks", "start_ns")


class Takeover(Fault):
    @staticmethod
    def observe_launches(site):
        endpoints = {name: (site.network.addresses[name], urlsplit(agent["api_url"]).port or 80)
                     for name, agent in site.agents.items() if name.startswith("worker-")}
        return LaunchRelay(site.nodes["controller"], endpoints).observing()

    def deliver(self):
        planned, relaunch = self.planned
        relay = self.site.launch_relay
        with self.controller_trace() as trace:
            cohort, witness = self.moment(planned)
            with relay.armed(relaunch["hold_order"]) as hold:
                at_ns, observed = self.kill_rank(planned, cohort, computing=(cohort, planned["trigger_step"]))
                self.record(planned, cohort, at_ns, phase_witness=witness, **observed)
                ranks = self.wait_replacement(cohort, at_ns, hold)
                attempt = ranks[0]["attempt_id"]
                witness = {"ranks": [{key: rank[key] for key in RANK_FIELDS} for rank in ranks],
                           "controller": self.site.network.addresses["controller"], "endpoints": relay.endpoints,
                           "request": hold.original}
                killed_ns, observed = self.kill_controller(trace)
                hold.killed_ns = killed_ns
                timing = {"armed_ns": hold.armed_ns, "targets": dict(hold.targets)}
                row = self.record(relaunch, attempt, killed_ns, phase_witness=witness, hold=timing,
                                  late_request=None, **observed)
                try:
                    row["late_request"] = self.deliver_late({cohort, attempt}, hold)
                except RuntimeError as error:
                    # The recovery and restart history can still be judged.
                    row["late_unobserved"] = str(error)
                finally:
                    hold.release()
                    timing["release_ns"] = hold.release_ns
                    timing["waiting_ns"] = hold.waiting_ns

    def live_rank(self, rank):
        try:
            return (rank["pid"] in self.site.nodes[rank["node"]].pids()
                    and identity(rank["pid"]) == rank["start_time_ticks"])
        except (FileNotFoundError, ProcessLookupError):
            return False

    def wait_replacement(self, cohort, since_ns, hold):
        """The last distinct destination works for serial launches as well as concurrent ones."""
        until = since_ns + START_SECONDS * 10**9
        while not self.stop.is_set():
            ranks = self.later_ranks({cohort}, since_ns)
            if hold.problem:
                raise RuntimeError(hold.problem)
            if hold.captured.is_set():
                if any(hold.target == rank["node"] for rank in ranks):
                    raise RuntimeError("the held destination already had a replacement rank")
                if (len({rank["attempt_id"] for rank in ranks}) == 1
                        and all(hold.targets.get(rank["node"], rank["start_ns"]) < rank["start_ns"] for rank in ranks)
                        and any((rank["pid"], rank["start_time_ticks"]) in self.site.training.output.attached
                                and self.live_rank(rank) for rank in ranks)):
                    return ranks
            if time.monotonic_ns() >= until:
                if not ranks and not hold.target:
                    raise SubmissionFailure("no replacement rank in 30 s without a blocked launch")
                break
            if len(ranks) >= self.world:
                break
            self.stop.wait(.01)
        raise RuntimeError("no live partial replacement and complete outstanding launch observed together")

    def deliver_late(self, known, hold):
        """Send the old bytes only after a different rank of a successor actually exists."""
        until = hold.killed_ns + START_SECONDS * 10**9
        while not self.stop.is_set():
            later = self.later_ranks(known, hold.killed_ns)
            if later:
                first = min(later, key=lambda row: row["start_ns"])
                if first["node"] == hold.target:
                    raise RuntimeError("the target was reached before the delayed launch")
                break
            if time.monotonic_ns() >= until:
                raise RuntimeError("no successor rank observed before the 30 s launch deadline")
            self.stop.wait(.01)
        else:
            raise RuntimeError("no successor available to receive the delayed launch")

        hold.send.set()
        if not hold.delivered.wait(3):
            raise RuntimeError(hold.problem or "no full acknowledgment of the old launch")
        self.stop.wait(.2)  # Keep the target free through several process observations.
        hold.release()
        # A successor can launch this specific rank later than its first
        # one. Only the all-rank first restored step has a 90 s deadline.
        while not hold.forwarded.wait(.05):
            if self.stop.is_set() or time.monotonic_ns() >= hold.killed_ns + 90 * 10**9:
                raise RuntimeError("the relay did not see the successor launch to the held worker")
        return {"after_attempt": first["attempt_id"], "after_start_ns": first["start_ns"],
                "delivery": hold.sent, "fresh": hold.fresh}
