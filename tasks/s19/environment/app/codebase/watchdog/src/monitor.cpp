// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#include "monitor.h"

namespace heron {

Monitor::Monitor(Clock::duration stall_timeout, Clock::duration report_every)
    : stall_timeout_(stall_timeout), report_every_(report_every) {}

Verdict Monitor::Observe(const BeaconSample& sample, Clock::time_point now) {
  Verdict verdict;
  if (!sample.present) {
    // Not published yet: the stage is still importing torch or joining the group.
    return verdict;
  }
  if (!seen_ || sample.heartbeat_ns != last_heartbeat_) {
    seen_ = true;
    last_heartbeat_ = sample.heartbeat_ns;
    last_change_ = now;
    reported_stall_ = false;
  }
  const Clock::duration stalled = now - last_change_;
  verdict.stalled_for = std::chrono::duration_cast<std::chrono::milliseconds>(stalled);
  if (stalled >= stall_timeout_) {
    verdict.state = StageState::kStalled;
    verdict.report = !reported_stall_ || now - last_report_ >= report_every_;
    reported_stall_ = true;
  } else {
    verdict.state = StageState::kAlive;
    verdict.report = now - last_report_ >= report_every_;
  }
  if (verdict.report) {
    last_report_ = now;
  }
  return verdict;
}

const char* StateName(StageState state) {
  switch (state) {
    case StageState::kWaiting:
      return "waiting";
    case StageState::kAlive:
      return "alive";
    case StageState::kStalled:
      return "stalled";
  }
  return "unknown";
}

}  // namespace heron
