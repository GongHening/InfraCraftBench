// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Liveness tracking of one stage from successive beacon samples.
#pragma once

#include <chrono>
#include <cstdint>

#include "beacon.h"

namespace heron {

enum class StageState { kWaiting, kAlive, kStalled };

struct Verdict {
  StageState state = StageState::kWaiting;
  std::chrono::milliseconds stalled_for{0};
  bool report = false;
};

class Monitor {
 public:
  using Clock = std::chrono::steady_clock;

  explicit Monitor(Clock::duration stall_timeout,
                   Clock::duration report_every = std::chrono::seconds(15));

  Verdict Observe(const BeaconSample& sample, Clock::time_point now);

 private:
  Clock::duration stall_timeout_;
  Clock::duration report_every_;
  bool seen_ = false;
  bool reported_stall_ = false;
  uint64_t last_heartbeat_ = 0;
  Clock::time_point last_change_{};
  Clock::time_point last_report_{};
};

const char* StateName(StageState state);

}  // namespace heron
