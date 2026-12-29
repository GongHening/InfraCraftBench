// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Process-wide counters exported on a plain-text HTTP endpoint.
#pragma once

#include <atomic>
#include <cstdint>
#include <string>

namespace ckptd {

struct Counters {
  std::atomic<uint64_t> bytes_written{0};
  std::atomic<uint64_t> checkpoints_written{0};
  std::atomic<uint64_t> write_errors{0};
  std::atomic<uint64_t> last_write_ms{0};
  std::atomic<uint64_t> active_transfers{0};
};

Counters& GlobalCounters();
std::string RenderMetrics();
// Serves GET /metrics until the process exits. Returns false if the port cannot be bound.
bool ServeMetrics(int port, std::string* error);

}  // namespace ckptd
