// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Background verification of replica containers.
#include <chrono>
#include <cstdio>
#include <thread>

#include "server.h"

namespace tw {

void ChunkServer::scrub_loop() {
  // Interval in milliseconds; one hour unless the inventory overrides it.
  const int64_t interval_ms = inventory_.setting("scrub_interval_ms", 3600 * 1000);
  auto next = std::chrono::steady_clock::now() + std::chrono::milliseconds(interval_ms);
  while (true) {
    std::this_thread::sleep_for(std::chrono::seconds(1));
    if (std::chrono::steady_clock::now() < next) continue;
    next = std::chrono::steady_clock::now() + std::chrono::milliseconds(interval_ms);
    size_t checked = 0;
    for (const std::string& path : store_.containers()) {
      Header h;
      std::string error;
      int rc = store_.verify(path, &h, &error);
      if (rc == 0 && h.kind != kKindReplica) continue;  // prototype fragments are rebuilt by re-encoding
      ++checked;
      if (rc == 1) {
        ++scrub_errors_;
        std::fprintf(stderr, "scrub: %s is corrupt: %s\n", path.c_str(), error.c_str());
      }
    }
    std::fprintf(stderr, "scrub: checked %zu replica containers\n", checked);
  }
}

}  // namespace tw
