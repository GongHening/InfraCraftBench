// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Command-line configuration of heron-watchdog.
#pragma once

#include <chrono>
#include <string>

namespace heron {

struct WatchdogConfig {
  std::string beacon_path;
  std::string job;
  int stage = -1;
  std::chrono::milliseconds poll_interval{1000};
  std::chrono::steady_clock::duration stall_timeout = std::chrono::seconds(30);
  std::string report_url;
};

// Parses "--flag value" pairs. Returns false and sets *error on invalid input.
bool ParseArgs(int argc, char** argv, WatchdogConfig* config, std::string* error);

}  // namespace heron
