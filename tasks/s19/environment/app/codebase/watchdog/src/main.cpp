// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// heron-watchdog: per-node sidecar that watches one stage's progress beacon and
// reports stalls to the local heron-agent.
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <string>
#include <thread>

#include "beacon.h"
#include "config.h"
#include "monitor.h"
#include "reporter.h"

namespace {

std::atomic<bool> g_stop{false};

void HandleSignal(int) { g_stop.store(true); }

std::string ReportJson(const heron::WatchdogConfig& config, const heron::BeaconSample& sample,
                       const heron::Verdict& verdict) {
  return "{\"job\":\"" + heron::EscapeJson(config.job) + "\",\"stage\":" + std::to_string(config.stage) +
         ",\"pid\":" + std::to_string(sample.pid) + ",\"step\":" + std::to_string(sample.step) +
         ",\"stalled_for_ms\":" + std::to_string(verdict.stalled_for.count()) + ",\"state\":\"" +
         heron::StateName(verdict.state) + "\"}";
}

}  // namespace

int main(int argc, char** argv) {
  heron::WatchdogConfig config;
  std::string error;
  if (!heron::ParseArgs(argc, argv, &config, &error)) {
    std::fprintf(stderr, "heron-watchdog: %s\n", error.c_str());
    return 2;
  }
  heron::Endpoint endpoint;
  if (!heron::ParseUrl(config.report_url, &endpoint)) {
    std::fprintf(stderr, "heron-watchdog: invalid --report-url %s\n", config.report_url.c_str());
    return 2;
  }
  std::signal(SIGTERM, HandleSignal);
  std::signal(SIGINT, HandleSignal);

  heron::BeaconReader reader(config.beacon_path);
  heron::Monitor monitor(config.stall_timeout);
  heron::Reporter reporter(endpoint);
  const long long timeout_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(config.stall_timeout).count();
  std::fprintf(stderr, "heron-watchdog: watching %s (stage %d, stall timeout %lld ms)\n",
               config.beacon_path.c_str(), config.stage, timeout_ms);
  while (!g_stop.load()) {
    const auto now = heron::Monitor::Clock::now();
    const heron::BeaconSample sample = reader.Read();
    const heron::Verdict verdict = monitor.Observe(sample, now);
    if (verdict.report) {
      const int status = reporter.Post(ReportJson(config, sample, verdict));
      if (status < 200 || status >= 300) {
        std::fprintf(stderr, "heron-watchdog: report failed (status %d)\n", status);
      }
    }
    std::this_thread::sleep_for(config.poll_interval);
  }
  return 0;
}
