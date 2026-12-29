// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Unit tests for heron-watchdog. Prints one "ok NAME" / "not ok NAME" line per test.
#include <chrono>
#include <cstdio>
#include <cstring>
#include <string>

#include "beacon.h"
#include "config.h"
#include "monitor.h"
#include "reporter.h"

namespace {

int g_failures = 0;

#define EXPECT(cond)                                                     \
  do {                                                                   \
    if (!(cond)) {                                                       \
      std::printf("#   FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond);    \
      ++g_failures;                                                      \
    }                                                                    \
  } while (0)

void TestParseArgs() {
  const char* argv[] = {"heron-watchdog", "--beacon", "/dev/shm/heron/j/stage-1.beacon", "--stage", "2",
                        "--report-url", "http://127.0.0.1:7401/v1/watchdog", "--poll-ms", "500", "--job", "j-1"};
  heron::WatchdogConfig config;
  std::string error;
  EXPECT(heron::ParseArgs(11, const_cast<char**>(argv), &config, &error));
  EXPECT(config.stage == 2);
  EXPECT(config.job == "j-1");
  EXPECT(config.poll_interval == std::chrono::milliseconds(500));
}

void TestParseArgsRejectsUnknownFlag() {
  const char* argv[] = {"heron-watchdog", "--beacon", "/tmp/x", "--stage", "1", "--report-url",
                        "http://127.0.0.1:1/x", "--colour", "red"};
  heron::WatchdogConfig config;
  std::string error;
  EXPECT(!heron::ParseArgs(9, const_cast<char**>(argv), &config, &error));
  EXPECT(!error.empty());
}

void TestParseArgsRequiresStage() {
  const char* argv[] = {"heron-watchdog", "--beacon", "/tmp/x", "--report-url", "http://127.0.0.1:1/x"};
  heron::WatchdogConfig config;
  std::string error;
  EXPECT(!heron::ParseArgs(5, const_cast<char**>(argv), &config, &error));
}

void TestBeaconRoundTrip() {
  heron::BeaconRecord record{};
  std::memcpy(record.magic, "HBCN", 4);
  record.version = 1;
  record.stage = 3;
  record.pid = 4242;
  record.step = 17;
  record.heartbeat_ns = 123456789;
  record.progress_ns = 987654321;
  unsigned char buffer[heron::kBeaconFileSize];
  heron::EncodeBeacon(record, buffer, sizeof(buffer));
  heron::BeaconSample sample;
  EXPECT(heron::DecodeBeacon(buffer, sizeof(buffer), &sample));
  EXPECT(sample.present);
  EXPECT(sample.stage == 3 && sample.pid == 4242 && sample.step == 17);
  EXPECT(sample.heartbeat_ns == 123456789u && sample.progress_ns == 987654321u);
}

void TestRejectsForeignBeacon() {
  unsigned char buffer[heron::kBeaconFileSize];
  std::memset(buffer, 0, sizeof(buffer));
  heron::BeaconSample sample;
  EXPECT(!heron::DecodeBeacon(buffer, sizeof(buffer), &sample));
  EXPECT(!sample.present);
}

void TestMonitorDetectsStall() {
  heron::Monitor monitor(std::chrono::seconds(5));
  const auto t0 = heron::Monitor::Clock::time_point{} + std::chrono::hours(1);
  heron::BeaconSample sample;
  sample.present = true;
  sample.progress_ns = 1;
  EXPECT(monitor.Observe(sample, t0).state == heron::StageState::kAlive);
  EXPECT(monitor.Observe(sample, t0 + std::chrono::seconds(3)).state == heron::StageState::kAlive);
  const heron::Verdict stalled = monitor.Observe(sample, t0 + std::chrono::seconds(6));
  EXPECT(stalled.state == heron::StageState::kStalled);
  EXPECT(stalled.report);
  EXPECT(stalled.stalled_for == std::chrono::milliseconds(6000));
  sample.heartbeat_ns = 2;
  EXPECT(monitor.Observe(sample, t0 + std::chrono::seconds(7)).state == heron::StageState::kStalled);
  sample.progress_ns = 2;
  EXPECT(monitor.Observe(sample, t0 + std::chrono::seconds(7)).state == heron::StageState::kAlive);
}

void TestMonitorWaitsForBeacon() {
  heron::Monitor monitor(std::chrono::seconds(5));
  heron::BeaconSample missing;
  const heron::Verdict verdict = monitor.Observe(missing, heron::Monitor::Clock::now());
  EXPECT(verdict.state == heron::StageState::kWaiting);
  EXPECT(!verdict.report);
}

void TestParseUrl() {
  heron::Endpoint endpoint;
  EXPECT(heron::ParseUrl("http://127.0.0.1:7401/v1/watchdog", &endpoint));
  EXPECT(endpoint.host == "127.0.0.1" && endpoint.port == 7401 && endpoint.path == "/v1/watchdog");
  EXPECT(heron::ParseUrl("http://agent", &endpoint));
  EXPECT(endpoint.port == 80 && endpoint.path == "/");
  EXPECT(!heron::ParseUrl("https://agent/x", &endpoint));
  EXPECT(!heron::ParseUrl("http://agent:99999/x", &endpoint));
}

void TestEscapeJson() {
  EXPECT(heron::EscapeJson("a\"b\\c\n") == "a\\\"b\\\\c\\n");
  EXPECT(heron::EscapeJson(std::string(1, '\x01')) == "\\u0001");
}

struct TestCase {
  const char* name;
  void (*fn)();
};

}  // namespace

int main() {
  const TestCase cases[] = {
      {"parse_args", TestParseArgs},
      {"parse_args_rejects_unknown_flag", TestParseArgsRejectsUnknownFlag},
      {"parse_args_requires_stage", TestParseArgsRequiresStage},
      {"beacon_round_trip", TestBeaconRoundTrip},
      {"rejects_foreign_beacon", TestRejectsForeignBeacon},
      {"monitor_detects_stall", TestMonitorDetectsStall},
      {"monitor_waits_for_beacon", TestMonitorWaitsForBeacon},
      {"parse_url", TestParseUrl},
      {"escape_json", TestEscapeJson},
  };
  int failed_cases = 0;
  for (const TestCase& test : cases) {
    const int before = g_failures;
    test.fn();
    const bool ok = g_failures == before;
    failed_cases += ok ? 0 : 1;
    std::printf("%s %s\n", ok ? "ok" : "not ok", test.name);
  }
  std::printf("# %zu tests, %d failed\n", sizeof(cases) / sizeof(cases[0]), failed_cases);
  return failed_cases == 0 ? 0 : 1;
}
