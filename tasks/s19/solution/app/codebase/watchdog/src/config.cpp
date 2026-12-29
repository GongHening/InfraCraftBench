// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#include "config.h"

#include <cerrno>
#include <cstdlib>

namespace heron {
namespace {

bool ParseInt(const char* text, long long* value) {
  if (text == nullptr || *text == '\0') {
    return false;
  }
  char* end = nullptr;
  errno = 0;
  const long long parsed = std::strtoll(text, &end, 10);
  if (errno != 0 || end == nullptr || *end != '\0') {
    return false;
  }
  *value = parsed;
  return true;
}

}  // namespace

bool ParseArgs(int argc, char** argv, WatchdogConfig* config, std::string* error) {
  for (int i = 1; i < argc; ++i) {
    const std::string flag = argv[i];
    if (i + 1 >= argc) {
      *error = "missing value for " + flag;
      return false;
    }
    const char* value = argv[++i];
    long long number = 0;
    if (flag == "--beacon") {
      config->beacon_path = value;
    } else if (flag == "--job") {
      config->job = value;
    } else if (flag == "--stage") {
      if (!ParseInt(value, &number) || number < 0 || number > 3) {
        *error = "invalid --stage";
        return false;
      }
      config->stage = static_cast<int>(number);
    } else if (flag == "--poll-ms") {
      if (!ParseInt(value, &number) || number < 10) {
        *error = "invalid --poll-ms";
        return false;
      }
      config->poll_interval = std::chrono::milliseconds(number);
    } else if (flag == "--stall-timeout-ms") {
      if (!ParseInt(value, &number) || number < 1) {
        *error = "invalid --stall-timeout-ms";
        return false;
      }
      config->stall_timeout = std::chrono::milliseconds(number);
    } else if (flag == "--report-url") {
      config->report_url = value;
    } else {
      *error = "unknown flag " + flag;
      return false;
    }
  }
  if (config->beacon_path.empty() || config->report_url.empty() || config->stage < 0) {
    *error = "--beacon, --stage and --report-url are required";
    return false;
  }
  return true;
}

}  // namespace heron
