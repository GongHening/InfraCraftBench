// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#include "config.h"

#include <cstdlib>
#include <fstream>

namespace ckptd {
namespace {

std::string Trim(const std::string& value) {
  std::size_t first = value.find_first_not_of(" \t\r");
  if (first == std::string::npos) return "";
  std::size_t last = value.find_last_not_of(" \t\r");
  return value.substr(first, last - first + 1);
}

bool ParseBool(const std::string& value, bool* out) {
  if (value == "true" || value == "1" || value == "yes") {
    *out = true;
    return true;
  }
  if (value == "false" || value == "0" || value == "no") {
    *out = false;
    return true;
  }
  return false;
}

}  // namespace

bool LoadConfig(const std::string& path, Config* config, std::string* error) {
  std::ifstream input(path);
  if (!input) {
    *error = "cannot open config " + path;
    return false;
  }
  std::string line;
  int number = 0;
  while (std::getline(input, line)) {
    ++number;
    std::size_t hash = line.find('#');
    if (hash != std::string::npos) line.resize(hash);
    line = Trim(line);
    if (line.empty()) continue;
    std::size_t equals = line.find('=');
    if (equals == std::string::npos) {
      *error = path + ":" + std::to_string(number) + ": expected key = value";
      return false;
    }
    std::string key = Trim(line.substr(0, equals));
    std::string value = Trim(line.substr(equals + 1));
    if (key == "socket") {
      config->socket_path = value;
    } else if (key == "root") {
      config->root = value;
    } else if (key == "metrics_port") {
      config->metrics_port = std::atoi(value.c_str());
    } else if (key == "compact_moments") {
      if (!ParseBool(value, &config->compact_moments)) {
        *error = path + ": compact_moments expects a boolean";
        return false;
      }
    } else if (key == "max_payload_bytes") {
      config->max_payload_bytes = std::strtoull(value.c_str(), nullptr, 10);
    } else if (key == "io_chunk_bytes") {
      config->io_chunk_bytes = std::atoi(value.c_str());
    } else {
      *error = path + ":" + std::to_string(number) + ": unknown key " + key;
      return false;
    }
  }
  return true;
}

}  // namespace ckptd
