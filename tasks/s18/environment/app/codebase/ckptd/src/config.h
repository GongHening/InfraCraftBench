// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#pragma once

#include <cstdint>
#include <string>

namespace ckptd {

struct Config {
  std::string socket_path = "/tmp/osprey/ckptd.sock";
  std::string root = "/shared/osprey/ckpt";
  int metrics_port = 9464;
  bool compact_moments = false;
  uint64_t max_payload_bytes = 8ull << 30;
  int io_chunk_bytes = 4 << 20;
};

// Reads "key = value" lines; '#' starts a comment. Unknown keys are errors.
bool LoadConfig(const std::string& path, Config* config, std::string* error);

}  // namespace ckptd
