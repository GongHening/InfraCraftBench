// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Container files under <data_dir>/tdc. Replicas are r-<object>-<chunk>.tdc; the
// ec-migrate prototype stores one fragment file per stripe position.
#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "container.h"

namespace tw {

struct ReadResult {
  int status = 200;  // 200, 404 (absent), 416 (range), 500 (corrupt or I/O)
  std::string data;
  uint64_t payload_length = 0;
  std::string error;
};

class Store {
 public:
  explicit Store(const std::string& data_dir);

  std::string replica_path(uint64_t object_id, uint32_t index) const;
  std::string fragment_path(uint64_t object_id, uint32_t stripe, uint32_t position) const;

  // Writes a container through a temporary file. `durable` requests an fsync of the
  // file before it is renamed into place.
  bool write(const std::string& path, Header header, const std::string& payload, bool durable, std::string* error);
  // Reads [offset, offset+length) of the payload, verifying the covering blocks.
  ReadResult read(const std::string& path, uint64_t offset, uint64_t length, bool whole) const;
  bool exists(const std::string& path) const;
  bool remove(const std::string& path);
  std::vector<std::string> containers() const;
  // 0 = valid, 1 = corrupt, 2 = unreadable.
  int verify(const std::string& path, Header* header, std::string* error) const;
  uint64_t used_bytes() const;

 private:
  std::string root_;
};

}  // namespace tw
