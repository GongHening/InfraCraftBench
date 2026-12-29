// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Checkpoint storage for the osprey-ckpt-v1 container.
#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "config.h"
#include "json_lite.h"
#include "sha256.h"

namespace ckptd {

// On-disk header of state.osck. Written with memcpy, so the layout (including
// the padding the compiler inserts on x86-64) is part of the file format.
struct V1Header {
  char magic[8];
  uint16_t version;
  uint8_t flags;
  uint32_t index_bytes;
  uint64_t payload_bytes;
  uint64_t step;
  uint32_t world_size;
  uint64_t created_unix_ms;
  uint32_t index_crc32;
};
static_assert(sizeof(V1Header) == 56, "osprey-ckpt-v1 header layout changed");

constexpr uint8_t kFlagCompactMoments = 0x01;

struct TensorEntry {
  std::string name;
  std::string dtype;
  std::vector<int64_t> shape;
  uint64_t offset = 0;
  uint64_t bytes = 0;
};

struct Transaction {
  uint32_t request_id = 0;
  std::string job_id;
  std::string attempt_id;
  uint64_t step = 0;
  uint32_t world_size = 0;
  uint64_t payload_bytes = 0;
  std::string meta_json;
  std::vector<TensorEntry> tensors;
  std::vector<uint8_t> payload;  // the whole checkpoint is staged here until END
  std::unique_ptr<Sha256> hasher = std::make_unique<Sha256>();
};

struct CommitResult {
  std::string path;
  uint64_t bytes = 0;
  std::string sha256;
  uint64_t elapsed_ms = 0;
};

class Store {
 public:
  explicit Store(Config config) : config_(std::move(config)) {}

  bool Begin(const Json& request, uint32_t request_id, Transaction* txn, std::string* error) const;
  bool Append(Transaction* txn, const uint8_t* data, std::size_t size, std::string* error) const;
  bool Commit(Transaction* txn, const std::string& expected_sha256, CommitResult* result,
              std::string* error) const;

  std::string StepDir(const std::string& job_id, uint64_t step) const;

 private:
  bool Compact(Transaction* txn) const;
  std::string IndexJson(const Transaction& txn) const;
  Config config_;
};

bool MakeDirs(const std::string& path, std::string* error);
bool ParseTensorEntries(const Json& array, std::vector<TensorEntry>* out, std::string* error);

}  // namespace ckptd
