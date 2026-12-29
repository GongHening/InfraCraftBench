// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Read side of the stage progress beacon (writer: trainer/heron/beacon.py).
#pragma once

#include <cstddef>
#include <cstdint>
#include <string>

namespace heron {

// Beacon record as laid out in the 64-byte shared-memory file.
#pragma pack(push, 1)
struct BeaconRecord {
  char magic[4];
  uint16_t version;
  uint16_t stage;
  uint32_t pid;
  uint64_t step;
  uint64_t heartbeat_ns;
  uint64_t progress_ns;
};

#pragma pack(pop)
static_assert(sizeof(BeaconRecord) == 36);

constexpr std::size_t kBeaconFileSize = 64;
constexpr uint16_t kBeaconVersion = 1;

struct BeaconSample {
  bool present = false;
  uint16_t stage = 0;
  uint32_t pid = 0;
  uint64_t step = 0;
  uint64_t heartbeat_ns = 0;
  uint64_t progress_ns = 0;
};

class BeaconReader {
 public:
  explicit BeaconReader(std::string path);
  ~BeaconReader();
  BeaconReader(const BeaconReader&) = delete;
  BeaconReader& operator=(const BeaconReader&) = delete;

  // Returns the current record, or a sample with present == false while the
  // file is missing or does not hold a valid record.
  BeaconSample Read();

 private:
  bool Map();
  void Unmap();

  std::string path_;
  int fd_ = -1;
  void* map_ = nullptr;
};

void EncodeBeacon(const BeaconRecord& record, unsigned char* out, std::size_t size);
bool DecodeBeacon(const unsigned char* data, std::size_t size, BeaconSample* sample);

}  // namespace heron
