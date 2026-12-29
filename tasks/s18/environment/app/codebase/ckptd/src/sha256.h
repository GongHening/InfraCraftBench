// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// FIPS 180-4 SHA-256, streaming.
#pragma once

#include <cstddef>
#include <cstdint>
#include <string>

namespace ckptd {

class Sha256 {
 public:
  Sha256();
  void Update(const void* data, std::size_t size);
  void Final(uint8_t digest[32]);
  std::string HexDigest();

 private:
  void Block(const uint8_t* block);
  uint32_t state_[8];
  uint8_t buffer_[64];
  std::size_t buffered_ = 0;
  uint64_t total_bytes_ = 0;
  bool finished_ = false;
};

std::string HexEncode(const uint8_t* data, std::size_t size);

}  // namespace ckptd
