// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// TDWC container header (see task/interfaces/container-format.md).
#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

namespace tw {

constexpr uint32_t kBlockSize = 65536;
constexpr size_t kHeaderSize = 128;
constexpr uint8_t kKindReplica = 1;
constexpr uint8_t kKindFragment = 2;

struct Header {
  uint16_t version = 1;
  uint8_t kind = kKindReplica;
  uint8_t codec = 0;
  uint64_t object_id = 0;
  uint32_t chunk_index = 0;
  uint32_t stripe_index = 0;
  uint32_t generation = 0;
  uint8_t frag_index = 0;
  uint8_t data_count = 0;
  uint64_t payload_length = 0;
  uint64_t object_size = 0;
  uint32_t payload_crc = 0;
  uint32_t block_size = kBlockSize;
  uint32_t block_count = 0;
  uint64_t meta_epoch = 0;
  uint64_t parity_length = 0;
  uint32_t replica_cycle = 0;
};

uint32_t block_count_for(uint64_t payload_length);

// Serializes the 128-byte header including its trailing header CRC.
std::string encode_header(const Header& h);
bool decode_header(const char* raw, Header* h, std::string* error);

// Block CRC table entries for a payload.
std::vector<uint32_t> block_crcs(const std::string& payload);

void put_u16(std::string* out, size_t at, uint16_t v);
void put_u32(std::string* out, size_t at, uint32_t v);
void put_u64(std::string* out, size_t at, uint64_t v);
uint16_t get_u16(const char* p);
uint32_t get_u32(const char* p);
uint64_t get_u64(const char* p);

}  // namespace tw
