// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#include "crc32.h"

namespace ckptd {
namespace {

struct Table {
  uint32_t entries[256];
  explicit Table(uint32_t polynomial) {
    for (uint32_t i = 0; i < 256; ++i) {
      uint32_t value = i;
      for (int bit = 0; bit < 8; ++bit) value = (value & 1u) ? (value >> 1) ^ polynomial : value >> 1;
      entries[i] = value;
    }
  }
};

uint32_t Run(const Table& table, const void* data, std::size_t size, uint32_t seed) {
  const auto* bytes = static_cast<const uint8_t*>(data);
  uint32_t crc = ~seed;
  for (std::size_t i = 0; i < size; ++i) crc = table.entries[(crc ^ bytes[i]) & 0xffu] ^ (crc >> 8);
  return ~crc;
}

}  // namespace

uint32_t Crc32(const void* data, std::size_t size, uint32_t seed) {
  static const Table table(0xEDB88320u);
  return Run(table, data, size, seed);
}

uint32_t Crc32c(const void* data, std::size_t size, uint32_t seed) {
  static const Table table(0x82F63B78u);
  return Run(table, data, size, seed);
}

}  // namespace ckptd
