// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#pragma once

#include <cstddef>
#include <cstdint>

namespace lattice {

// CRC-32C (Castagnoli), reflected, initial value 0, final xor applied: crc32c(0, "123456789") == 0xE3069283.
uint32_t crc32c(uint32_t crc, const void* data, size_t n);

}  // namespace lattice
