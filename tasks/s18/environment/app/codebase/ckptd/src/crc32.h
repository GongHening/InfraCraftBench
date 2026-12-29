// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Table-driven CRCs. Crc32 is the IEEE/zlib polynomial used by the v1 index
// check; Crc32c (Castagnoli) is kept for the planned shard format.
#pragma once

#include <cstddef>
#include <cstdint>

namespace ckptd {

uint32_t Crc32(const void* data, std::size_t size, uint32_t seed = 0);
uint32_t Crc32c(const void* data, std::size_t size, uint32_t seed = 0);

}  // namespace ckptd
