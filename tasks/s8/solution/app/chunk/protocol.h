// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// LCP/1: chunk protocol between liblattice, chunk servers and latgc.
//
// Request:  u32 length | u8 op | u64 request id | body
// Response: u32 length | u8 op|0x80 | u64 request id | u8 status | body
//
// WRITE  id[32] u64 offset u8 chain_pos u8 chain_len (u16 len, addr)* u32 n data -> u64 replica_len
// SEAL   id[32] u64 len u32 crc32c u8 chain_pos u8 chain_len (u16 len, addr)*     -> (empty)
// READ   id[32] u64 offset u32 count                                             -> u32 n data
// STAT   id[32]                                         -> u64 len u32 crc u8 sealed u64 mtime_ms
// LIST   u32 limit u8 n after[n]           -> u32 count (id[32] u64 len u8 sealed u64 mtime_ms)* u8 more
// INSPECT id[32] u8 deep                                             -> u64 len u32 crc
// DELETE id[32]                                                                  -> u64 bytes_removed
#pragma once

#include <cstddef>
#include <cstdint>

namespace lattice {
namespace lcp {

constexpr uint8_t kWrite = 0x01;
constexpr uint8_t kSeal = 0x02;
constexpr uint8_t kRead = 0x03;
constexpr uint8_t kStat = 0x04;
constexpr uint8_t kList = 0x05;
constexpr uint8_t kDelete = 0x06;
constexpr uint8_t kInspect = 0x07;

constexpr uint8_t kOk = 0;
constexpr uint8_t kNotFound = 1;
constexpr uint8_t kBadRequest = 2;
constexpr uint8_t kIoError = 3;
constexpr uint8_t kChainError = 4;
constexpr uint8_t kSealed = 5;

constexpr size_t kIdLen = 32;
constexpr uint64_t kChunkSize = 4194304;
constexpr size_t kMaxFrame = (4u << 20) + 4096;

}  // namespace lcp
}  // namespace lattice
