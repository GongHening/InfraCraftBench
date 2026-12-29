// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#pragma once

#include <cstddef>
#include <cstdint>
#include <string>

namespace tw {

// CRC32C (Castagnoli), reflected 0x82F63B78. Passing a previous result continues it.
uint32_t crc32c(const void* data, size_t len, uint32_t crc = 0);
inline uint32_t crc32c(const std::string& s) { return crc32c(s.data(), s.size()); }

// Eight lowercase hex digits.
std::string crc_hex(uint32_t value);
bool parse_crc_hex(const std::string& text, uint32_t* out);

}  // namespace tw
