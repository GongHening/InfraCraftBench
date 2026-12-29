// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// float32 <-> bfloat16 helpers for optional moment compaction.
#pragma once

#include <cstdint>
#include <cstring>

namespace ckptd {

// Round-to-nearest-even; NaNs stay quiet NaNs.
inline uint16_t FloatToBf16(float value) {
  uint32_t bits = 0;
  std::memcpy(&bits, &value, sizeof(bits));
  if ((bits & 0x7f800000u) == 0x7f800000u && (bits & 0x007fffffu) != 0u) {
    return static_cast<uint16_t>((bits >> 16) | 0x0040u);
  }
  uint32_t rounding = 0x7fffu + ((bits >> 16) & 1u);
  return static_cast<uint16_t>((bits + rounding) >> 16);
}

inline float Bf16ToFloat(uint16_t value) {
  uint32_t bits = static_cast<uint32_t>(value) << 16;
  float out = 0.0f;
  std::memcpy(&out, &bits, sizeof(out));
  return out;
}

}  // namespace ckptd
