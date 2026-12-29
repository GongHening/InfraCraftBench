// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#pragma once

#include <cstddef>
#include <cstdint>

namespace tw {
namespace gf {

uint8_t mul(uint8_t a, uint8_t b);
uint8_t inv(uint8_t a);
// dst[i] ^= c * src[i] for i < n.
void mul_add(uint8_t c, const uint8_t* src, uint8_t* dst, size_t n);

namespace rs_field {
uint8_t mul(uint8_t a, uint8_t b);
uint8_t inv(uint8_t a);
void mul_add(uint8_t c, const uint8_t* src, uint8_t* dst, size_t n);
}  // namespace rs_field

}  // namespace gf
}  // namespace tw
