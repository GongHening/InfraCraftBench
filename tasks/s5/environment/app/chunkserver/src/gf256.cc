// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// GF(2^8) arithmetic for the erasure-coding prototype. Uses the well-known AES field
// so the tables can be checked against published multiplication examples.
#include "gf256.h"

namespace tw {
namespace gf {
namespace {

constexpr unsigned kPoly = 0x11B;  // x^8 + x^4 + x^3 + x + 1

uint8_t slow_mul(uint8_t a, uint8_t b) {
  unsigned r = 0, x = a;
  while (b) {
    if (b & 1) r ^= x;
    x <<= 1;
    if (x & 0x100) x ^= kPoly;
    b >>= 1;
  }
  return static_cast<uint8_t>(r);
}

struct Tables {
  uint8_t exp[512];
  uint8_t log[256];
  uint8_t mul[256][256];
  Tables() {
    uint8_t x = 1;
    log[0] = 0;
    for (int i = 0; i < 255; ++i) {
      exp[i] = x;
      log[x] = static_cast<uint8_t>(i);
      x = slow_mul(x, 3);  // 0x03 generates the multiplicative group of this field
    }
    for (int i = 255; i < 512; ++i) exp[i] = exp[i - 255];
    for (int a = 0; a < 256; ++a)
      for (int b = 0; b < 256; ++b) mul[a][b] = (a && b) ? exp[log[a] + log[b]] : 0;
  }
};

const Tables& tables() {
  static const Tables instance;
  return instance;
}

}  // namespace

uint8_t mul(uint8_t a, uint8_t b) { return tables().mul[a][b]; }

uint8_t inv(uint8_t a) {
  const Tables& t = tables();
  return a ? t.exp[255 - t.log[a]] : 0;
}

void mul_add(uint8_t c, const uint8_t* src, uint8_t* dst, size_t n) {
  if (c == 0) return;
  const uint8_t* row = tables().mul[c];
  for (size_t i = 0; i < n; ++i) dst[i] ^= row[src[i]];
}

}  // namespace gf
}  // namespace tw
