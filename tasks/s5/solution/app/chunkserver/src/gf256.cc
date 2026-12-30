// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Arithmetic in GF(2^8), the field of rs-codec.md section 1.
#include "gf256.h"

namespace tw {
namespace gf {
namespace {

constexpr unsigned kPoly = 0x11D;  // x^8 + x^4 + x^3 + x^2 + 1

struct Tables {
  uint8_t exp[510];
  uint8_t log[256];
  uint8_t mul[256][256];
  Tables() {
    log[0] = 0;
    unsigned x = 1;
    for (int i = 0; i < 255; ++i) {
      exp[i] = exp[i + 255] = static_cast<uint8_t>(x);
      log[x] = static_cast<uint8_t>(i);
      x <<= 1;  // 0x02 generates the multiplicative group of this field
      if (x & 0x100) x ^= kPoly;
    }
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
