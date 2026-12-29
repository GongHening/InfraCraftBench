// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#include "crc32c.h"

#include <array>
#include <cstring>

#if defined(__x86_64__)
#include <nmmintrin.h>
#endif

namespace lattice {
namespace {

std::array<uint32_t, 256> make_table() {
    std::array<uint32_t, 256> table{};
    for (uint32_t i = 0; i < 256; ++i) {
        uint32_t c = i;
        for (int k = 0; k < 8; ++k) c = (c & 1) ? (c >> 1) ^ 0x82F63B78u : (c >> 1);
        table[i] = c;
    }
    return table;
}

const std::array<uint32_t, 256>& table() {
    static const std::array<uint32_t, 256> t = make_table();
    return t;
}

#if defined(__x86_64__)
__attribute__((target("sse4.2")))
uint32_t crc32c_hardware(uint32_t crc, const uint8_t* data, size_t size) {
    uint64_t state = ~crc;
    while (size >= sizeof(uint64_t)) {
        uint64_t value;
        std::memcpy(&value, data, sizeof value);
        state = _mm_crc32_u64(state, value);
        data += sizeof value;
        size -= sizeof value;
    }
    while (size-- > 0) state = _mm_crc32_u8(static_cast<uint32_t>(state), *data++);
    return ~static_cast<uint32_t>(state);
}
#endif

}  // namespace

uint32_t crc32c(uint32_t crc, const void* data, size_t n) {
    const auto* p = static_cast<const uint8_t*>(data);
#if defined(__x86_64__)
    if (__builtin_cpu_supports("sse4.2")) return crc32c_hardware(crc, p, n);
#endif
    const auto& t = table();
    uint32_t c = ~crc;
    for (size_t i = 0; i < n; ++i) c = t[(c ^ p[i]) & 0xff] ^ (c >> 8);
    return ~c;
}

}  // namespace lattice
