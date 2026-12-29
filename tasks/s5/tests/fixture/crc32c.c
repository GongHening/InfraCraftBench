#include <stddef.h>
#include <stdint.h>

#if defined(__x86_64__)
#include <nmmintrin.h>
#include <string.h>

__attribute__((target("sse4.2")))
static uint32_t hardware(const unsigned char *data, size_t length, uint32_t crc) {
    while (length >= sizeof(uint64_t)) {
        uint64_t value;
        memcpy(&value, data, sizeof(value));
        crc = (uint32_t)_mm_crc32_u64(crc, value);
        data += sizeof(value);
        length -= sizeof(value);
    }
    while (length--) {
        crc = _mm_crc32_u8(crc, *data++);
    }
    return crc;
}
#endif

uint32_t crc32c(const unsigned char *data, size_t length, uint32_t previous) {
    uint32_t crc = previous ^ UINT32_MAX;
#if defined(__x86_64__)
    if (__builtin_cpu_supports("sse4.2")) {
        return hardware(data, length, crc) ^ UINT32_MAX;
    }
#endif
    while (length--) {
        crc ^= *data++;
        for (int bit = 0; bit < 8; ++bit) {
            crc = (crc >> 1) ^ ((crc & 1) ? 0x82f63b78u : 0u);
        }
    }
    return crc ^ UINT32_MAX;
}
