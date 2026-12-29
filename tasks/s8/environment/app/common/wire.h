// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Big-endian field helpers shared by chunkd and liblattice.
#pragma once

#include <cstddef>
#include <cstdint>
#include <string>

namespace lattice {

inline void put_u8(std::string& b, uint8_t v) { b.push_back(static_cast<char>(v)); }

inline void put_u16(std::string& b, uint16_t v) {
    b.push_back(static_cast<char>((v >> 8) & 0xff));
    b.push_back(static_cast<char>(v & 0xff));
}

inline void put_u32(std::string& b, uint32_t v) {
    for (int shift = 24; shift >= 0; shift -= 8) b.push_back(static_cast<char>((v >> shift) & 0xff));
}

inline void put_u64(std::string& b, uint64_t v) {
    for (int shift = 56; shift >= 0; shift -= 8) b.push_back(static_cast<char>((v >> shift) & 0xff));
}

inline void put_bytes32(std::string& b, const std::string& v) {
    put_u32(b, static_cast<uint32_t>(v.size()));
    b.append(v);
}

inline void put_str16(std::string& b, const std::string& v) {
    put_u16(b, static_cast<uint16_t>(v.size()));
    b.append(v);
}

// Bounds-checked decoder over a borrowed buffer.
class Reader {
public:
    Reader(const char* data, size_t size)
        : p_(reinterpret_cast<const uint8_t*>(data)), end_(reinterpret_cast<const uint8_t*>(data) + size) {}
    explicit Reader(const std::string& s) : Reader(s.data(), s.size()) {}

    bool u8(uint8_t& v) {
        if (end_ - p_ < 1) return false;
        v = *p_++;
        return true;
    }
    bool u16(uint16_t& v) {
        if (end_ - p_ < 2) return false;
        v = static_cast<uint16_t>((p_[0] << 8) | p_[1]);
        p_ += 2;
        return true;
    }
    bool u32(uint32_t& v) {
        if (end_ - p_ < 4) return false;
        v = (uint32_t(p_[0]) << 24) | (uint32_t(p_[1]) << 16) | (uint32_t(p_[2]) << 8) | uint32_t(p_[3]);
        p_ += 4;
        return true;
    }
    bool u64(uint64_t& v) {
        if (end_ - p_ < 8) return false;
        v = 0;
        for (int i = 0; i < 8; ++i) v = (v << 8) | p_[i];
        p_ += 8;
        return true;
    }
    bool raw(size_t n, std::string& out) {
        if (static_cast<size_t>(end_ - p_) < n) return false;
        out.assign(reinterpret_cast<const char*>(p_), n);
        p_ += n;
        return true;
    }
    bool bytes32(std::string& out) {
        uint32_t n = 0;
        return u32(n) && raw(n, out);
    }
    bool str16(std::string& out) {
        uint16_t n = 0;
        return u16(n) && raw(n, out);
    }
    size_t remaining() const { return static_cast<size_t>(end_ - p_); }

private:
    const uint8_t* p_;
    const uint8_t* end_;
};

}  // namespace lattice
