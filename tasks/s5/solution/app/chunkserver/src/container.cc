// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#include "container.h"

#include <algorithm>

#include "crc32c.h"

namespace tw {

uint32_t block_count_for(uint64_t payload_length) {
  return static_cast<uint32_t>((payload_length + kBlockSize - 1) / kBlockSize);
}

void put_u16(std::string* out, size_t at, uint16_t v) {
  for (int i = 0; i < 2; ++i) (*out)[at + i] = static_cast<char>((v >> (8 * i)) & 0xff);
}
void put_u32(std::string* out, size_t at, uint32_t v) {
  for (int i = 0; i < 4; ++i) (*out)[at + i] = static_cast<char>((v >> (8 * i)) & 0xff);
}
void put_u64(std::string* out, size_t at, uint64_t v) {
  for (int i = 0; i < 8; ++i) (*out)[at + i] = static_cast<char>((v >> (8 * i)) & 0xff);
}
uint16_t get_u16(const char* p) {
  return static_cast<uint16_t>(static_cast<uint8_t>(p[0]) | (static_cast<uint8_t>(p[1]) << 8));
}
uint32_t get_u32(const char* p) {
  uint32_t v = 0;
  for (int i = 3; i >= 0; --i) v = (v << 8) | static_cast<uint8_t>(p[i]);
  return v;
}
uint64_t get_u64(const char* p) {
  uint64_t v = 0;
  for (int i = 7; i >= 0; --i) v = (v << 8) | static_cast<uint8_t>(p[i]);
  return v;
}

std::string encode_header(const Header& h) {
  std::string out(kHeaderSize, '\0');
  out[0] = 'T';
  out[1] = 'D';
  out[2] = 'W';
  out[3] = 'C';
  put_u16(&out, 4, h.version);
  out[6] = static_cast<char>(h.kind);
  out[7] = static_cast<char>(h.codec);
  put_u64(&out, 8, h.object_id);
  put_u32(&out, 16, h.chunk_index);
  put_u32(&out, 20, h.stripe_index);
  put_u32(&out, 24, h.generation);
  out[28] = static_cast<char>(h.frag_index);
  out[29] = static_cast<char>(h.data_count);
  put_u64(&out, 32, h.payload_length);
  put_u64(&out, 40, h.object_size);
  put_u32(&out, 48, h.payload_crc);
  put_u32(&out, 52, h.block_size);
  put_u32(&out, 56, h.block_count);
  put_u64(&out, 60, h.meta_epoch);
  put_u64(&out, 68, h.parity_length);
  if (h.version == 2 && h.kind == kKindReplica) put_u32(&out, 76, h.replica_cycle);
  put_u32(&out, 124, crc32c(out.data(), 124));
  return out;
}

bool decode_header(const char* raw, Header* h, std::string* error) {
  if (raw[0] != 'T' || raw[1] != 'D' || raw[2] != 'W' || raw[3] != 'C') {
    *error = "bad magic";
    return false;
  }
  if (get_u32(raw + 124) != crc32c(raw, 124)) {
    *error = "header checksum mismatch";
    return false;
  }
  h->version = get_u16(raw + 4);
  h->kind = static_cast<uint8_t>(raw[6]);
  h->codec = static_cast<uint8_t>(raw[7]);
  h->object_id = get_u64(raw + 8);
  h->chunk_index = get_u32(raw + 16);
  h->stripe_index = get_u32(raw + 20);
  h->generation = get_u32(raw + 24);
  h->frag_index = static_cast<uint8_t>(raw[28]);
  h->data_count = static_cast<uint8_t>(raw[29]);
  h->payload_length = get_u64(raw + 32);
  h->object_size = get_u64(raw + 40);
  h->payload_crc = get_u32(raw + 48);
  h->block_size = get_u32(raw + 52);
  h->block_count = get_u32(raw + 56);
  h->meta_epoch = get_u64(raw + 60);
  h->parity_length = get_u64(raw + 68);
  h->replica_cycle = h->version == 2 && h->kind == kKindReplica ? get_u32(raw + 76) : 0;
  if (h->block_size != kBlockSize || h->block_count != block_count_for(h->payload_length)) {
    *error = "inconsistent block geometry";
    return false;
  }
  return true;
}

std::vector<uint32_t> block_crcs(const std::string& payload) {
  std::vector<uint32_t> out;
  for (size_t at = 0; at < payload.size(); at += kBlockSize) {
    size_t n = std::min<size_t>(kBlockSize, payload.size() - at);
    out.push_back(crc32c(payload.data() + at, n));
  }
  return out;
}

}  // namespace tw
