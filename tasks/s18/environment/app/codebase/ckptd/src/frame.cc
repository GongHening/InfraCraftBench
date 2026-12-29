// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#include "frame.h"

#include <cerrno>
#include <cstring>
#include <unistd.h>

namespace ckptd {
namespace {

void PutU16(uint8_t* out, uint16_t value) {
  out[0] = static_cast<uint8_t>(value);
  out[1] = static_cast<uint8_t>(value >> 8);
}

void PutU32(uint8_t* out, uint32_t value) {
  for (int i = 0; i < 4; ++i) out[i] = static_cast<uint8_t>(value >> (8 * i));
}

uint16_t GetU16(const uint8_t* in) {
  return static_cast<uint16_t>(in[0] | (static_cast<uint16_t>(in[1]) << 8));
}

uint32_t GetU32(const uint8_t* in) {
  uint32_t value = 0;
  for (int i = 3; i >= 0; --i) value = (value << 8) | in[i];
  return value;
}

}  // namespace

void EncodeHeader(const FrameHeader& header, uint8_t out[kFrameHeaderBytes]) {
  PutU32(out, header.magic);
  out[4] = header.type;
  out[5] = header.flags;
  PutU16(out + 6, header.reserved);
  PutU32(out + 8, header.request_id);
  PutU32(out + 12, header.length);
}

bool DecodeHeader(const uint8_t in[kFrameHeaderBytes], FrameHeader* header) {
  header->magic = GetU32(in);
  header->type = in[4];
  header->flags = in[5];
  header->reserved = GetU16(in + 6);
  header->request_id = GetU32(in + 8);
  header->length = GetU32(in + 12);
  return header->magic == kFrameMagic;
}

bool ReadExact(int fd, void* buffer, std::size_t count) {
  auto* cursor = static_cast<uint8_t*>(buffer);
  while (count > 0) {
    ssize_t got = ::read(fd, cursor, count);
    if (got < 0 && errno == EINTR) continue;
    if (got <= 0) return false;
    cursor += got;
    count -= static_cast<std::size_t>(got);
  }
  return true;
}

bool WriteAll(int fd, const void* buffer, std::size_t count) {
  const auto* cursor = static_cast<const uint8_t*>(buffer);
  while (count > 0) {
    ssize_t put = ::write(fd, cursor, count);
    if (put < 0 && errno == EINTR) continue;
    if (put <= 0) return false;
    cursor += put;
    count -= static_cast<std::size_t>(put);
  }
  return true;
}

bool SendFrame(int fd, uint8_t type, uint32_t request_id, const std::string& payload) {
  FrameHeader header;
  header.type = type;
  header.request_id = request_id;
  header.length = static_cast<uint32_t>(payload.size());
  uint8_t raw[kFrameHeaderBytes];
  EncodeHeader(header, raw);
  return WriteAll(fd, raw, sizeof(raw)) && WriteAll(fd, payload.data(), payload.size());
}

}  // namespace ckptd
