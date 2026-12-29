// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// OSPW framing shared by ckptd and its Python client (osprey/ckptd_client.py).
#pragma once

#include <cstddef>
#include <cstdint>
#include <string>

namespace ckptd {

constexpr uint32_t kFrameMagic = 0x5753504Fu;  // bytes 'O' 'P' 'S' 'W' on the wire
constexpr std::size_t kFrameHeaderBytes = 16;
constexpr uint32_t kMaxControlPayload = 64u << 20;
constexpr uint32_t kMaxDataPayload = 64u << 20;

enum FrameType : uint8_t {
  kBegin = 1,
  kData = 2,
  kEnd = 3,
  kPing = 4,
  kStats = 5,
  kAbort = 6,
  kAck = 0x81,
  kError = 0x82,
  kPong = 0x84,
};

struct FrameHeader {
  uint32_t magic = kFrameMagic;
  uint8_t type = 0;
  uint8_t flags = 0;
  uint16_t reserved = 0;
  uint32_t request_id = 0;
  uint32_t length = 0;
};

void EncodeHeader(const FrameHeader& header, uint8_t out[kFrameHeaderBytes]);
bool DecodeHeader(const uint8_t in[kFrameHeaderBytes], FrameHeader* header);
bool ReadExact(int fd, void* buffer, std::size_t count);
bool WriteAll(int fd, const void* buffer, std::size_t count);
bool SendFrame(int fd, uint8_t type, uint32_t request_id, const std::string& payload);

}  // namespace ckptd
