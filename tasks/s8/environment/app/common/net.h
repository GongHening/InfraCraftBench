// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Blocking socket helpers with absolute monotonic deadlines (milliseconds).
#pragma once

#include <cstddef>
#include <cstdint>
#include <string>

namespace lattice {

int64_t now_ms();
bool split_hostport(const std::string& hostport, std::string& host, std::string& port);
// Returns a connected fd or -errno.
int dial(const std::string& hostport, int64_t deadline_ms);
// Returns a listening fd or -errno.
int listen_on(const std::string& hostport);
bool write_all(int fd, const void* data, size_t n, int64_t deadline_ms);
bool read_all(int fd, void* data, size_t n, int64_t deadline_ms);
// Frames are a big-endian u32 length followed by the payload.
bool send_frame(int fd, const std::string& payload, int64_t deadline_ms);
bool recv_frame(int fd, std::string& payload, size_t max_size, int64_t deadline_ms);

}  // namespace lattice
