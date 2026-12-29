// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#include "store.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <system_error>

#include "crc32c.h"

namespace fs = std::filesystem;

namespace tw {
namespace {

bool write_all(int fd, const char* data, size_t len) {
  while (len > 0) {
    ssize_t n = ::write(fd, data, len);
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0) return false;
    data += n;
    len -= static_cast<size_t>(n);
  }
  return true;
}

bool pread_all(int fd, char* data, size_t len, uint64_t offset) {
  while (len > 0) {
    ssize_t n = ::pread(fd, data, len, static_cast<off_t>(offset));
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0) return false;
    data += n;
    len -= static_cast<size_t>(n);
    offset += static_cast<uint64_t>(n);
  }
  return true;
}

std::string shard(uint64_t object_id) {
  char buf[8];
  std::snprintf(buf, sizeof buf, "%02x", static_cast<unsigned>(object_id & 0xff));
  return buf;
}

std::string hex16(uint64_t v) {
  char buf[24];
  std::snprintf(buf, sizeof buf, "%016llx", static_cast<unsigned long long>(v));
  return buf;
}

}  // namespace

Store::Store(const std::string& data_dir) : root_(data_dir + "/tdc") {
  std::error_code ec;
  fs::create_directories(root_, ec);
}

std::string Store::replica_path(uint64_t object_id, uint32_t index) const {
  return root_ + "/" + shard(object_id) + "/r-" + hex16(object_id) + "-" + std::to_string(index) + ".tdc";
}

std::string Store::fragment_path(uint64_t object_id, uint32_t stripe, uint32_t position) const {
  return root_ + "/" + shard(object_id) + "/f-" + hex16(object_id) + "-" + std::to_string(stripe) + "-" +
         std::to_string(position) + ".tdc";
}

bool Store::write(const std::string& path, Header header, const std::string& payload, bool durable,
                  std::string* error) {
  header.payload_length = payload.size();
  header.payload_crc = crc32c(payload);
  header.block_size = kBlockSize;
  header.block_count = block_count_for(payload.size());
  std::string head = encode_header(header);
  std::vector<uint32_t> crcs = block_crcs(payload);
  std::string table(crcs.size() * 4, '\0');
  for (size_t i = 0; i < crcs.size(); ++i) put_u32(&table, i * 4, crcs[i]);
  std::error_code ec;
  fs::create_directories(fs::path(path).parent_path(), ec);
  std::string tmp = path + ".tmp";
  int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
  if (fd < 0) {
    *error = std::string("open: ") + std::strerror(errno);
    return false;
  }
  bool ok = write_all(fd, head.data(), head.size()) && write_all(fd, table.data(), table.size()) &&
            write_all(fd, payload.data(), payload.size());
  if (ok && durable) ok = ::fsync(fd) == 0;
  ::close(fd);
  if (!ok || ::rename(tmp.c_str(), path.c_str()) != 0) {
    *error = std::string("write: ") + std::strerror(errno);
    ::unlink(tmp.c_str());
    return false;
  }
  return true;
}

ReadResult Store::read(const std::string& path, uint64_t offset, uint64_t length, bool whole) const {
  ReadResult r;
  int fd = ::open(path.c_str(), O_RDONLY);
  if (fd < 0) {
    r.status = errno == ENOENT ? 404 : 500;
    r.error = std::strerror(errno);
    return r;
  }
  char raw[kHeaderSize];
  Header h;
  if (!pread_all(fd, raw, kHeaderSize, 0) || !decode_header(raw, &h, &r.error)) {
    ::close(fd);
    r.status = 500;
    if (r.error.empty()) r.error = "short header";
    return r;
  }
  r.payload_length = h.payload_length;
  if (whole) {
    offset = 0;
    length = h.payload_length;
  }
  if (offset > h.payload_length) {
    ::close(fd);
    r.status = 416;
    return r;
  }
  uint64_t end = std::min<uint64_t>(h.payload_length, offset + std::min<uint64_t>(length, h.payload_length));
  if (end <= offset) {
    ::close(fd);
    return r;
  }
  uint64_t first = offset / kBlockSize;
  uint64_t last = (end - 1) / kBlockSize;
  std::string table((last - first + 1) * 4, '\0');
  uint64_t span_start = first * kBlockSize;
  uint64_t span_end = std::min<uint64_t>(h.payload_length, (last + 1) * kBlockSize);
  std::string span(span_end - span_start, '\0');
  uint64_t data_offset = kHeaderSize + 4ull * h.block_count;
  bool ok = pread_all(fd, &table[0], table.size(), kHeaderSize + 4 * first) &&
            pread_all(fd, &span[0], span.size(), data_offset + span_start);
  ::close(fd);
  if (!ok) {
    r.status = 500;
    r.error = "short read";
    return r;
  }
  for (uint64_t b = first; b <= last; ++b) {
    uint64_t at = (b - first) * kBlockSize;
    uint64_t n = std::min<uint64_t>(kBlockSize, span.size() - at);
    if (crc32c(span.data() + at, n) != get_u32(table.data() + 4 * (b - first))) {
      r.status = 500;
      r.error = "block checksum mismatch";
      return r;
    }
  }
  r.data = span.substr(offset - span_start, end - offset);
  return r;
}

bool Store::exists(const std::string& path) const {
  struct stat st;
  return ::stat(path.c_str(), &st) == 0;
}

bool Store::remove(const std::string& path) {
  return ::unlink(path.c_str()) == 0 || errno == ENOENT;
}

std::vector<std::string> Store::containers() const {
  std::vector<std::string> out;
  std::error_code ec;
  if (!fs::exists(root_, ec)) return out;
  for (auto it = fs::recursive_directory_iterator(root_, ec); !ec && it != fs::recursive_directory_iterator();
       it.increment(ec)) {
    if (it->is_regular_file(ec) && it->path().extension() == ".tdc") out.push_back(it->path().string());
  }
  std::sort(out.begin(), out.end());
  return out;
}

int Store::verify(const std::string& path, Header* header, std::string* error) const {
  int fd = ::open(path.c_str(), O_RDONLY);
  if (fd < 0) {
    *error = std::strerror(errno);
    return 2;
  }
  struct stat st;
  char raw[kHeaderSize];
  if (::fstat(fd, &st) != 0 || !pread_all(fd, raw, kHeaderSize, 0)) {
    ::close(fd);
    *error = "short header";
    return 1;
  }
  if (!decode_header(raw, header, error)) {
    ::close(fd);
    return 1;
  }
  uint64_t expected = kHeaderSize + 4ull * header->block_count + header->payload_length;
  if (static_cast<uint64_t>(st.st_size) != expected) {
    ::close(fd);
    *error = "size mismatch";
    return 1;
  }
  std::string rest(expected - kHeaderSize, '\0');
  bool ok = rest.empty() || pread_all(fd, &rest[0], rest.size(), kHeaderSize);
  ::close(fd);
  if (!ok) {
    *error = "short read";
    return 2;
  }
  const char* table = rest.data();
  const char* payload = rest.data() + 4ull * header->block_count;
  for (uint32_t b = 0; b < header->block_count; ++b) {
    uint64_t at = static_cast<uint64_t>(b) * kBlockSize;
    uint64_t n = std::min<uint64_t>(kBlockSize, header->payload_length - at);
    if (crc32c(payload + at, n) != get_u32(table + 4 * b)) {
      *error = "block checksum mismatch";
      return 1;
    }
  }
  if (crc32c(payload, header->payload_length) != header->payload_crc) {
    *error = "payload checksum mismatch";
    return 1;
  }
  return 0;
}

uint64_t Store::used_bytes() const {
  uint64_t total = 0;
  std::error_code ec;
  for (const std::string& path : containers()) {
    auto size = fs::file_size(path, ec);
    if (!ec) total += size;
  }
  return total;
}

}  // namespace tw
