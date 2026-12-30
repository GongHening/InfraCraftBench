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
#include <fstream>
#include <stdexcept>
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

bool sync_dir(const fs::path& path) {
  int dir = ::open(path.c_str(), O_RDONLY | O_DIRECTORY);
  if (dir < 0) return false;
  bool ok = ::fsync(dir) == 0;
  if (::close(dir) < 0) ok = false;
  return ok;
}

bool save_node_file(const fs::path& path, const std::string& body) {
  std::string tmp = path.string() + ".tmp-XXXXXX";
  int fd = ::mkstemp(tmp.data());
  if (fd < 0) return false;
  bool ok = write_all(fd, body.data(), body.size()) && ::fsync(fd) == 0;
  if (::close(fd) < 0) ok = false;
  if (!ok || ::rename(tmp.c_str(), path.c_str()) != 0) {
    ::unlink(tmp.c_str());
    return false;
  }
  return sync_dir(path.parent_path());
}
}  // namespace

Store::Store(const std::string& data_dir) : root_(data_dir + "/tdc") {
  fs::create_directories(root_);
  if (!sync_dir(data_dir)) throw std::system_error(errno, std::generic_category(), data_dir);
  // A crash leaves the files behind that were not published yet.
  std::vector<fs::path> unpublished;
  for (const auto& entry : fs::recursive_directory_iterator(root_))
    if (entry.path().filename().string().find(".tdc.tmp-") != std::string::npos) unpublished.push_back(entry.path());
  std::error_code ignored;
  for (const auto& path : unpublished) fs::remove(path, ignored);
}

std::string Store::replica_path(uint64_t object_id, uint32_t index) const {
  return root_ + "/" + shard(object_id) + "/r-" + hex16(object_id) + "-" + std::to_string(index) + ".tdc";
}

std::string Store::fragment_path(uint64_t object_id, uint32_t stripe, uint32_t position, uint32_t generation) const {
  return root_ + "/" + shard(object_id) + "/f-" + hex16(object_id) + "-" + std::to_string(stripe) + "-" +
         std::to_string(generation) + "-" + std::to_string(position) + ".tdc";
}

bool Store::prepare_shard(const std::string& path, bool durable, std::string* error) {
  std::error_code ec;
  const bool created = fs::create_directories(path, ec);
  if (ec) {
    *error = ec.message();
    return false;
  }
  if (!durable) return true;
  struct stat attributes;
  if (::stat(path.c_str(), &attributes) != 0) {
    *error = std::strerror(errno);
    return false;
  }
  const auto identity = std::make_pair(static_cast<uint64_t>(attributes.st_dev),
                                       static_cast<uint64_t>(attributes.st_ino));
  if (!created) {
    std::lock_guard<std::mutex> lock(shards_mu_);
    auto cached = durable_shards_.find(path);
    if (cached != durable_shards_.end() && cached->second == identity) return true;
  }
  // An existing directory may have been created by an unsynced concurrent
  // writer. Cache its identity only after an actual successful parent fsync.
  if (!sync_dir(root_)) {
    *error = std::strerror(errno);
    return false;
  }
  std::lock_guard<std::mutex> lock(shards_mu_);
  durable_shards_[path] = identity;
  return true;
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
  const auto dir = fs::path(path).parent_path();
  if (!prepare_shard(dir.string(), durable, error)) return false;
  std::string tmp = path + ".tmp-XXXXXX";
  int fd = ::mkstemp(tmp.data());
  if (fd < 0) {
    *error = std::string("open: ") + std::strerror(errno);
    return false;
  }
  bool ok = write_all(fd, head.data(), head.size()) && write_all(fd, table.data(), table.size()) &&
            write_all(fd, payload.data(), payload.size());
  if (ok && durable) ok = ::fsync(fd) == 0;
  if (::close(fd) < 0) ok = false;
  if (!ok || ::rename(tmp.c_str(), path.c_str()) != 0) {
    *error = std::string("write: ") + std::strerror(errno);
    ::unlink(tmp.c_str());
    return false;
  }
  if (durable && !sync_dir(dir)) {
    *error = std::string("sync published directory: ") + std::strerror(errno);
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
  r.header = h;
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

uint64_t Store::load_epoch() const {
  auto path = fs::path(root_).parent_path() / "max-epoch";
  if (!fs::exists(path)) return 0;
  std::ifstream in(path);
  uint64_t epoch;
  if (!(in >> epoch)) throw std::runtime_error("invalid persisted metadata epoch");
  return epoch;
}

bool Store::save_epoch(uint64_t epoch) const {
  return save_node_file(fs::path(root_).parent_path() / "max-epoch", std::to_string(epoch));
}

std::map<std::string, uint64_t> Store::load_background_bytes() const {
  std::ifstream in(fs::path(root_).parent_path() / "background-bytes");
  std::map<std::string, uint64_t> bytes;
  std::string label;
  uint64_t value;
  while (in >> label) {
    if (!(in >> value)) return {};
    bytes[label] = value;
  }
  return bytes;
}

bool Store::save_background_bytes(const std::map<std::string, uint64_t>& bytes) const {
  std::string body;
  for (const auto& [label, value] : bytes) body += label + " " + std::to_string(value) + "\n";
  return save_node_file(fs::path(root_).parent_path() / "background-bytes", body);
}

bool Store::exists(const std::string& path) const {
  struct stat st;
  return ::stat(path.c_str(), &st) == 0;
}

bool Store::remove(const std::string& path) {
  if (::unlink(path.c_str()) == 0) return sync_dir(fs::path(path).parent_path());
  return errno == ENOENT;
}

std::vector<std::string> Store::containers(bool* complete) const {
  std::vector<std::string> out;
  std::error_code ec;
  for (auto it = fs::recursive_directory_iterator(root_, ec); !ec && it != fs::recursive_directory_iterator();
       it.increment(ec)) {
    if (it->is_regular_file(ec) && it->path().extension() == ".tdc") out.push_back(it->path().string());
    if (ec) break;
  }
  if (complete) *complete = !ec;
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
  const uint64_t overhead = kHeaderSize + 4ull * header->block_count;
  const auto size = static_cast<uint64_t>(st.st_size);
  if (size < overhead || header->payload_length != size - overhead) {
    ::close(fd);
    *error = "size mismatch";
    return 1;
  }
  std::string rest(size - kHeaderSize, '\0');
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

bool Store::quarantine_bytes(uint64_t* total) const {
  *total = 0;
  const auto directory = fs::path(root_).parent_path() / "quarantine";
  std::error_code ec;
  if (!fs::exists(directory, ec)) return !ec;
  auto it = fs::recursive_directory_iterator(directory, ec);
  for (; !ec && it != fs::recursive_directory_iterator(); it.increment(ec)) {
    if (it->is_regular_file(ec) && !ec) {
      auto size = it->file_size(ec);
      if (!ec) *total += size;
    }
    if (ec) break;
  }
  return !ec;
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
