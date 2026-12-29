// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#include "store.h"

#include <cerrno>
#include <chrono>
#include <cstring>
#include <fcntl.h>
#include <fstream>
#include <sys/stat.h>
#include <unistd.h>

#include "bf16.h"
#include "crc32.h"
#include "frame.h"

namespace ckptd {
namespace {

uint64_t NowUnixMs() {
  return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
                                   std::chrono::system_clock::now().time_since_epoch())
                                   .count());
}

bool EndsWith(const std::string& value, const std::string& suffix) {
  return value.size() >= suffix.size() && value.compare(value.size() - suffix.size(), suffix.size(), suffix) == 0;
}

uint64_t ElementCount(const std::vector<int64_t>& shape) {
  uint64_t count = 1;
  for (int64_t size : shape) count *= static_cast<uint64_t>(size);
  return count;
}

}  // namespace

bool MakeDirs(const std::string& path, std::string* error) {
  std::string partial;
  for (std::size_t i = 0; i <= path.size(); ++i) {
    if (i == path.size() || path[i] == '/') {
      if (!partial.empty() && ::mkdir(partial.c_str(), 0755) != 0 && errno != EEXIST) {
        *error = "mkdir " + partial + ": " + std::strerror(errno);
        return false;
      }
    }
    if (i < path.size()) partial.push_back(path[i]);
  }
  return true;
}

bool ParseTensorEntries(const Json& array, std::vector<TensorEntry>* out, std::string* error) {
  if (array.kind != Json::Kind::kArray) {
    *error = "tensors must be an array";
    return false;
  }
  for (const Json& item : array.items) {
    TensorEntry entry;
    int64_t offset = 0, bytes = 0;
    const Json* shape = item.Find("shape");
    if (!item.GetString("name", &entry.name) || !item.GetString("dtype", &entry.dtype) ||
        !item.GetInt("offset", &offset) || !item.GetInt("bytes", &bytes) || shape == nullptr ||
        shape->kind != Json::Kind::kArray || offset < 0 || bytes < 0) {
      *error = "malformed tensor entry";
      return false;
    }
    for (const Json& size : shape->items) {
      if (size.kind != Json::Kind::kNumber || !size.is_integer || size.integer < 0) {
        *error = "malformed tensor shape for " + entry.name;
        return false;
      }
      entry.shape.push_back(size.integer);
    }
    entry.offset = static_cast<uint64_t>(offset);
    entry.bytes = static_cast<uint64_t>(bytes);
    out->push_back(std::move(entry));
  }
  return true;
}

std::string Store::StepDir(const std::string& job_id, uint64_t step) const {
  return config_.root + "/" + job_id + "/step-" + std::to_string(step);
}

bool Store::Begin(const Json& request, uint32_t request_id, Transaction* txn, std::string* error) const {
  int64_t step = 0, world = 0, payload = 0;
  if (!request.GetString("job_id", &txn->job_id) || !request.GetString("attempt_id", &txn->attempt_id) ||
      !request.GetInt("step", &step) || !request.GetInt("world_size", &world) ||
      !request.GetInt("payload_bytes", &payload) || !request.GetString("meta", &txn->meta_json)) {
    *error = "BEGIN requires job_id, attempt_id, step, world_size, payload_bytes and meta";
    return false;
  }
  if (txn->job_id.empty() || step < 0 || world <= 0 || payload < 0) {
    *error = "BEGIN fields out of range";
    return false;
  }
  if (static_cast<uint64_t>(payload) > config_.max_payload_bytes) {
    *error = "payload exceeds max_payload_bytes";
    return false;
  }
  const Json* tensors = request.Find("tensors");
  if (tensors == nullptr || !ParseTensorEntries(*tensors, &txn->tensors, error)) {
    if (error->empty()) *error = "BEGIN requires tensors";
    return false;
  }
  txn->request_id = request_id;
  txn->step = static_cast<uint64_t>(step);
  txn->world_size = static_cast<uint32_t>(world);
  txn->payload_bytes = static_cast<uint64_t>(payload);
  txn->payload.reserve(txn->payload_bytes);
  return true;
}

bool Store::Append(Transaction* txn, const uint8_t* data, std::size_t size, std::string* error) const {
  if (txn->payload.size() + size > txn->payload_bytes) {
    *error = "DATA beyond announced payload_bytes";
    return false;
  }
  txn->payload.insert(txn->payload.end(), data, data + size);
  txn->hasher->Update(data, size);
  return true;
}

bool Store::Compact(Transaction* txn) const {
  // exp_avg_sq tolerates bfloat16 well and is a quarter of the checkpoint.
  std::vector<uint8_t> packed;
  packed.reserve(txn->payload.size());
  bool changed = false;
  for (TensorEntry& entry : txn->tensors) {
    const uint8_t* source = txn->payload.data() + entry.offset;
    uint64_t new_offset = packed.size();
    if (entry.dtype == "float32" && EndsWith(entry.name, "/exp_avg_sq")) {
      uint64_t count = ElementCount(entry.shape);
      for (uint64_t i = 0; i < count; ++i) {
        float value = 0.0f;
        std::memcpy(&value, source + 4 * i, 4);
        uint16_t half = FloatToBf16(value);
        packed.push_back(static_cast<uint8_t>(half));
        packed.push_back(static_cast<uint8_t>(half >> 8));
      }
      entry.dtype = "bfloat16";
      entry.bytes = 2 * count;
      changed = true;
    } else {
      packed.insert(packed.end(), source, source + entry.bytes);
    }
    entry.offset = new_offset;
  }
  if (changed) {
    txn->payload.swap(packed);
    txn->payload_bytes = txn->payload.size();
  }
  return changed;
}

std::string Store::IndexJson(const Transaction& txn) const {
  std::string out = "{\"tensors\":[";
  for (std::size_t i = 0; i < txn.tensors.size(); ++i) {
    const TensorEntry& entry = txn.tensors[i];
    if (i) out += ",";
    out += "{\"name\":" + QuoteJson(entry.name) + ",\"dtype\":" + QuoteJson(entry.dtype) + ",\"shape\":[";
    for (std::size_t d = 0; d < entry.shape.size(); ++d) {
      if (d) out += ",";
      out += std::to_string(entry.shape[d]);
    }
    out += "],\"offset\":" + std::to_string(entry.offset) + ",\"bytes\":" + std::to_string(entry.bytes) + "}";
  }
  out += "],\"meta\":" + txn.meta_json + "}";
  return out;
}

bool Store::Commit(Transaction* txn, const std::string& expected_sha256, CommitResult* result,
                   std::string* error) const {
  auto started = std::chrono::steady_clock::now();
  if (txn->payload.size() != txn->payload_bytes) {
    *error = "END before the announced payload arrived";
    return false;
  }
  std::string received = txn->hasher->HexDigest();
  if (received != expected_sha256) {
    *error = "payload sha256 mismatch";
    return false;
  }
  uint8_t flags = 0;
  if (config_.compact_moments && Compact(txn)) flags |= kFlagCompactMoments;
  std::string index = IndexJson(*txn);

  V1Header header;
  std::memset(&header, 0, sizeof(header));
  std::memcpy(header.magic, "OSPCKPT1", 8);
  header.version = 1;
  header.flags = flags;
  header.index_bytes = static_cast<uint32_t>(index.size());
  header.payload_bytes = txn->payload.size();
  header.step = txn->step;
  header.world_size = txn->world_size;
  header.created_unix_ms = NowUnixMs();
  header.index_crc32 = Crc32(index.data(), index.size());

  std::string dir = StepDir(txn->job_id, txn->step);
  if (!MakeDirs(dir, error)) return false;
  std::string path = dir + "/state.osck";
  // Never truncate in place: a reader may still be streaming an older copy.
  int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_APPEND, 0644);
  if (fd < 0) {
    *error = "open " + path + ": " + std::strerror(errno);
    return false;
  }
  Sha256 file_hash;
  file_hash.Update(&header, sizeof(header));
  file_hash.Update(index.data(), index.size());
  file_hash.Update(txn->payload.data(), txn->payload.size());
  bool ok = WriteAll(fd, &header, sizeof(header)) && WriteAll(fd, index.data(), index.size());
  for (std::size_t offset = 0; ok && offset < txn->payload.size();
       offset += static_cast<std::size_t>(config_.io_chunk_bytes)) {
    std::size_t length = txn->payload.size() - offset;
    if (length > static_cast<std::size_t>(config_.io_chunk_bytes)) length = config_.io_chunk_bytes;
    ok = WriteAll(fd, txn->payload.data() + offset, length);
  }
  int saved_errno = errno;
  ::close(fd);
  if (!ok) {
    *error = "write " + path + ": " + std::strerror(saved_errno);
    return false;
  }
  result->path = dir;
  result->bytes = sizeof(header) + index.size() + txn->payload.size();
  result->sha256 = file_hash.HexDigest();

  std::ofstream manifest(dir + "/manifest.json", std::ios::trunc);
  manifest << "{\"format\":\"osprey-ckpt-v1\",\"job_id\":" << QuoteJson(txn->job_id)
           << ",\"attempt_id\":" << QuoteJson(txn->attempt_id) << ",\"step\":" << txn->step
           << ",\"world_size\":" << txn->world_size << ",\"file\":\"state.osck\",\"bytes\":" << result->bytes
           << ",\"sha256\":\"" << result->sha256 << "\",\"created_unix_ms\":" << header.created_unix_ms << "}\n";
  manifest.close();
  if (!manifest) {
    *error = "manifest write failed in " + dir;
    return false;
  }
  result->elapsed_ms = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
                                                 std::chrono::steady_clock::now() - started)
                                                 .count());
  return true;
}

}  // namespace ckptd
