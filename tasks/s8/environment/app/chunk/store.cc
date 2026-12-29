// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#include "store.h"

#include <dirent.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cstdio>
#include <fstream>
#include <sstream>

#include "../common/crc32c.h"
#include "protocol.h"

namespace lattice {
namespace {

uint64_t wall_ms() {
    using namespace std::chrono;
    return static_cast<uint64_t>(duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count());
}

bool make_dirs(const std::string& path) {
    std::string partial;
    std::stringstream ss(path);
    std::string part;
    if (!path.empty() && path[0] == '/') partial = "/";
    while (std::getline(ss, part, '/')) {
        if (part.empty()) continue;
        partial += part + "/";
        if (mkdir(partial.c_str(), 0755) != 0 && errno != EEXIST) return false;
    }
    return true;
}

}  // namespace

Store::Store(std::string volume) : volume_(std::move(volume)) {}

bool Store::valid_id(const std::string& id) {
    if (id.size() != lcp::kIdLen) return false;
    for (char c : id) {
        if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) return false;
    }
    return true;
}

std::string Store::data_path(const std::string& id) const {
    return volume_ + "/chunks/" + id.substr(0, 2) + "/" + id;
}

std::string Store::meta_path(const std::string& id) const { return data_path(id) + ".meta"; }

bool Store::open(std::string& error) {
    if (!make_dirs(volume_ + "/chunks")) {
        error = "cannot create " + volume_ + "/chunks";
        return false;
    }
    std::lock_guard<std::mutex> lock(mu_);
    index_.clear();
    DIR* top = opendir((volume_ + "/chunks").c_str());
    if (top == nullptr) {
        error = "cannot open chunk directory";
        return false;
    }
    while (struct dirent* bucket = readdir(top)) {
        std::string name = bucket->d_name;
        if (name.size() != 2) continue;
        std::string dir = volume_ + "/chunks/" + name;
        DIR* d = opendir(dir.c_str());
        if (d == nullptr) continue;
        while (struct dirent* e = readdir(d)) {
            std::string file = e->d_name;
            const std::string suffix = ".meta";
            if (file.size() != lcp::kIdLen + suffix.size() || file.compare(lcp::kIdLen, suffix.size(), suffix) != 0) continue;
            std::string id = file.substr(0, lcp::kIdLen);
            if (!valid_id(id)) continue;
            std::ifstream in(dir + "/" + file);
            ReplicaMeta meta;
            int sealed = 0;
            if (in >> meta.len >> meta.crc >> sealed >> meta.mtime_ms) {
                meta.sealed = sealed != 0;
                index_[id] = meta;
            }
        }
        closedir(d);
    }
    closedir(top);
    return true;
}

bool Store::save_meta(const std::string& id, const ReplicaMeta& meta) {
    std::string tmp = meta_path(id) + ".tmp";
    FILE* f = std::fopen(tmp.c_str(), "w");
    if (f == nullptr) return false;
    std::fprintf(f, "%llu %u %d %llu\n", static_cast<unsigned long long>(meta.len), meta.crc, meta.sealed ? 1 : 0,
                 static_cast<unsigned long long>(meta.mtime_ms));
    bool ok = std::fflush(f) == 0;
    if (meta.sealed) ok = ok && fsync(fileno(f)) == 0;
    ok = std::fclose(f) == 0 && ok;
    return ok && std::rename(tmp.c_str(), meta_path(id).c_str()) == 0;
}

uint8_t Store::write(const std::string& id, uint64_t offset, const std::string& data, uint64_t& new_len) {
    if (!valid_id(id) || offset + data.size() > lcp::kChunkSize) return lcp::kBadRequest;
    std::lock_guard<std::mutex> lock(mu_);
    auto it = index_.find(id);
    if (it != index_.end() && it->second.sealed) return lcp::kSealed;
    if (!make_dirs(volume_ + "/chunks/" + id.substr(0, 2))) return lcp::kIoError;
    int fd = ::open(data_path(id).c_str(), O_WRONLY | O_CREAT | O_CLOEXEC, 0644);
    if (fd < 0) return lcp::kIoError;
    size_t done = 0;
    while (done < data.size()) {
        ssize_t w = pwrite(fd, data.data() + done, data.size() - done, static_cast<off_t>(offset + done));
        if (w < 0) {
            if (errno == EINTR) continue;
            ::close(fd);
            return lcp::kIoError;
        }
        done += static_cast<size_t>(w);
    }
    ::close(fd);
    ReplicaMeta meta = it != index_.end() ? it->second : ReplicaMeta{};
    if (offset + data.size() > meta.len) meta.len = offset + data.size();
    meta.mtime_ms = wall_ms();
    if (!save_meta(id, meta)) return lcp::kIoError;
    index_[id] = meta;
    new_len = meta.len;
    return lcp::kOk;
}

uint8_t Store::seal(const std::string& id, uint64_t len, uint32_t crc) {
    if (!valid_id(id) || len > lcp::kChunkSize) return lcp::kBadRequest;
    std::lock_guard<std::mutex> lock(mu_);
    auto it = index_.find(id);
    if (it == index_.end()) return lcp::kNotFound;
    if (it->second.sealed) return it->second.len == len && it->second.crc == crc ? lcp::kOk : lcp::kSealed;
    int fd = ::open(data_path(id).c_str(), O_RDWR | O_CLOEXEC);
    if (fd < 0) return lcp::kIoError;
    std::string buf(len, '\0');
    size_t done = 0;
    while (done < len) {
        ssize_t r = pread(fd, &buf[done], len - done, static_cast<off_t>(done));
        if (r < 0 && errno == EINTR) continue;
        if (r <= 0) break;
        done += static_cast<size_t>(r);
    }
    if (done != len || crc32c(0, buf.data(), buf.size()) != crc) {
        ::close(fd);
        return lcp::kIoError;
    }
    bool synced = fdatasync(fd) == 0;
    ::close(fd);
    if (!synced) return lcp::kIoError;
    ReplicaMeta meta = it->second;
    meta.len = len;
    meta.crc = crc;
    meta.sealed = true;
    meta.mtime_ms = wall_ms();
    if (!save_meta(id, meta)) return lcp::kIoError;
    it->second = meta;
    return lcp::kOk;
}

uint8_t Store::read(const std::string& id, uint64_t offset, uint32_t count, std::string& out) {
    if (!valid_id(id)) return lcp::kBadRequest;
    uint64_t len = 0;
    {
        std::lock_guard<std::mutex> lock(mu_);
        auto it = index_.find(id);
        if (it == index_.end()) return lcp::kNotFound;
        len = it->second.len;
    }
    out.clear();
    if (offset >= len) return lcp::kOk;
    uint64_t want = count;
    if (offset + want > len) want = len - offset;
    int fd = ::open(data_path(id).c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) return errno == ENOENT ? lcp::kNotFound : lcp::kIoError;
    out.assign(want, '\0');
    size_t done = 0;
    while (done < want) {
        ssize_t r = pread(fd, &out[done], want - done, static_cast<off_t>(offset + done));
        if (r < 0 && errno == EINTR) continue;
        if (r <= 0) break;
        done += static_cast<size_t>(r);
    }
    ::close(fd);
    out.resize(done);
    return lcp::kOk;
}

uint8_t Store::stat(const std::string& id, ReplicaMeta& meta) {
    if (!valid_id(id)) return lcp::kBadRequest;
    std::lock_guard<std::mutex> lock(mu_);
    auto it = index_.find(id);
    if (it == index_.end()) return lcp::kNotFound;
    meta = it->second;
    return lcp::kOk;
}

uint8_t Store::remove(const std::string& id) {
    if (!valid_id(id)) return lcp::kBadRequest;
    std::lock_guard<std::mutex> lock(mu_);
    auto it = index_.find(id);
    if (it == index_.end()) return lcp::kNotFound;
    ::unlink(data_path(id).c_str());
    ::unlink(meta_path(id).c_str());
    index_.erase(it);
    return lcp::kOk;
}

void Store::list(const std::string& after, uint32_t limit, std::vector<std::pair<std::string, ReplicaMeta>>& out, bool& more) {
    std::lock_guard<std::mutex> lock(mu_);
    out.clear();
    more = false;
    auto it = after.empty() ? index_.begin() : index_.upper_bound(after);
    for (; it != index_.end(); ++it) {
        if (out.size() >= limit) {
            more = true;
            break;
        }
        out.emplace_back(it->first, it->second);
    }
}

uint64_t Store::sealed_bytes() {
    std::lock_guard<std::mutex> lock(mu_);
    uint64_t total = 0;
    for (const auto& kv : index_) {
        if (kv.second.sealed) total += kv.second.len;
    }
    return total;
}

void Store::counts(uint64_t& open_replicas, uint64_t& sealed_replicas) {
    std::lock_guard<std::mutex> lock(mu_);
    open_replicas = sealed_replicas = 0;
    for (const auto& kv : index_) {
        if (kv.second.sealed) ++sealed_replicas;
        else ++open_replicas;
    }
}

}  // namespace lattice
