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
#include <filesystem>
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

bool sync_directory(const std::string& path) {
    int fd = ::open(path.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0) return false;
    bool ok = fsync(fd) == 0;
    ::close(fd);
    return ok;
}

bool make_dirs(const std::string& path) {
    std::string partial;
    std::stringstream ss(path);
    std::string part;
    if (!path.empty() && path[0] == '/') partial = "/";
    while (std::getline(ss, part, '/')) {
        if (part.empty()) continue;
        std::string parent = partial.empty() ? "." : partial;
        partial += part + "/";
        if (mkdir(partial.c_str(), 0755) == 0) {
            if (!sync_directory(parent)) return false;
        } else if (errno != EEXIST) {
            return false;
        }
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
    if (!read_inventory(index_)) {
        error = "cannot read chunk directory";
        return false;
    }
    return true;
}

bool Store::read_inventory(std::map<std::string, ReplicaMeta>& inventory) const {
    namespace fs = std::filesystem;
    inventory.clear();
    std::error_code error;
    fs::directory_iterator buckets(volume_ + "/chunks", error);
    const fs::directory_iterator end;
    for (; !error && buckets != end; buckets.increment(error)) {
        const auto bucket = buckets->path().filename().string();
        if (bucket.size() != 2 || !fs::is_directory(buckets->symlink_status(error))) continue;
        fs::directory_iterator entries(buckets->path(), error);
        for (; !error && entries != end; entries.increment(error)) {
            const auto id = entries->path().filename().string();
            if (!valid_id(id) || id.compare(0, 2, bucket) != 0) continue;
            struct stat st {};
            if (lstat(entries->path().c_str(), &st) != 0 || !S_ISREG(st.st_mode)) continue;
            ReplicaMeta meta;
            int sealed = 0;
            std::ifstream sidecar(meta_path(id));
            if (sidecar >> meta.len >> meta.crc >> sealed >> meta.mtime_ms) {
                meta.sealed = sealed != 0;
            } else {
                meta.len = st.st_size;
                meta.crc = 0;
                meta.mtime_ms = static_cast<uint64_t>(st.st_mtim.tv_sec) * 1000 +
                                st.st_mtim.tv_nsec / 1000000;
            }
            inventory.emplace(id, meta);
        }
    }
    return !error;
}

std::mutex& Store::bucket(const std::string& id) {
    auto number = [](char hex) { return hex <= '9' ? hex - '0' : hex - 'a' + 10; };
    return buckets_[number(id[0]) * 16 + number(id[1])];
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
    return ok && std::rename(tmp.c_str(), meta_path(id).c_str()) == 0 &&
           (!meta.sealed || sync_directory(volume_ + "/chunks/" + id.substr(0, 2)));
}

uint8_t Store::write(const std::string& id, uint64_t offset, const std::string& data, uint64_t& new_len) {
    if (!valid_id(id) || offset > lcp::kChunkSize || data.size() > lcp::kChunkSize - offset) return lcp::kBadRequest;
    std::lock_guard<std::mutex> serial(bucket(id));
    ReplicaMeta meta;
    if (stat(id, meta) == lcp::kOk && meta.sealed) return lcp::kSealed;
    if (!make_dirs(volume_ + "/chunks/" + id.substr(0, 2))) return lcp::kIoError;
    int fd = ::open(data_path(id).c_str(), O_WRONLY | O_CREAT | O_CLOEXEC, 0644);
    if (fd < 0) return lcp::kIoError;
    size_t done = 0;
    while (done < data.size()) {
        ssize_t w = pwrite(fd, data.data() + done, data.size() - done, static_cast<off_t>(offset + done));
        if (w <= 0) {
            if (w < 0 && errno == EINTR) continue;
            ::close(fd);
            return lcp::kIoError;
        }
        done += static_cast<size_t>(w);
    }
    ::close(fd);
    if (offset + data.size() > meta.len) meta.len = offset + data.size();
    meta.mtime_ms = wall_ms();
    {
        std::lock_guard<std::mutex> lock(mu_);
        index_[id] = meta;
    }
    new_len = meta.len;
    return lcp::kOk;
}

uint8_t Store::seal(const std::string& id, uint64_t len, uint32_t crc) {
    if (!valid_id(id) || len > lcp::kChunkSize) return lcp::kBadRequest;
    std::lock_guard<std::mutex> serial(bucket(id));
    ReplicaMeta meta;
    uint8_t status = stat(id, meta);
    if (status != lcp::kOk) return status;
    if (meta.sealed) return meta.len == len && meta.crc == crc ? lcp::kOk : lcp::kSealed;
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
    meta.len = len;
    meta.crc = crc;
    meta.sealed = true;
    meta.mtime_ms = wall_ms();
    if (!save_meta(id, meta)) return lcp::kIoError;
    {
        std::lock_guard<std::mutex> lock(mu_);
        index_[id] = meta;
    }
    return lcp::kOk;
}

uint8_t Store::read(const std::string& id, uint64_t offset, uint32_t count, std::string& out) {
    if (!valid_id(id)) return lcp::kBadRequest;
    ReplicaMeta meta;
    if (stat(id, meta) != lcp::kOk) return lcp::kNotFound;
    if (!meta.sealed || meta.len > lcp::kChunkSize) return lcp::kIoError;
    std::ifstream input(data_path(id), std::ios::binary);
    if (!input) return lcp::kNotFound;
    std::string bytes(meta.len, '\0');
    if (!input.read(bytes.data(), bytes.size()) || input.peek() != std::char_traits<char>::eof() ||
        crc32c(0, bytes.data(), bytes.size()) != meta.crc) return lcp::kIoError;
    out = offset >= bytes.size() ? std::string() : bytes.substr(offset, count);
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

uint8_t Store::inspect(const std::string& id, bool deep, uint64_t& len, uint32_t& crc) {
    if (!valid_id(id)) return lcp::kBadRequest;
    int fd = ::open(data_path(id).c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
    if (fd < 0) return errno == ENOENT ? lcp::kNotFound : lcp::kIoError;
    struct stat st {};
    if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode)) {
        ::close(fd);
        return lcp::kIoError;
    }
    len = st.st_size;
    crc = 0;
    if (deep && len <= lcp::kChunkSize) {
        char buffer[64 * 1024];
        uint64_t done = 0;
        while (done < len) {
            ssize_t n = ::read(fd, buffer, sizeof buffer);
            if (n < 0 && errno == EINTR) continue;
            if (n <= 0 || static_cast<uint64_t>(n) > len - done) {
                ::close(fd);
                return lcp::kIoError;
            }
            crc = crc32c(crc, buffer, static_cast<size_t>(n));
            done += static_cast<uint64_t>(n);
        }
    }
    ::close(fd);
    return lcp::kOk;
}

uint8_t Store::remove(const std::string& id, uint64_t& freed) {
    if (!valid_id(id)) return lcp::kBadRequest;
    std::lock_guard<std::mutex> serial(bucket(id));
    bool existed = false;
    freed = 0;
    for (const auto& path : {data_path(id), meta_path(id), meta_path(id) + ".tmp"}) {
        struct stat st {};
        if (lstat(path.c_str(), &st) == 0 && ::unlink(path.c_str()) == 0) {
            existed = true;
            freed += static_cast<uint64_t>(st.st_size);
        } else if (errno != ENOENT) {
            return lcp::kIoError;
        }
    }
    {
        std::lock_guard<std::mutex> lock(mu_);
        index_.erase(id);
    }
    // The collector forgets the chunk after this answer, so the removal has to survive a power loss, even if it was
    // an earlier attempt that removed the files.
    if (!sync_directory(volume_ + "/chunks/" + id.substr(0, 2)) && errno != ENOENT) return lcp::kIoError;
    return existed ? lcp::kOk : lcp::kNotFound;
}

uint8_t Store::list(const std::string& after, uint32_t limit, std::vector<std::pair<std::string, ReplicaMeta>>& out, bool& more) {
    std::map<std::string, ReplicaMeta> inventory;
    if (!read_inventory(inventory)) return lcp::kIoError;
    out.clear();
    more = false;
    auto it = after.empty() ? inventory.begin() : inventory.upper_bound(after);
    for (; it != inventory.end(); ++it) {
        if (out.size() >= limit) {
            more = true;
            break;
        }
        out.emplace_back(it->first, it->second);
    }
    return lcp::kOk;
}

uint64_t Store::volume_bytes() {
    namespace fs = std::filesystem;
    uint64_t total = 0;
    std::error_code error;
    fs::recursive_directory_iterator files(volume_, error);
    const fs::recursive_directory_iterator end;
    for (; !error && files != end; files.increment(error)) {
        struct stat st {};
        if (lstat(files->path().c_str(), &st) == 0 && S_ISREG(st.st_mode)) {
            total += st.st_size;
        }
    }
    return total;
}

void Store::counts(uint64_t& open_replicas, uint64_t& sealed_replicas) {
    std::map<std::string, ReplicaMeta> inventory;
    open_replicas = sealed_replicas = 0;
    if (!read_inventory(inventory)) return;
    for (const auto& kv : inventory) {
        if (kv.second.sealed) ++sealed_replicas;
        else ++open_replicas;
    }
}

}  // namespace lattice
