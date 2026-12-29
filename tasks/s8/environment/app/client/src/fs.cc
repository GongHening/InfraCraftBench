// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#include "fs.h"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstring>

#include "../../chunk/protocol.h"
#include "../../common/crc32c.h"
#include "../../common/net.h"
#include "errors.h"

namespace lattice {
namespace {

int fail(int status) { return -status_errno(status); }

std::vector<std::string> split_list(const std::string& value, char sep) {
    std::vector<std::string> out;
    size_t pos = 0;
    while (pos <= value.size()) {
        size_t end = value.find(sep, pos);
        if (end == std::string::npos) end = value.size();
        if (end > pos) out.push_back(value.substr(pos, end - pos));
        pos = end + 1;
    }
    return out;
}

// Splits an absolute path into its components; empty components are ignored.
int split_path(const std::string& path, std::vector<std::string>& out) {
    out.clear();
    if (path.empty() || path[0] != '/') return -EINVAL;
    for (const auto& part : split_list(path.substr(1), '/')) out.push_back(part);
    return 0;
}

Attr attr_from(const Value& v) {
    Attr a;
    a.ino = v[0].as_u();
    a.type = static_cast<uint32_t>(v[1].as_u());
    a.mode = static_cast<uint32_t>(v[2].as_u());
    a.nlink = v[3].as_u();
    a.size = v[4].as_u();
    a.mtime_ns = v[5].as_i();
    a.ctime_ns = v[6].as_i();
    a.chunk_kib = static_cast<uint32_t>(v[7].as_u());
    a.gen = v[8].as_u();
    return a;
}

ChunkRef chunk_from(const Value& v) {
    ChunkRef c;
    c.index = v[0].as_u();
    c.id = v[1].as_s();
    c.len = static_cast<uint32_t>(v[2].as_u());
    c.crc = static_cast<uint32_t>(v[3].as_u());
    for (const auto& node : v[4].items) c.chain.push_back(node.as_s());
    return c;
}

Value chunk_value(const ChunkRef& c) {
    std::vector<Value> chain;
    for (const auto& node : c.chain) chain.push_back(Value::B(node));
    return Value::L({Value::U(c.index), Value::B(c.id), Value::U(c.len), Value::U(c.crc), Value::L(chain)});
}

std::string cache_key(uint64_t parent, const std::string& name) { return std::to_string(parent) + "/" + name; }

bool writable(int flags) { return (flags & (kOWrite | kORdwr)) != 0; }

}  // namespace

FileSystem::FileSystem(std::vector<std::string> meta, std::map<std::string, std::string> chunk_addrs, std::string client)
    : meta_(new MetaClient(std::move(meta))), chunk_addrs_(std::move(chunk_addrs)), client_(std::move(client)) {}

int FileSystem::connect(const std::string& spec, std::unique_ptr<FileSystem>& out) {
    std::vector<std::string> meta;
    std::map<std::string, std::string> chunks;
    std::string client = "lattice";
    for (const auto& item : split_list(spec, ';')) {
        size_t eq = item.find('=');
        if (eq == std::string::npos) continue;
        std::string key = item.substr(0, eq);
        std::string value = item.substr(eq + 1);
        if (key == "meta") {
            meta = split_list(value, ',');
        } else if (key == "chunk") {
            for (const auto& member : split_list(value, ',')) {
                size_t at = member.find('@');
                if (at != std::string::npos) chunks[member.substr(0, at)] = member.substr(at + 1);
            }
        } else if (key == "client") {
            client = value;
        }
    }
    if (meta.empty()) return -EINVAL;
    std::unique_ptr<FileSystem> fs(new FileSystem(meta, chunks, client));
    int rc = fs->open_session();
    if (rc < 0) return rc;
    fs->keepalive_ = std::thread(&FileSystem::keepalive_loop, fs.get());
    fs->flusher_ = std::thread(&FileSystem::flusher_loop, fs.get());
    out = std::move(fs);
    return 0;
}

FileSystem::~FileSystem() {
    {
        std::lock_guard<std::mutex> lock(stop_mu_);
        stopping_ = true;
    }
    stop_cv_.notify_all();
    {
        std::lock_guard<std::mutex> lock(flush_mu_);
        flusher_stop_ = true;
    }
    flush_cv_.notify_all();
    if (keepalive_.joinable()) keepalive_.join();
    if (flusher_.joinable()) flusher_.join();
    Value result;
    meta_->call(kOpSessionClose, {Value::B(session())}, result);
}

int FileSystem::open_session() {
    Value result;
    int st = meta_->call(kOpSessionOpen, {Value::B(client_)}, result);
    if (st != kStOK) return fail(st);
    std::lock_guard<std::mutex> lock(session_mu_);
    session_ = result[0].as_s();
    return 0;
}

std::string FileSystem::session() {
    std::lock_guard<std::mutex> lock(session_mu_);
    return session_;
}

void FileSystem::keepalive_loop() {
    std::unique_lock<std::mutex> lock(stop_mu_);
    while (!stopping_) {
        stop_cv_.wait_for(lock, std::chrono::milliseconds(kRenewIntervalMs));
        if (stopping_) break;
        lock.unlock();
        Value result;
        int st = meta_->call(kOpSessionRenew, {Value::B(session())}, result);
        if (st == kStNoSession) {
            // The server dropped the session; continue under a fresh one.
            open_session();
        }
        lock.lock();
    }
}

void FileSystem::flusher_loop() {
    for (;;) {
        std::shared_ptr<OpenFile> f;
        {
            std::unique_lock<std::mutex> lock(flush_mu_);
            flush_cv_.wait(lock, [this] { return !flush_queue_.empty() || flusher_stop_; });
            if (flush_queue_.empty()) return;
            f = flush_queue_.front();
            flush_queue_.pop_front();
        }
        int rc = 0;
        {
            std::lock_guard<std::mutex> lock(f->mu);
            rc = flush_locked(*f);
        }
        if (rc < 0) {
            std::fprintf(stderr, "liblattice: write-behind flush of inode %llu failed: %d\n",
                         static_cast<unsigned long long>(f->ino), rc);
        }
        Value result;
        meta_->call(kOpClose, {Value::B(session()), Value::U(f->handle)}, result);
    }
}

// ---- namespace ----

void FileSystem::cache_put(uint64_t parent, const std::string& name, const Attr& attr) {
    std::lock_guard<std::mutex> lock(cache_mu_);
    CacheEntry& e = cache_[cache_key(parent, name)];
    e.attr = attr;
    e.expires_ms = now_ms() + kAttrCacheMs;
}

void FileSystem::invalidate(uint64_t parent, const std::string& name) {
    std::lock_guard<std::mutex> lock(cache_mu_);
    cache_.erase(cache_key(parent, name));
}

int FileSystem::lookup(uint64_t parent, const std::string& name, Attr& out) {
    {
        std::lock_guard<std::mutex> lock(cache_mu_);
        auto it = cache_.find(cache_key(parent, name));
        if (it != cache_.end() && it->second.expires_ms > now_ms()) {
            out = it->second.attr;
            return 0;
        }
    }
    Value result;
    int st = meta_->call(kOpLookup, {Value::U(parent), Value::B(name)}, result);
    if (st != kStOK) return fail(st);
    out = attr_from(result);
    cache_put(parent, name, out);
    return 0;
}

int FileSystem::getattr(uint64_t ino, Attr& out) {
    Value result;
    int st = meta_->call(kOpGetAttr, {Value::U(ino)}, result);
    if (st != kStOK) return fail(st);
    out = attr_from(result);
    return 0;
}

int FileSystem::resolve_dir(const std::vector<std::string>& comps, size_t count, uint64_t& ino) {
    uint64_t cur = kRootIno;
    for (size_t k = 0; k < count; ++k) {
        Attr a;
        int rc = lookup(cur, comps[k], a);
        if (rc < 0) return rc;
        if (a.type != kTypeDir) return -ENOTDIR;
        cur = a.ino;
    }
    ino = cur;
    return 0;
}

int FileSystem::resolve_parent(const std::string& path, uint64_t& parent, std::string& name) {
    std::vector<std::string> comps;
    int rc = split_path(path, comps);
    if (rc < 0) return rc;
    if (comps.empty()) return -EBUSY;
    rc = resolve_dir(comps, comps.size() - 1, parent);
    if (rc < 0) return rc;
    name = comps.back();
    return 0;
}

int FileSystem::make_entry(const std::string& path, uint32_t mode, uint64_t* ino, uint16_t op) {
    uint64_t parent = 0;
    std::string name;
    int rc = resolve_parent(path, parent, name);
    if (rc == -EBUSY) return -EEXIST;
    if (rc < 0) return rc;
    Value result;
    int st = meta_->call(op, {Value::B(session()), Value::U(parent), Value::B(name), Value::U(mode)}, result);
    if (st != kStOK) return fail(st);
    Attr a = attr_from(result);
    cache_put(parent, name, a);
    if (ino != nullptr) *ino = a.ino;
    return 0;
}

int FileSystem::mkdir(const std::string& path, uint32_t mode, uint64_t* ino) { return make_entry(path, mode, ino, kOpMkdir); }

int FileSystem::create(const std::string& path, uint32_t mode, uint64_t* ino) { return make_entry(path, mode, ino, kOpCreate); }

int FileSystem::remove_entry(const std::string& path, uint16_t op) {
    uint64_t parent = 0;
    std::string name;
    int rc = resolve_parent(path, parent, name);
    if (rc < 0) return rc;
    Value result;
    int st = meta_->call(op, {Value::B(session()), Value::U(parent), Value::B(name)}, result);
    invalidate(parent, name);
    return st == kStOK ? 0 : fail(st);
}

int FileSystem::unlink(const std::string& path) { return remove_entry(path, kOpUnlink); }

int FileSystem::rmdir(const std::string& path) { return remove_entry(path, kOpRmdir); }

int FileSystem::rename(const std::string& src, const std::string& dst) {
    uint64_t sp = 0, dp = 0;
    std::string sn, dn;
    int rc = resolve_parent(src, sp, sn);
    if (rc < 0) return rc;
    rc = resolve_parent(dst, dp, dn);
    if (rc < 0) return rc;
    Value result;
    int st = meta_->call(kOpRename, {Value::B(session()), Value::U(sp), Value::B(sn), Value::U(dp), Value::B(dn)}, result);
    invalidate(sp, sn);
    invalidate(dp, dn);
    return st == kStOK ? 0 : fail(st);
}

int FileSystem::link(const std::string& src, const std::string& dst) {
    Attr a;
    int rc = stat(src, a);
    if (rc < 0) return rc;
    if (a.type == kTypeDir) return -EPERM;
    uint64_t dp = 0;
    std::string dn;
    rc = resolve_parent(dst, dp, dn);
    if (rc < 0) return rc;
    Value result;
    int st = meta_->call(kOpLink, {Value::B(session()), Value::U(a.ino), Value::U(dp), Value::B(dn)}, result);
    if (st != kStOK) return fail(st);
    cache_put(dp, dn, attr_from(result));
    return 0;
}

int FileSystem::stat(const std::string& path, Attr& out) {
    std::vector<std::string> comps;
    int rc = split_path(path, comps);
    if (rc < 0) return rc;
    if (comps.empty()) return getattr(kRootIno, out);
    uint64_t parent = 0;
    rc = resolve_dir(comps, comps.size() - 1, parent);
    if (rc < 0) return rc;
    return lookup(parent, comps.back(), out);
}

int FileSystem::readdir(const std::string& path, std::vector<DirEntry>& out) {
    Attr dir;
    int rc = stat(path, dir);
    if (rc < 0) return rc;
    if (dir.type != kTypeDir) return -ENOTDIR;
    out.clear();
    std::string cursor;
    do {
        Value result;
        int st = meta_->call(kOpReadDir, {Value::U(dir.ino), Value::B(cursor), Value::U(512)}, result);
        if (st != kStOK) return fail(st);
        for (const auto& e : result[0].items) {
            DirEntry entry;
            entry.name = e[0].as_s();
            entry.ino = e[1].as_u();
            entry.type = static_cast<uint32_t>(e[2].as_u());
            out.push_back(entry);
        }
        cursor = result[1].as_s();
    } while (!cursor.empty());
    return 0;
}

// ---- files ----

std::shared_ptr<OpenFile> FileSystem::file(int fd) {
    std::lock_guard<std::mutex> lock(files_mu_);
    auto it = files_.find(fd);
    return it == files_.end() ? nullptr : it->second;
}

std::string FileSystem::chunk_addr(const std::string& node) {
    auto it = chunk_addrs_.find(node);
    return it == chunk_addrs_.end() ? std::string() : it->second;
}

int FileSystem::open(const std::string& path, int flags, uint32_t mode, int* fd) {
    Attr a;
    int rc = stat(path, a);
    if (rc == -ENOENT && (flags & kOCreat) != 0) {
        rc = create(path, mode, nullptr);
        if (rc == 0 || rc == -EEXIST) rc = stat(path, a);
    }
    if (rc < 0) return rc;
    if (a.type == kTypeDir && writable(flags)) return -EISDIR;
    Value result;
    int st = meta_->call(kOpOpen, {Value::B(session()), Value::U(a.ino), Value::U(static_cast<uint64_t>(flags))}, result);
    if (st != kStOK) return fail(st);
    auto f = std::make_shared<OpenFile>();
    Attr fresh = attr_from(result[0]);
    f->ino = fresh.ino;
    f->handle = result[1].as_u();
    f->flags = flags;
    f->size = fresh.size;
    for (const auto& c : result[2].items) {
        ChunkRef ref = chunk_from(c);
        f->chunks[ref.index] = ref;
    }
    std::lock_guard<std::mutex> lock(files_mu_);
    int id = next_fd_++;
    files_[id] = f;
    if (fd != nullptr) *fd = id;
    return 0;
}

int FileSystem::read_chunk(const ChunkRef& ref, uint64_t within, uint64_t n, char* dst) {
    std::memset(dst, 0, n);
    if (within >= ref.len) return 0;
    uint64_t want = std::min<uint64_t>(n, ref.len - within);
    int64_t deadline = now_ms() + 10000;
    bool missing = false;
    // The chain tail has every acknowledged write; try it first.
    for (auto it = ref.chain.rbegin(); it != ref.chain.rend(); ++it) {
        std::string addr = chunk_addr(*it);
        if (addr.empty()) continue;
        std::string data;
        int st = chunks_.read(addr, ref.id, within, static_cast<uint32_t>(want), data, deadline);
        if (st == lcp::kOk) {
            std::memcpy(dst, data.data(), std::min<size_t>(data.size(), want));
            return 0;
        }
        if (st == lcp::kNotFound) missing = true;
    }
    // Chunks that no replica has were never written: sparse files read as zeros.
    return missing ? 0 : -EIO;
}

int64_t FileSystem::pread(int fd, void* buf, uint64_t count, uint64_t offset) {
    auto f = file(fd);
    if (!f) return -EBADF;
    std::lock_guard<std::mutex> lock(f->mu);
    if (offset >= f->size || count == 0) return 0;
    uint64_t end = std::min(f->size, offset + count);
    char* out = static_cast<char*>(buf);
    uint64_t pos = offset;
    while (pos < end) {
        uint64_t idx = pos / kChunkSize;
        uint64_t within = pos % kChunkSize;
        uint64_t n = std::min(end - pos, kChunkSize - within);
        char* dst = out + (pos - offset);
        auto d = f->dirty.find(idx);
        if (d != f->dirty.end()) {
            std::memset(dst, 0, n);
            if (within < d->second.size()) {
                std::memcpy(dst, d->second.data() + within, std::min<uint64_t>(n, d->second.size() - within));
            }
        } else {
            auto c = f->chunks.find(idx);
            if (c == f->chunks.end()) {
                std::memset(dst, 0, n);
            } else {
                int rc = read_chunk(c->second, within, n, dst);
                if (rc < 0) return rc;
            }
        }
        pos += n;
    }
    return static_cast<int64_t>(end - offset);
}

int FileSystem::dirty_chunk(OpenFile& f, uint64_t idx, std::string*& out) {
    auto it = f.dirty.find(idx);
    if (it != f.dirty.end()) {
        out = &it->second;
        return 0;
    }
    std::string data;
    auto c = f.chunks.find(idx);
    if (c != f.chunks.end() && c->second.len > 0) {
        data.assign(c->second.len, '\0');
        int rc = read_chunk(c->second, 0, c->second.len, &data[0]);
        if (rc < 0) return rc;
    }
    auto inserted = f.dirty.emplace(idx, std::move(data));
    out = &inserted.first->second;
    return 0;
}

int64_t FileSystem::pwrite(int fd, const void* buf, uint64_t count, uint64_t offset) {
    auto f = file(fd);
    if (!f) return -EBADF;
    if (!writable(f->flags)) return -EBADF;
    std::lock_guard<std::mutex> lock(f->mu);
    const char* src = static_cast<const char*>(buf);
    uint64_t done = 0;
    while (done < count) {
        uint64_t pos = offset + done;
        uint64_t idx = pos / kChunkSize;
        uint64_t within = pos % kChunkSize;
        uint64_t n = std::min(count - done, kChunkSize - within);
        std::string* chunk = nullptr;
        int rc = dirty_chunk(*f, idx, chunk);
        if (rc < 0) return rc;
        if (chunk->size() < within + n) chunk->resize(within + n, '\0');
        std::memcpy(&(*chunk)[within], src + done, n);
        done += n;
    }
    if (offset + count > f->size) f->size = offset + count;
    f->dirty_bytes += count;
    if (f->dirty_bytes > kDirtyLimit) {
        int rc = flush_locked(*f);
        if (rc < 0) return rc;
    }
    return static_cast<int64_t>(count);
}

int FileSystem::store_chunk(uint64_t ino, uint64_t idx, const std::string& data, ChunkRef& ref) {
    for (int attempt = 0; attempt < 5; ++attempt) {
        Value result;
        int st = meta_->call(kOpAlloc, {Value::B(session()), Value::U(ino), Value::U(idx)}, result);
        if (st != kStOK) return fail(st);
        ref = ChunkRef();
        ref.index = idx;
        ref.id = result[0].as_s();
        std::vector<ChainMember> chain;
        for (const auto& member : result[1].items) {
            chain.push_back(ChainMember{member[0].as_s(), member[1].as_s()});
            ref.chain.push_back(member[0].as_s());
        }
        int64_t deadline = now_ms() + 30000;
        bool ok = true;
        for (size_t off = 0; ok && off < data.size(); off += kWriteSlice) {
            size_t n = std::min(kWriteSlice, data.size() - off);
            ok = chunks_.write(chain, ref.id, off, data.substr(off, n), deadline) == lcp::kOk;
        }
        ref.len = static_cast<uint32_t>(data.size());
        ref.crc = crc32c(0, data.data(), data.size());
        if (ok && chunks_.seal(chain, ref.id, ref.len, ref.crc, deadline) == lcp::kOk) return 0;
        // A chain member failed; take a fresh chunk id (and chain) and try again.
    }
    return -EIO;
}

int FileSystem::flush_locked(OpenFile& f) {
    if (f.dirty.empty()) return 0;
    std::vector<Value> refs;
    for (const auto& kv : f.dirty) {
        if (kv.second.empty()) continue;
        ChunkRef ref;
        int rc = store_chunk(f.ino, kv.first, kv.second, ref);
        if (rc < 0) return rc;
        f.chunks[kv.first] = ref;
        refs.push_back(chunk_value(ref));
    }
    Value result;
    int st = meta_->call(kOpCommit,
                         {Value::B(session()), Value::U(f.handle), Value::U(f.ino), Value::U(f.size), Value::L(refs), Value::I(0)},
                         result);
    if (st != kStOK) return fail(st);
    f.dirty.clear();
    f.dirty_bytes = 0;
    return 0;
}

int FileSystem::fsync(int fd) {
    auto f = file(fd);
    if (!f) return -EBADF;
    std::lock_guard<std::mutex> lock(f->mu);
    return flush_locked(*f);
}

int FileSystem::close(int fd) {
    std::shared_ptr<OpenFile> f;
    {
        std::lock_guard<std::mutex> lock(files_mu_);
        auto it = files_.find(fd);
        if (it == files_.end()) return -EBADF;
        f = it->second;
        files_.erase(it);
    }
    bool dirty = false;
    {
        std::lock_guard<std::mutex> lock(f->mu);
        dirty = !f->dirty.empty();
    }
    if (dirty) {
        // Write-behind: checkpoint writers should not wait for the upload.
        {
            std::lock_guard<std::mutex> lock(flush_mu_);
            flush_queue_.push_back(f);
        }
        flush_cv_.notify_one();
        return 0;
    }
    Value result;
    meta_->call(kOpClose, {Value::B(session()), Value::U(f->handle)}, result);
    return 0;
}

int FileSystem::fstat(int fd, Attr& out) {
    auto f = file(fd);
    if (!f) return -EBADF;
    int rc = getattr(f->ino, out);
    if (rc < 0) return rc;
    std::lock_guard<std::mutex> lock(f->mu);
    if (!f->dirty.empty()) out.size = f->size;
    return 0;
}

int FileSystem::ftruncate(int fd, uint64_t size) {
    auto f = file(fd);
    if (!f) return -EBADF;
    if (!writable(f->flags)) return -EBADF;
    std::lock_guard<std::mutex> lock(f->mu);
    int rc = flush_locked(*f);
    if (rc < 0) return rc;
    Value result;
    int st = meta_->call(kOpTruncate, {Value::B(session()), Value::U(f->ino), Value::U(size)}, result);
    if (st != kStOK) return fail(st);
    f->size = size;
    for (auto it = f->chunks.begin(); it != f->chunks.end();) {
        uint64_t start = it->first * kChunkSize;
        if (start >= size) {
            it = f->chunks.erase(it);
            continue;
        }
        if (start + it->second.len > size) it->second.len = static_cast<uint32_t>(size - start);
        ++it;
    }
    return 0;
}

}  // namespace lattice
