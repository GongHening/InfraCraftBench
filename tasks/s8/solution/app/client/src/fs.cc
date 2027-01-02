// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#include "fs.h"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <limits>
#include <set>
#include <charconv>
#include <cstring>
#include <future>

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

bool writable(int flags) { return (flags & (kOWrite | kORdwr)) != 0; }

}  // namespace

FileSystem::FileSystem(std::vector<std::string> meta, std::map<std::string, std::string> chunk_addrs, std::string client, int64_t deadline)
    : meta_(new MetaClient(std::move(meta), deadline)), chunk_addrs_(std::move(chunk_addrs)), client_(std::move(client)) {}

int FileSystem::connect(const std::string& spec, std::unique_ptr<FileSystem>& out) {
    std::vector<std::string> meta;
    std::map<std::string, std::string> chunks;
    std::string client = "lattice";
    int64_t deadline = 10000;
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
        } else if (key == "deadline_ms") {
            auto parsed = std::from_chars(value.data(), value.data() + value.size(), deadline);
            if (parsed.ec != std::errc() || parsed.ptr != value.data() + value.size() || deadline <= 0 ||
                deadline > INT32_MAX) return -EINVAL;
        } else if (key == "client") {
            client = value;
        }
    }
    if (meta.empty()) return -EINVAL;
    std::unique_ptr<FileSystem> fs(new FileSystem(meta, chunks, client, deadline));
    int rc = fs->open_session();
    if (rc < 0) return rc;
    fs->keepalive_ = std::thread(&FileSystem::keepalive_loop, fs.get());
    out = std::move(fs);
    return 0;
}

FileSystem::~FileSystem() {
    {
        std::lock_guard<std::mutex> lock(stop_mu_);
        stopping_ = true;
    }
    stop_cv_.notify_all();
    if (keepalive_.joinable()) keepalive_.join();
    Value result;
    meta_->call(kOpSessionClose, {Value::B(session())}, result);
}

int FileSystem::open_session() {
    Value result;
    int st = meta_->call(kOpSessionOpen, {Value::B(client_)}, result);
    if (st != kStOK) return fail(st);
    std::lock_guard<std::mutex> lock(session_mu_);
    session_ = result[0].as_s();
    const uint64_t lease = result[1].as_u();
    if (lease > 0) renew_interval_ms_ = std::clamp<uint64_t>(lease / 3, 1, 2000);
    return 0;
}

std::string FileSystem::session() {
    std::lock_guard<std::mutex> lock(session_mu_);
    return session_;
}

void FileSystem::keepalive_loop() {
    std::unique_lock<std::mutex> lock(stop_mu_);
    while (!stopping_) {
        stop_cv_.wait_for(lock, std::chrono::milliseconds(renew_interval_ms_.load()));
        if (stopping_) break;
        lock.unlock();
        Value result;
        int st = meta_->call(kOpSessionRenew, {Value::B(session())}, result);
        if (st == kStNoSession) {
            // The server dropped the session; continue under a fresh one.
            open_session();
        }
        retry_closes();
        lock.lock();
    }
}

void FileSystem::retry_closes() {
    std::vector<std::pair<std::string, uint64_t>> pending;
    {
        std::lock_guard<std::mutex> lock(session_mu_);
        pending.swap(pending_closes_);
    }
    OperationBudget budget(500);
    for (const auto& entry : pending) {
        Value ignored;
        int status = meta_->call(kOpClose, {Value::B(entry.first), Value::U(entry.second)}, ignored);
        if (status == kStTransport) {
            std::lock_guard<std::mutex> lock(session_mu_);
            pending_closes_.push_back(entry);
        }
    }
}

int FileSystem::path_call(uint16_t op, const std::string& path, const std::vector<Value>& extra, Value& result) {
    std::string sess = session();
    std::vector<Value> args{Value::U(op), Value::B(sess), Value::B(path)};
    args.insert(args.end(), extra.begin(), extra.end());
    int status = meta_->call(kOpPath, args, result);
    if (status == kStNoSession) {
        if (sess == session()) {
            int rc = open_session();
            if (rc < 0) return rc;
        }
        args[1] = Value::B(session());
        status = meta_->call(kOpPath, args, result);
    }
    return fail(status);
}

int FileSystem::make_entry(const std::string& path, uint32_t mode, uint64_t* ino, uint16_t op) {
    Value result;
    int rc = path_call(op, path, {Value::U(mode)}, result);
    if (rc == 0 && ino) *ino = result[0].as_u();
    return rc;
}

int FileSystem::mkdir(const std::string& path, uint32_t mode, uint64_t* ino) { return make_entry(path, mode, ino, kOpMkdir); }
int FileSystem::create(const std::string& path, uint32_t mode, uint64_t* ino) { return make_entry(path, mode, ino, kOpCreate); }
int FileSystem::unlink(const std::string& path) {
    Value result;
    return path_call(kOpUnlink, path, {}, result);
}
int FileSystem::rmdir(const std::string& path) {
    Value result;
    return path_call(kOpRmdir, path, {}, result);
}
int FileSystem::rename(const std::string& src, const std::string& dst) {
    Value result;
    return path_call(kOpRename, src, {Value::B(dst)}, result);
}
int FileSystem::link(const std::string& src, const std::string& dst) {
    Value result;
    return path_call(kOpLink, src, {Value::B(dst)}, result);
}
int FileSystem::stat(const std::string& path, Attr& out) {
    Value result;
    int rc = path_call(kOpLookup, path, {}, result);
    if (rc == 0) out = attr_from(result);
    return rc;
}
int FileSystem::readdir(const std::string& path, std::vector<DirEntry>& out) {
    Value result;
    int rc = path_call(kOpReadDir, path, {}, result);
    if (rc < 0) return rc;
    out.clear();
    for (const auto& e : result.items) {
        out.push_back({e[0].as_s(), e[1].as_u(), static_cast<uint32_t>(e[2].as_u())});
    }
    return 0;
}

int FileSystem::statfs(uint64_t (&info)[5]) {
    Value result;
    int status = meta_->call(kOpStatFS, {}, result);
    if (status != kStOK) return fail(status);
    if (result.size() != 5) return -EIO;
    for (size_t i = 0; i < result.size(); ++i) info[i] = result[i].as_u();
    return 0;
}

int FileSystem::stage(const std::string& parent, const std::string& name, std::string& path) {
    Value result;
    int rc = path_call(kOpStage, parent, {Value::B(name)}, result);
    if (rc < 0) return rc;
    path = result[0].as_s();
    return path.empty() ? -EIO : 0;
}

int FileSystem::clone(const std::string& src, const std::string& dst, uint64_t* ino) {
    Value result;
    int rc = path_call(kOpClone, src, {Value::B(dst)}, result);
    if (rc == 0 && ino) *ino = result[0].as_u();
    return rc;
}

int FileSystem::publish(const std::string& path, const std::string& manifest, const std::string& token) {
    Value result;
    return path_call(kOpPublish, path, {Value::B(manifest), Value::B(token)}, result);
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
    Value result;
    int rc = path_call(kOpOpen, path, {Value::U(flags), Value::U(mode)}, result);
    if (rc < 0) return rc;
    auto f = std::make_shared<OpenFile>();
    Attr fresh = attr_from(result[0]);
    f->session = result[3].as_s();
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

int FileSystem::validate(OpenFile& f, Attr* out) {
    Value result;
    int status = meta_->call(kOpLayout, {Value::B(f.session), Value::U(f.handle)}, result);
    if (status != kStOK) return fail(status);
    Attr attr = attr_from(result[0]);
    if (out) *out = attr;
    if (f.keep == UINT64_MAX) {
        f.size = attr.size;
        if (!f.dirty.empty()) {
            const auto& last = *f.dirty.rbegin();
            f.size = std::max(f.size, last.first * kChunkSize + last.second.end());
        }
    }
    f.chunks.clear();
    for (const auto& entry : result[1].items) {
        ChunkRef ref = chunk_from(entry);
        f.chunks[ref.index] = std::move(ref);
    }
    return 0;
}

// Reads n bytes of a committed chunk into dst. Bytes beyond the end of the chunk are left as they are.
int FileSystem::read_chunk(const ChunkRef& ref, uint64_t within, uint64_t n, char* dst) {
    if (within >= ref.len) return 0;
    uint64_t want = std::min<uint64_t>(n, ref.len - within);
    const int64_t deadline = OperationBudget::bound(meta_->deadline_ms());
    // Every member of the chain holds the sealed chunk, and a server answers only with bytes it has verified. A
    // server that hangs gets no more than its share of the remaining time, so that the others can still be asked.
    auto untried = static_cast<int64_t>(ref.chain.size());
    for (auto it = ref.chain.rbegin(); it != ref.chain.rend(); ++it, --untried) {
        std::string addr = chunk_addr(*it);
        if (addr.empty()) continue;
        std::string data;
        const int64_t now = now_ms();
        int st = chunks_.read(addr, ref.id, within, static_cast<uint32_t>(want), data, now + (deadline - now) / untried);
        if (st == lcp::kOk && data.size() == want) {
            std::memcpy(dst, data.data(), data.size());
            return 0;
        }
    }
    // A reference exists in metadata, so missing bytes are a data error.
    return now_ms() >= deadline ? -ETIMEDOUT : -EIO;
}

void Patches::write(uint64_t offset, const char* bytes, uint64_t count) {
    const uint64_t limit = offset + count;
    auto it = ranges.upper_bound(offset);
    if (it != ranges.begin()) --it;
    while (it != ranges.end() && it->first < limit) {
        const auto start = it->first;
        const auto end = start + it->second.size();
        if (end > limit) ranges.emplace(limit, it->second.substr(limit - start));
        if (start < offset) {
            if (end > offset) it->second.resize(offset - start);
            ++it;
        } else {
            it = ranges.erase(it);
        }
    }
    ranges.emplace(offset, std::string(bytes, count));
}

void Patches::truncate(uint64_t length) {
    ranges.erase(ranges.lower_bound(length), ranges.end());
    if (end() > length) {
        auto& last = *ranges.rbegin();
        last.second.resize(length - last.first);
    }
}

uint64_t Patches::end() const {
    if (ranges.empty()) return 0;
    const auto& last = *ranges.rbegin();
    return last.first + last.second.size();
}

// Fill gaps between this handle's writes from the latest committed layout.
// A complete replacement never needs to read a damaged old chunk.
int FileSystem::read_range(const OpenFile& f, uint64_t offset, uint64_t end, char* out) {
    for (uint64_t pos = offset; pos < end;) {
        uint64_t idx = pos / kChunkSize, within = pos % kChunkSize;
        uint64_t count = std::min(end - pos, kChunkSize - within);
        char* dst = out + (pos - offset);
        std::memset(dst, 0, count);
        auto committed = f.chunks.find(idx);
        uint64_t need = pos < f.keep ? std::min(count, f.keep - pos) : 0;
        if (committed != f.chunks.end() && within < committed->second.len) {
            need = std::min(need, committed->second.len - within);
        } else {
            need = 0;
        }
        auto dirty = f.dirty.find(idx);
        if (dirty != f.dirty.end()) {
            uint64_t covered = within;
            for (const auto& [start, bytes] : dirty->second.ranges) {
                if (start > covered) break;
                covered = std::max<uint64_t>(covered, start + bytes.size());
            }
            if (covered >= within + need) need = 0;
        }
        if (need) {
            int rc = read_chunk(committed->second, within, need, dst);
            if (rc < 0) return rc;
        }
        if (dirty != f.dirty.end()) {
            for (const auto& [start, bytes] : dirty->second.ranges) {
                auto lo = std::max(within, start);
                auto hi = std::min<uint64_t>(within + count, start + bytes.size());
                if (lo < hi) std::memcpy(dst + (lo - within), bytes.data() + (lo - start), hi - lo);
            }
        }
        pos += count;
    }
    return 0;
}

int64_t FileSystem::pread(int fd, void* buf, uint64_t count, uint64_t offset) {
    auto f = file(fd);
    if (!f) return -EBADF;
    std::lock_guard<std::mutex> lock(f->mu);
    Attr seen;
    int rc = validate(*f, &seen);
    if (rc < 0) return rc;
    if ((f->flags & kOWrite) != 0) return -EBADF;
    for (;;) {
        if (offset >= f->size || count == 0) return 0;
        uint64_t end = offset + std::min(count, f->size - offset);
        int failed = read_range(*f, offset, end, static_cast<char*>(buf));
        if (failed == 0) return static_cast<int64_t>(end - offset);
        // Another client may have replaced the chunk after the layout was read, and the collector may have deleted
        // it since. The data is unreadable only if the layout is still the same.
        Attr now;
        rc = validate(*f, &now);
        if (rc < 0) return rc;
        if (now.gen == seen.gen) return failed;
        seen = now;
    }
}

int64_t FileSystem::pwrite(int fd, const void* buf, uint64_t count, uint64_t offset) {
    auto f = file(fd);
    if (!f) return -EBADF;
    if (!writable(f->flags)) return -EBADF;
    std::lock_guard<std::mutex> lock(f->mu);
    int rc = validate(*f);
    if (rc < 0) return rc;
    if (count > std::numeric_limits<uint64_t>::max() - offset) return -EINVAL;
    if (count == 0) return 0;
    // Buffer only changed ranges. No amount of buffering publishes a new layout.
    const uint64_t end = offset + count;
    const char* src = static_cast<const char*>(buf);
    for (uint64_t pos = offset; pos < end;) {
        uint64_t within = pos % kChunkSize;
        uint64_t n = std::min(end - pos, kChunkSize - within);
        f->dirty[pos / kChunkSize].write(within, src + (pos - offset), n);
        pos += n;
    }
    f->size = std::max(f->size, end);
    return static_cast<int64_t>(count);
}

int FileSystem::allocate_chunks(const OpenFile& f, const std::vector<Value>& indexes, Value& result) {
    constexpr size_t batch_limit = 64;
    std::vector<Value> placed;
    placed.reserve(indexes.size());
    for (size_t start = 0; start < indexes.size(); start += batch_limit) {
        size_t end = std::min(start + batch_limit, indexes.size());
        std::vector<Value> batch(indexes.begin() + start, indexes.begin() + end);
        Value reply;
        int status = meta_->call(kOpAlloc, {Value::B(f.session), Value::U(f.handle), Value::L(std::move(batch))}, reply);
        if (status != kStOK) return fail(status);
        if (reply.size() != end - start) return -EIO;
        for (auto& placement : reply.items) placed.push_back(std::move(placement));
    }
    result = Value::L(std::move(placed));
    return 0;
}

int FileSystem::upload_chunk(uint64_t idx, const std::string& data, const Value& placement, ChunkRef& ref,
                             int64_t deadline) {
    ref = ChunkRef();
    ref.index = idx;
    ref.id = placement[0].as_s();
    std::vector<ChainMember> chain;
    for (const auto& member : placement[1].items) {
        chain.push_back(ChainMember{member[0].as_s(), member[1].as_s()});
        ref.chain.push_back(member[0].as_s());
    }
    bool written = chunks_.write(chain, ref.id, 0, data, deadline) == lcp::kOk;
    ref.len = static_cast<uint32_t>(data.size());
    ref.crc = crc32c(0, data.data(), data.size());
    if (written && chunks_.seal(chain, ref.id, ref.len, ref.crc, deadline) == lcp::kOk) return 0;
    return now_ms() >= deadline ? -ETIMEDOUT : -EIO;
}

int FileSystem::store_chunk(const OpenFile& f, uint64_t idx, const std::string& data, ChunkRef& ref) {
    const int64_t deadline = OperationBudget::bound(meta_->deadline_ms());
    for (int attempt = 0; attempt < 4 && now_ms() < deadline; ++attempt) {
        Value result;
        int rc = allocate_chunks(f, {Value::U(idx)}, result);
        if (rc < 0) return rc;
        rc = upload_chunk(idx, data, result[0], ref, deadline);
        if (rc == 0) return 0;
        // A chain member failed; take a fresh chunk id and retry the upload.
    }
    return now_ms() >= deadline ? -ETIMEDOUT : -EIO;
}

int FileSystem::commit_draft(OpenFile& f, uint64_t generation) {
    // Shrinking within a committed chunk also produces a new, shorter replica.
    std::set<uint64_t> changed;
    for (const auto& entry : f.dirty) changed.insert(entry.first);
    if (f.keep != UINT64_MAX && f.keep % kChunkSize) {
        auto cut = f.chunks.find(f.keep / kChunkSize);
        if (cut != f.chunks.end() && cut->second.len > f.keep % kChunkSize) changed.insert(cut->first);
    }
    std::vector<Value> indexes;
    for (auto idx : changed) indexes.push_back(Value::U(idx));
    Value allocated;
    int allocation = allocate_chunks(f, indexes, allocated);
    if (allocation < 0) return allocation;
    const int64_t deadline = OperationBudget::bound(meta_->deadline_ms());
    std::vector<Value> refs;
    constexpr size_t parallel = 4;
    for (size_t start = 0; start < indexes.size(); start += parallel) {
        size_t count = std::min(parallel, indexes.size() - start);
        std::vector<std::string> bytes(count);
        std::vector<ChunkRef> stored(count);
        std::vector<std::future<int>> transfers;
        for (size_t i = 0; i < count; ++i) {
            uint64_t idx = indexes[start + i].as_u();
            uint64_t base = idx * kChunkSize;
            auto dirty = f.dirty.find(idx);
            uint64_t length = dirty == f.dirty.end() ? 0 : dirty->second.end();
            auto old = f.chunks.find(idx);
            if (old != f.chunks.end() && base < f.keep) {
                length = std::max(length, std::min<uint64_t>(old->second.len, f.keep - base));
            }
            bytes[i].resize(length);
            int rc = read_range(f, base, base + length, bytes[i].data());
            if (rc < 0) return rc;
            transfers.push_back(std::async(std::launch::async, [&, i, idx]() {
                return upload_chunk(idx, bytes[i], allocated[start + i], stored[i], deadline);
            }));
        }
        for (size_t i = 0; i < count; ++i) {
            int rc = transfers[i].get();
            if (rc < 0) rc = store_chunk(f, indexes[start + i].as_u(), bytes[i], stored[i]);
            if (rc < 0) return rc;
            refs.push_back(chunk_value(stored[i]));
        }
    }
    Value result;
    int st = meta_->call(kOpCommit,
                         {Value::B(f.session), Value::U(f.handle), Value::U(f.ino), Value::U(f.size),
                          Value::L(std::move(refs)), Value::U(f.keep), Value::U(generation)}, result);
    if (st != kStOK) return fail(st);
    // An empty receipt means another handle committed first. Its layout must
    // become the base of this draft before the server can accept it.
    return result.size() == 0 ? -EAGAIN : 0;
}

int FileSystem::flush_locked(OpenFile& f) {
    const int64_t deadline = OperationBudget::bound(meta_->deadline_ms());
    while (now_ms() < deadline) {
        Attr seen;
        int rc = validate(f, &seen);
        if (rc < 0 || !f.modified()) return rc;
        rc = commit_draft(f, seen.gen);
        if (rc == -EAGAIN) continue;
        if (rc == -EIO) {
            // A concurrent commit may have retired a base chunk during the read.
            Attr current;
            int status = validate(f, &current);
            if (status < 0) return status;
            if (current.gen != seen.gen) continue;
        }
        if (rc < 0) return rc;
        f.dirty.clear();
        f.keep = UINT64_MAX;
        return 0;
    }
    return -ETIMEDOUT;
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
    std::lock_guard<std::mutex> lock(f->mu);
    int rc = f->modified() ? flush_locked(*f) : 0;
    Value result;
    int status = meta_->call(kOpClose, {Value::B(f->session), Value::U(f->handle)}, result);
    if (status == kStTransport) {
        std::lock_guard<std::mutex> deferred(session_mu_);
        pending_closes_.emplace_back(f->session, f->handle);
    }
    return rc < 0 ? rc : fail(status);
}

int FileSystem::fstat(int fd, Attr& out) {
    auto f = file(fd);
    if (!f) return -EBADF;
    std::lock_guard<std::mutex> lock(f->mu);
    int rc = validate(*f, &out);
    if (rc < 0) return rc;
    if (f->modified()) out.size = f->size;
    return 0;
}

int FileSystem::ftruncate(int fd, uint64_t size) {
    auto f = file(fd);
    if (!f) return -EBADF;
    if (!writable(f->flags)) return -EBADF;
    std::lock_guard<std::mutex> lock(f->mu);
    int rc = validate(*f);
    if (rc < 0) return rc;
    f->keep = std::min(f->keep, size);
    f->size = size;
    auto cut = f->dirty.lower_bound(size / kChunkSize);
    if (cut != f->dirty.end() && cut->first == size / kChunkSize) {
        cut->second.truncate(size % kChunkSize);
        if (!cut->second.ranges.empty()) ++cut;
    }
    f->dirty.erase(cut, f->dirty.end());
    return 0;
}

}  // namespace lattice
