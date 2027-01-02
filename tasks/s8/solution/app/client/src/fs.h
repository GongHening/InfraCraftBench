// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// liblattice core: path resolution, sessions, file handles and chunk I/O.
#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "chunkio.h"
#include "lmp.h"

namespace lattice {

constexpr uint64_t kChunkSize = 4194304;

// Access modes of lattice.h. The metadata server evaluates the other open flags.
constexpr int kOWrite = 0x1;
constexpr int kORdwr = 0x2;

struct Attr {
    uint64_t ino = 0;
    uint32_t type = 0;
    uint32_t mode = 0;
    uint64_t nlink = 0;
    uint64_t size = 0;
    int64_t mtime_ns = 0;
    int64_t ctime_ns = 0;
    uint32_t chunk_kib = 4096;
    uint64_t gen = 0;
};

struct ChunkRef {
    uint64_t index = 0;
    std::string id;
    uint32_t len = 0;
    uint32_t crc = 0;
    std::vector<std::string> chain;
};

struct DirEntry {
    std::string name;
    uint64_t ino = 0;
    uint32_t type = 0;
};

// Non-overlapping byte ranges written through this handle. A partial write
// must never pin the rest of a chunk to an earlier committed version.
struct Patches {
    std::map<uint64_t, std::string> ranges;
    void write(uint64_t offset, const char* bytes, uint64_t count);
    void truncate(uint64_t length);
    uint64_t end() const;
};

struct OpenFile {
    std::string session;
    std::mutex mu;
    uint64_t ino = 0;
    uint64_t handle = 0;
    int flags = 0;
    uint64_t size = 0;
    std::map<uint64_t, ChunkRef> chunks;   // committed layout
    std::map<uint64_t, Patches> dirty;
    uint64_t keep = UINT64_MAX;  // lowest pending truncate, even after re-extension
    bool modified() const { return !dirty.empty() || keep != UINT64_MAX; }
};

class FileSystem {
public:
    static int connect(const std::string& spec, std::unique_ptr<FileSystem>& out);
    ~FileSystem();
    FileSystem(const FileSystem&) = delete;
    FileSystem& operator=(const FileSystem&) = delete;

    int mkdir(const std::string& path, uint32_t mode, uint64_t* ino);
    int create(const std::string& path, uint32_t mode, uint64_t* ino);
    int unlink(const std::string& path);
    int rmdir(const std::string& path);
    int rename(const std::string& src, const std::string& dst);
    int link(const std::string& src, const std::string& dst);
    int stat(const std::string& path, Attr& out);
    int statfs(uint64_t (&info)[5]);
    int stage(const std::string& parent, const std::string& name, std::string& path);
    int clone(const std::string& src, const std::string& dst, uint64_t* ino);
    int publish(const std::string& path, const std::string& manifest, const std::string& token);
    int readdir(const std::string& path, std::vector<DirEntry>& out);

    int open(const std::string& path, int flags, uint32_t mode, int* fd);
    int close(int fd);
    int64_t pread(int fd, void* buf, uint64_t count, uint64_t offset);
    int64_t pwrite(int fd, const void* buf, uint64_t count, uint64_t offset);
    int fsync(int fd);
    int fstat(int fd, Attr& out);
    int ftruncate(int fd, uint64_t size);

    int64_t deadline_ms() const { return meta_->deadline_ms(); }

private:
    FileSystem(std::vector<std::string> meta, std::map<std::string, std::string> chunk_addrs, std::string client, int64_t deadline);

    int open_session();
    std::string session();
    void keepalive_loop();

    int path_call(uint16_t op, const std::string& path, const std::vector<Value>& extra, Value& result);
    int make_entry(const std::string& path, uint32_t mode, uint64_t* ino, uint16_t op);

    std::shared_ptr<OpenFile> file(int fd);
    int validate(OpenFile& file, Attr* out = nullptr);
    int read_chunk(const ChunkRef& ref, uint64_t within, uint64_t n, char* dst);
    int read_range(const OpenFile& f, uint64_t offset, uint64_t end, char* out);
    int allocate_chunks(const OpenFile& f, const std::vector<Value>& indexes, Value& result);
    int upload_chunk(uint64_t idx, const std::string& data, const Value& placement, ChunkRef& ref, int64_t deadline);
    int store_chunk(const OpenFile& f, uint64_t idx, const std::string& data, ChunkRef& ref);
    void retry_closes();
    int flush_locked(OpenFile& f);
    int commit_draft(OpenFile& f, uint64_t generation);
    std::string chunk_addr(const std::string& node);

    std::unique_ptr<MetaClient> meta_;
    ChunkClient chunks_;
    std::map<std::string, std::string> chunk_addrs_;
    std::string client_;

    std::mutex session_mu_;
    std::string session_;
    std::vector<std::pair<std::string, uint64_t>> pending_closes_;
    std::atomic<int64_t> renew_interval_ms_{2000};

    std::mutex files_mu_;
    std::map<int, std::shared_ptr<OpenFile>> files_;
    int next_fd_ = 3;

    std::mutex stop_mu_;
    std::condition_variable stop_cv_;
    bool stopping_ = false;

    std::thread keepalive_;
};

}  // namespace lattice
