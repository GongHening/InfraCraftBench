// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// liblattice core: path resolution, sessions, file handles and chunk I/O.
#pragma once

#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "chunkio.h"
#include "lmp.h"

namespace lattice {

constexpr uint64_t kRootIno = 1;
constexpr uint32_t kTypeFile = 1;
constexpr uint32_t kTypeDir = 2;
constexpr uint64_t kChunkSize = 4194304;

constexpr int kOWrite = 0x1;
constexpr int kORdwr = 0x2;
constexpr int kOCreat = 0x40;
constexpr int kOTrunc = 0x200;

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

struct OpenFile {
    std::mutex mu;
    uint64_t ino = 0;
    uint64_t handle = 0;
    int flags = 0;
    uint64_t size = 0;
    std::map<uint64_t, ChunkRef> chunks;   // committed layout
    std::map<uint64_t, std::string> dirty;  // chunk index -> chunk bytes from offset 0
    uint64_t dirty_bytes = 0;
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
    int readdir(const std::string& path, std::vector<DirEntry>& out);

    int open(const std::string& path, int flags, uint32_t mode, int* fd);
    int close(int fd);
    int64_t pread(int fd, void* buf, uint64_t count, uint64_t offset);
    int64_t pwrite(int fd, const void* buf, uint64_t count, uint64_t offset);
    int fsync(int fd);
    int fstat(int fd, Attr& out);
    int ftruncate(int fd, uint64_t size);

    // Dentry/attribute cache lifetime; matches the FUSE attr_timeout of v0.
    static constexpr int64_t kAttrCacheMs = 1000;
    static constexpr int64_t kRenewIntervalMs = 5000;
    static constexpr uint64_t kDirtyLimit = 64ull << 20;
    static constexpr size_t kWriteSlice = 1u << 20;

private:
    struct CacheEntry {
        Attr attr;
        int64_t expires_ms = 0;
    };

    FileSystem(std::vector<std::string> meta, std::map<std::string, std::string> chunk_addrs, std::string client);

    int open_session();
    std::string session();
    void keepalive_loop();
    void flusher_loop();

    int lookup(uint64_t parent, const std::string& name, Attr& out);
    int getattr(uint64_t ino, Attr& out);
    int resolve_dir(const std::vector<std::string>& comps, size_t count, uint64_t& ino);
    int resolve_parent(const std::string& path, uint64_t& parent, std::string& name);
    void cache_put(uint64_t parent, const std::string& name, const Attr& attr);
    void invalidate(uint64_t parent, const std::string& name);
    int remove_entry(const std::string& path, uint16_t op);
    int make_entry(const std::string& path, uint32_t mode, uint64_t* ino, uint16_t op);

    std::shared_ptr<OpenFile> file(int fd);
    int dirty_chunk(OpenFile& f, uint64_t idx, std::string*& out);
    int read_chunk(const ChunkRef& ref, uint64_t within, uint64_t n, char* dst);
    int store_chunk(uint64_t ino, uint64_t idx, const std::string& data, ChunkRef& ref);
    int flush_locked(OpenFile& f);
    std::string chunk_addr(const std::string& node);

    std::unique_ptr<MetaClient> meta_;
    ChunkClient chunks_;
    std::map<std::string, std::string> chunk_addrs_;
    std::string client_;

    std::mutex session_mu_;
    std::string session_;

    std::mutex cache_mu_;
    std::map<std::string, CacheEntry> cache_;

    std::mutex files_mu_;
    std::map<int, std::shared_ptr<OpenFile>> files_;
    int next_fd_ = 3;

    std::mutex flush_mu_;
    std::condition_variable flush_cv_;
    std::deque<std::shared_ptr<OpenFile>> flush_queue_;
    bool flusher_stop_ = false;

    std::mutex stop_mu_;
    std::condition_variable stop_cv_;
    bool stopping_ = false;

    std::thread keepalive_;
    std::thread flusher_;
};

}  // namespace lattice
