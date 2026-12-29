// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// C ABI of liblattice. Errors are returned as negative errno values.
#include <cerrno>
#include <cstring>
#include <memory>
#include <new>
#include <string>
#include <vector>

#include "../include/lattice.h"
#include "fs.h"

struct lattice_fs {
    std::unique_ptr<lattice::FileSystem> impl;
};

namespace {

template <typename F>
auto guarded(lattice_fs* fs, F&& body) -> decltype(body()) {
    try {
        lattice::OperationBudget budget(fs ? fs->impl->deadline_ms() : 0);
        return body();
    } catch (const std::bad_alloc&) {
        return -ENOMEM;
    } catch (...) {
        return -EIO;
    }
}

void fill(lattice_attr* st, const lattice::Attr& a) {
    st->ino = a.ino;
    st->type = a.type;
    st->mode = a.mode;
    st->nlink = a.nlink;
    st->size = a.size;
    st->mtime_ns = a.mtime_ns;
    st->ctime_ns = a.ctime_ns;
}

}  // namespace

extern "C" {

int lattice_connect(const char* spec, lattice_fs** out) {
    if (spec == nullptr || out == nullptr) return -EINVAL;
    return guarded(nullptr, [&]() -> int {
        std::unique_ptr<lattice::FileSystem> fs;
        int rc = lattice::FileSystem::connect(spec, fs);
        if (rc < 0) return rc;
        *out = new lattice_fs{std::move(fs)};
        return 0;
    });
}

void lattice_disconnect(lattice_fs* fs) { delete fs; }

const char* lattice_version(void) { return "liblattice 0.9.3 (abi 2)"; }

int lattice_mkdir(lattice_fs* fs, const char* path, uint32_t mode, uint64_t* ino_out) {
    if (fs == nullptr || path == nullptr) return -EINVAL;
    return guarded(fs, [&]() { return fs->impl->mkdir(path, mode, ino_out); });
}

int lattice_create(lattice_fs* fs, const char* path, uint32_t mode, uint64_t* ino_out) {
    if (fs == nullptr || path == nullptr) return -EINVAL;
    return guarded(fs, [&]() { return fs->impl->create(path, mode, ino_out); });
}

int lattice_unlink(lattice_fs* fs, const char* path) {
    if (fs == nullptr || path == nullptr) return -EINVAL;
    return guarded(fs, [&]() { return fs->impl->unlink(path); });
}

int lattice_rmdir(lattice_fs* fs, const char* path) {
    if (fs == nullptr || path == nullptr) return -EINVAL;
    return guarded(fs, [&]() { return fs->impl->rmdir(path); });
}

int lattice_rename(lattice_fs* fs, const char* src, const char* dst) {
    if (fs == nullptr || src == nullptr || dst == nullptr) return -EINVAL;
    return guarded(fs, [&]() { return fs->impl->rename(src, dst); });
}

int lattice_link(lattice_fs* fs, const char* src, const char* dst) {
    if (fs == nullptr || src == nullptr || dst == nullptr) return -EINVAL;
    return guarded(fs, [&]() { return fs->impl->link(src, dst); });
}

int lattice_stat(lattice_fs* fs, const char* path, lattice_attr* st) {
    if (fs == nullptr || path == nullptr || st == nullptr) return -EINVAL;
    return guarded(fs, [&]() -> int {
        lattice::Attr a;
        int rc = fs->impl->stat(path, a);
        if (rc < 0) return rc;
        fill(st, a);
        return 0;
    });
}

int lattice_readdir(lattice_fs* fs, const char* path, lattice_dirent_cb cb, void* ctx) {
    if (fs == nullptr || path == nullptr || cb == nullptr) return -EINVAL;
    return guarded(fs, [&]() -> int {
        std::vector<lattice::DirEntry> entries;
        int rc = fs->impl->readdir(path, entries);
        if (rc < 0) return rc;
        for (const auto& e : entries) {
            if (cb(ctx, e.name.c_str(), e.ino, e.type) != 0) break;
        }
        return 0;
    });
}

int lattice_open(lattice_fs* fs, const char* path, int flags, uint32_t mode, int* fd_out) {
    if (fs == nullptr || path == nullptr || fd_out == nullptr) return -EINVAL;
    return guarded(fs, [&]() { return fs->impl->open(path, flags, mode, fd_out); });
}

int lattice_close(lattice_fs* fs, int fd) {
    if (fs == nullptr) return -EINVAL;
    return guarded(fs, [&]() { return fs->impl->close(fd); });
}

int64_t lattice_pread(lattice_fs* fs, int fd, void* buf, uint64_t count, uint64_t offset) {
    if (fs == nullptr || (buf == nullptr && count > 0)) return -EINVAL;
    return guarded(fs, [&]() { return fs->impl->pread(fd, buf, count, offset); });
}

int64_t lattice_pwrite(lattice_fs* fs, int fd, const void* buf, uint64_t count, uint64_t offset) {
    if (fs == nullptr || (buf == nullptr && count > 0)) return -EINVAL;
    return guarded(fs, [&]() { return fs->impl->pwrite(fd, buf, count, offset); });
}

int lattice_fsync(lattice_fs* fs, int fd) {
    if (fs == nullptr) return -EINVAL;
    return guarded(fs, [&]() { return fs->impl->fsync(fd); });
}

int lattice_fstat(lattice_fs* fs, int fd, lattice_attr* st) {
    if (fs == nullptr || st == nullptr) return -EINVAL;
    return guarded(fs, [&]() -> int {
        lattice::Attr a;
        int rc = fs->impl->fstat(fd, a);
        if (rc < 0) return rc;
        fill(st, a);
        return 0;
    });
}

int lattice_ftruncate(lattice_fs* fs, int fd, uint64_t size) {
    if (fs == nullptr) return -EINVAL;
    return guarded(fs, [&]() { return fs->impl->ftruncate(fd, size); });
}

int lattice_stage(lattice_fs* fs, const char* parent, const char* name, char* path, size_t capacity) {
    if (!fs || !parent || !name || !path || capacity < 128) return -EINVAL;
    return guarded(fs, [&]() {
        std::string stage;
        int rc = fs->impl->stage(parent, name, stage);
        if (rc < 0) return rc;
        if (stage.size() >= capacity) return -EIO;
        std::memcpy(path, stage.c_str(), stage.size() + 1);
        return 0;
    });
}

int lattice_clone(lattice_fs* fs, const char* src, const char* dst, uint64_t* ino_out) {
    if (!fs || !src || !dst) return -EINVAL;
    return guarded(fs, [&]() { return fs->impl->clone(src, dst, ino_out); });
}

int lattice_publish(lattice_fs* fs, const char* path, const char* manifest, const char* token) {
    if (!fs || !path || !manifest || !token) return -EINVAL;
    return guarded(fs, [&]() { return fs->impl->publish(path, manifest, token); });
}

int lattice_statfs(lattice_fs* fs, lattice_fsinfo* out) {
    if (!fs || !out) return -EINVAL;
    return guarded(fs, [&]() {
        uint64_t info[5];
        int rc = fs->impl->statfs(info);
        if (rc == 0) *out = lattice_fsinfo{info[0], info[1], info[2], info[3], info[4]};
        return rc;
    });
}

}  // extern "C"
