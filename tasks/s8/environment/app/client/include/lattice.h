/* INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 */
/*
 * liblattice C ABI, version 1.
 *
 * Every function returns >= 0 on success and a negative errno on failure.
 * Sizes and offsets are 64-bit; times are nanoseconds since the Unix epoch.
 */
#ifndef LATTICE_H
#define LATTICE_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define LATTICE_ABI_VERSION 1

typedef struct lattice_fs lattice_fs;

#define LATTICE_TYPE_FILE 1u
#define LATTICE_TYPE_DIR 2u

#define LATTICE_O_RDONLY 0x0
#define LATTICE_O_WRONLY 0x1
#define LATTICE_O_RDWR 0x2
#define LATTICE_O_CREAT 0x40
#define LATTICE_O_TRUNC 0x200

typedef struct lattice_attr {
    uint64_t ino;
    uint32_t type;
    uint32_t mode;
    uint64_t nlink;
    uint64_t size;
    int64_t mtime_ns;
    int64_t ctime_ns;
} lattice_attr;

typedef int (*lattice_dirent_cb)(void *ctx, const char *name, uint64_t ino, uint32_t type);

/* spec: "meta=H:P,H:P;chunk=ID@H:P,...;client=NAME" */
int lattice_connect(const char *spec, lattice_fs **out);
void lattice_disconnect(lattice_fs *fs);
const char *lattice_version(void);

int lattice_mkdir(lattice_fs *fs, const char *path, uint32_t mode, uint64_t *ino_out);
int lattice_create(lattice_fs *fs, const char *path, uint32_t mode, uint64_t *ino_out);
int lattice_unlink(lattice_fs *fs, const char *path);
int lattice_rmdir(lattice_fs *fs, const char *path);
int lattice_rename(lattice_fs *fs, const char *src, const char *dst);
int lattice_link(lattice_fs *fs, const char *src, const char *dst);
int lattice_stat(lattice_fs *fs, const char *path, lattice_attr *st);
int lattice_readdir(lattice_fs *fs, const char *path, lattice_dirent_cb cb, void *ctx);

int lattice_open(lattice_fs *fs, const char *path, int flags, uint32_t mode, int *fd_out);
int lattice_close(lattice_fs *fs, int fd);
int64_t lattice_pread(lattice_fs *fs, int fd, void *buf, uint64_t count, uint64_t offset);
int64_t lattice_pwrite(lattice_fs *fs, int fd, const void *buf, uint64_t count, uint64_t offset);
int lattice_fsync(lattice_fs *fs, int fd);
int lattice_fstat(lattice_fs *fs, int fd, lattice_attr *st);
int lattice_ftruncate(lattice_fs *fs, int fd, uint64_t size);

#ifdef __cplusplus
}
#endif
#endif /* LATTICE_H */
