/* INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 */
/*
 * Lattice FS client C ABI, interface card version 2 (lattice-abi-v2).
 *
 * This header is the normative target ABI. The legacy library in client/ ships
 * version 1, which lacks the functions marked "v2". Existing v1 signatures keep
 * their meaning. All functions are thread-safe for distinct handles; one
 * lattice_fs may be shared by threads.
 *
 * Return convention: >= 0 on success, -errno (Linux x86-64 numbers, errno.md)
 * on failure. The thread-local errno is never the error channel.
 * All sizes, offsets and inode numbers are 64-bit. Times are int64 nanoseconds
 * since the Unix epoch taken from the metadata service clock.
 */
#ifndef LATTICE_H
#define LATTICE_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define LATTICE_ABI_VERSION 2

typedef struct lattice_fs lattice_fs;

#define LATTICE_TYPE_FILE 1u
#define LATTICE_TYPE_DIR 2u

/* open() flags; exactly one access mode plus optional modifiers. */
#define LATTICE_O_RDONLY 0x0
#define LATTICE_O_WRONLY 0x1
#define LATTICE_O_RDWR 0x2
#define LATTICE_O_CREAT 0x40
#define LATTICE_O_TRUNC 0x200

typedef struct lattice_attr {
    uint64_t ino;
    uint32_t type;      /* LATTICE_TYPE_FILE or LATTICE_TYPE_DIR */
    uint32_t mode;      /* permission bits only; not enforced in this task */
    uint64_t nlink;
    uint64_t size;      /* bytes */
    int64_t mtime_ns;
    int64_t ctime_ns;
} lattice_attr;

typedef struct lattice_fsinfo {      /* v2 */
    uint64_t capacity_bytes;         /* sum of chunk volume capacities */
    uint64_t physical_used_bytes;    /* bytes of all files on all chunk volumes */
    uint64_t logical_bytes;          /* sum of sizes of all live regular files */
    uint64_t reclaimable_bytes;      /* physical bytes awaiting reclamation */
    uint64_t files;                  /* live regular files (inodes, not links) */
} lattice_fsinfo;

/* Return non-zero from the callback to stop iteration early (result 0). */
typedef int (*lattice_dirent_cb)(void *ctx, const char *name, uint64_t ino, uint32_t type);

/*
 * spec: "meta=H:P,H:P,...;chunk=ID@H:P,...;client=NAME;deadline_ms=N;lease_ms=N"
 * Unknown keys are ignored. Opens a session (sessions.md).
 */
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

/* Handles are small non-negative ints, unique per lattice_fs. */
int lattice_open(lattice_fs *fs, const char *path, int flags, uint32_t mode, int *fd_out);
int lattice_close(lattice_fs *fs, int fd);
int64_t lattice_pread(lattice_fs *fs, int fd, void *buf, uint64_t count, uint64_t offset);
int64_t lattice_pwrite(lattice_fs *fs, int fd, const void *buf, uint64_t count, uint64_t offset);
int lattice_fsync(lattice_fs *fs, int fd);
int lattice_fstat(lattice_fs *fs, int fd, lattice_attr *st);
int lattice_ftruncate(lattice_fs *fs, int fd, uint64_t size);

/* v2: staging and publication (publish.md). stage_path receives a NUL-terminated
 * path; -ERANGE is not used: a buffer shorter than 128 bytes returns -EINVAL. */
int lattice_stage(lattice_fs *fs, const char *parent, const char *name,
                  char *stage_path, size_t stage_path_len);
/* v2: atomically reflink a public file into a live stage (publish.md).
 * On success, store the new inode number if ino_out is non-NULL. */
int lattice_clone(lattice_fs *fs, const char *src, const char *dst, uint64_t *ino_out);
int lattice_publish(lattice_fs *fs, const char *stage_path, const char *manifest_json,
                    const char *token);
int lattice_statfs(lattice_fs *fs, lattice_fsinfo *out);   /* v2 */

#ifdef __cplusplus
}
#endif
#endif /* LATTICE_H */
