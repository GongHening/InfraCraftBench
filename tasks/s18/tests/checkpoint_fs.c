/* INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
 * Linux checkpoint filesystem. The grader retains the backing directory and
 * the callback. Nodes get only the FUSE mount. No links or special files.
 */
#define _GNU_SOURCE
#define FUSE_USE_VERSION 31
#include <fuse3/fuse.h>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include "shared_paths.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/statvfs.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

typedef int (*observe_fn)(pid_t, uid_t, const char *, const char *, const char *, long, off_t);
struct device {
    int root;
    struct fuse *fs;
    observe_fn observe;
};

static struct device *device(void) { return fuse_get_context()->private_data; }

static int observe_at(const char *op, const char *path, const char *other, long size, off_t offset) {
    struct fuse_context *ctx = fuse_get_context();
    return device()->observe(ctx->pid, ctx->uid, op, path, other, size, offset);
}

static int observe(const char *op, const char *path, const char *other, long size) {
    return observe_at(op, path, other, size, 0);
}

static int attributes(const char *path, struct stat *st, struct fuse_file_info *fi) {
    int fd = fi ? (int)fi->fh : beneath(device()->root, path, O_PATH, 0);
    if (fd < 0) return -errno;
    int rc = fstat(fd, st) < 0 ? -errno : 0;
    if (!fi) close(fd);
    if (rc) return rc;
    st->st_uid = st->st_gid = 65534;
    if (imported(path)) st->st_mode &= ~0222;
    return 0;
}

static int open_file(const char *path, mode_t mode, struct fuse_file_info *fi, int creating) {
    int flags = fi->flags | (creating ? O_CREAT : 0);
    if (!writable(path) && (flags & (O_CREAT | O_TRUNC | O_ACCMODE))) return -EROFS;
    int fd = beneath(device()->root, path, flags & ~O_DIRECT, mode & 0777);
    if (fd < 0) return -errno;
    fi->fh = fd;
    fi->direct_io = 1;  /* no page-cache reads or writeback under a different PID */
    return 0;
}

static int open_existing(const char *p, struct fuse_file_info *fi) { return open_file(p, 0, fi, 0); }
static int create(const char *p, mode_t m, struct fuse_file_info *fi) {
    int rc = open_file(p, m, fi, 1);
    if (rc) return rc;
    rc = observe("create", p, NULL, 0);
    if (rc) close(fi->fh);
    return rc;
}
static int release(const char *p, struct fuse_file_info *fi) { return close(fi->fh) < 0 ? -errno : 0; }

static int read_file(const char *path, char *buf, size_t count, off_t off, struct fuse_file_info *fi) {
    int rc = observe("before-read", path, NULL, 0);
    if (rc) return rc;
    ssize_t n = pread(fi->fh, buf, count, off);
    if (n <= 0) return n < 0 ? -errno : 0;
    rc = observe("read", path, NULL, n);
    return rc ? rc : (int)n;
}

static int write_file(const char *path, const char *buf, size_t count, off_t off, struct fuse_file_info *fi) {
    if (!writable(path)) return -EROFS;
    int rc = observe("before-write", path, NULL, 0);
    if (rc) return rc;
    ssize_t n = pwrite(fi->fh, buf, count, off);
    if (n <= 0) return n < 0 ? -errno : 0;
    rc = observe_at("write", path, NULL, n, off);
    return rc ? rc : (int)n;
}

static int sync_file(const char *path, int data, struct fuse_file_info *fi) {
    int rc = observe("before-fsync", path, NULL, 0);
    if (rc) return rc;
    if ((data ? fdatasync(fi->fh) : fsync(fi->fh)) < 0) return -errno;
    return observe("fsync", path, NULL, 0);
}

static int resize_file(const char *path, off_t size, struct fuse_file_info *fi) {
    if (!writable(path)) return -EROFS;
    int fd = fi ? (int)fi->fh : beneath(device()->root, path, O_WRONLY, 0);
    if (fd < 0) return -errno;
    int rc = ftruncate(fd, size) < 0 ? -errno : 0;
    if (!fi) close(fd);
    return rc ? rc : observe("truncate", path, NULL, size);
}

static int open_dir(const char *path, struct fuse_file_info *fi) {
    int fd = beneath(device()->root, path, O_RDONLY | O_DIRECTORY, 0);
    if (fd < 0) return -errno;
    fi->fh = fd;
    return 0;
}

static int list_dir(const char *p, void *buf, fuse_fill_dir_t fill, off_t off,
                    struct fuse_file_info *fi, enum fuse_readdir_flags flags) {
    int fd = openat(fi->fh, ".", O_DIRECTORY | O_RDONLY | O_CLOEXEC);
    if (fd < 0) return -errno;
    DIR *dir = fdopendir(fd);
    if (!dir) { int err = -errno; close(fd); return err; }
    struct dirent *entry;
    errno = 0;
    while ((entry = readdir(dir))) {
        if (fill(buf, entry->d_name, NULL, 0, 0)) break;
        errno = 0;
    }
    int rc = -errno;
    closedir(dir);
    return rc;
}

static int make_dir(const char *p, mode_t mode) {
    const char *name;
    struct timespec asked;
    int fd = parent_fd(device()->root, p, &name);
    if (fd < 0) return fd;
    clock_gettime(CLOCK_MONOTONIC, &asked);
    int rc = mkdirat(fd, name, mode & 0777) < 0 ? -errno : 0;
    close(fd);
    /* Another node can sync the parent before this is journaled, so the journal gets the time before the call. */
    return rc ? rc : observe("mkdir", p, NULL, asked.tv_sec * 1000000000L + asked.tv_nsec);
}

static int remove_entry(const char *p, int flags) {
    const char *name;
    int fd = parent_fd(device()->root, p, &name);
    if (fd < 0) return fd;
    int rc = unlinkat(fd, name, flags) < 0 ? -errno : 0;
    close(fd);
    return rc;
}
static int remove_file(const char *p) {
    int rc = remove_entry(p, 0);
    /* libfuse renames a file that is still open and removes that name at the last close, without a client. */
    return rc || strstr(p, "/.fuse_hidden") ? rc : observe("unlink", p, NULL, 0);
}
static int remove_dir(const char *p) { return remove_entry(p, AT_REMOVEDIR); }

static int move(const char *src, const char *dst, unsigned int flags) {
    const char *a, *b;
    int old = parent_fd(device()->root, src, &a);
    if (old < 0) return old;
    int new = parent_fd(device()->root, dst, &b);
    int rc = new;
    if (new >= 0) {
        rc = renameat2(old, a, new, b, flags) < 0 ? -errno : 0;
        close(new);
    }
    close(old);
    return rc ? rc : observe("rename", src, dst, 0);
}

static int space(const char *path, struct statvfs *s) {
    return fstatvfs(device()->root, s) < 0 ? -errno : 0;
}

static const struct fuse_operations ops = {
    .getattr = attributes, .open = open_existing, .create = create, .release = release,
    .read = read_file, .write = write_file, .truncate = resize_file, .fsync = sync_file,
    .opendir = open_dir, .readdir = list_dir, .releasedir = release, .fsyncdir = sync_file,
    .mkdir = make_dir, .rmdir = remove_dir, .unlink = remove_file, .rename = move, .statfs = space,
};

struct device *checkpoint_mount(const char *backing, const char *target, observe_fn callback) {
    char *argv[] = {"s18", "-o", "allow_other,default_permissions,nodev,nosuid,noexec,"
                    "attr_timeout=0,entry_timeout=0,negative_timeout=0"};
    struct fuse_args args = FUSE_ARGS_INIT(3, argv);
    struct device *d = calloc(1, sizeof(*d));
    if (!d) return NULL;
    d->root = open(backing, O_DIRECTORY | O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    d->observe = callback;
    if (d->root >= 0) d->fs = fuse_new(&args, &ops, sizeof(ops), d);
    fuse_opt_free_args(&args);
    if (d->fs && fuse_mount(d->fs, target) == 0) return d;
    if (d->fs) fuse_destroy(d->fs);
    if (d->root >= 0) close(d->root);
    free(d);
    return NULL;
}

int checkpoint_loop(struct device *d) { return fuse_loop_mt(d->fs, 0); }
void checkpoint_stop(struct device *d) { fuse_exit(d->fs); fuse_unmount(d->fs); }
void checkpoint_free(struct device *d) { fuse_destroy(d->fs); close(d->root); free(d); }
