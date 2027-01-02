/*
 * Snapshot the bytes covered by successful libc flushes on the power-loss
 * volume. Container termination can interrupt a copy. Only a complete image
 * replaces the previous one, and the marker follows the inode across renames.
 */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <string.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/xattr.h>
#include <unistd.h>

#ifndef VOLUME_ROOT
#define VOLUME_ROOT "/data"
#endif
#ifndef IMAGE_ROOT
#define IMAGE_ROOT "/s8/snapshots"
#endif
#define MARKER "user.infracraftbench.durable-image"

static int copy_bytes(int from, int to, off_t left) {
    // Let the filesystem share extents where possible. Some bind mounts
    // do not support copy_file_range, even on a single host.
    while (left > 0) {
        ssize_t n = copy_file_range(from, NULL, to, NULL, (size_t)left, 0);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) break;
        left -= n;
    }
    char buf[65536];
    while (left > 0) {
        size_t want = left > (off_t)sizeof(buf) ? sizeof(buf) : (size_t)left;
        ssize_t n = read(from, buf, want);
        if (n < 0 && errno == EINTR) continue;
        if (n == 0) errno = EIO;
        if (n <= 0) return -1;
        for (ssize_t pos = 0; pos < n;) {
            ssize_t written = write(to, buf + pos, n - pos);
            if (written < 0 && errno == EINTR) continue;
            if (written <= 0) return -1;
            pos += written;
        }
        left -= n;
    }
    return 0;
}

static int flush(int fd, long operation) {
    char proc_path[64], path[4096];
    snprintf(proc_path, sizeof(proc_path), "/proc/self/fd/%d", fd);
    ssize_t count = readlink(proc_path, path, sizeof(path));
    static const char prefix[] = VOLUME_ROOT "/";
    if (count < (ssize_t)sizeof(prefix) - 1 || memcmp(path, prefix, sizeof(prefix) - 1))
        return syscall(operation, fd);

    struct stat status;
    if (fstat(fd, &status) != 0) return -1;
    if (!S_ISREG(status.st_mode)) return syscall(operation, fd);

    // Serialize flushes of the same inode without changing application locks.
    unsigned long long ino = status.st_ino;
    char lock_name[64], image[64], previous[64];
    snprintf(lock_name, sizeof(lock_name), ".lock-%llu", ino % 64);
    int dir = open(IMAGE_ROOT, O_RDONLY | O_CLOEXEC | O_DIRECTORY);
    if (dir < 0) return -1;
    int lock = openat(dir, lock_name, O_CREAT | O_RDWR | O_CLOEXEC | O_NOFOLLOW, 0600);
    int from = -1, to = -1, result = -1;
    if (lock < 0 || flock(lock, LOCK_EX) != 0) goto done;
    // Only the xattr switches generations. A cut during any copy or
    // before a successful marker update leaves the prior image selected.
    char current = '0';
    ssize_t marked = fgetxattr(fd, MARKER, &current, 1);
    if (marked < 0 && errno != ENODATA) goto done;
    char next = current == '0' ? '1' : '0';
    snprintf(image, sizeof(image), "%llu.%c", ino, next);
    snprintf(previous, sizeof(previous), "%llu.%c", ino, current == '0' ? '0' : '1');
    // An append-only descriptor cannot be read directly. Reopen this inode
    // with a separate file offset and leave the caller's position untouched.
    from = open(proc_path, O_RDONLY | O_CLOEXEC);
    if (from < 0 || fstat(from, &status) != 0) goto done;
    to = openat(dir, image, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC | O_NOFOLLOW, 0600);
    if (to < 0 || copy_bytes(from, to, status.st_size) || syscall(operation, fd)) goto done;
    result = fsetxattr(fd, MARKER, &next, 1, 0);
    if (result == 0) unlinkat(dir, previous, 0);
done:
    {
        int saved = errno;
        if (to >= 0) {
            if (result != 0) unlinkat(dir, image, 0);
            close(to);
        }
        if (from >= 0) close(from);
        if (lock >= 0) close(lock);
        close(dir);
        errno = saved;
    }
    return result;
}

int fsync(int fd) {
    return flush(fd, SYS_fsync);
}

int fdatasync(int fd) {
    return flush(fd, SYS_fdatasync);
}
