/*
 * Record durable lengths for the single-host power-fault volume. A successful
 * flush advances the watermark. The evaluator rolls files back to these
 * lengths between container generations, discarding unflushed append tails.
 */
#define _GNU_SOURCE
#include <errno.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/xattr.h>
#include <unistd.h>

static int flush(int fd, long operation) {
    if (syscall(operation, fd) != 0)
        return -1;

    char proc_path[64], path[4096];
    snprintf(proc_path, sizeof(proc_path), "/proc/self/fd/%d", fd);
    ssize_t count = readlink(proc_path, path, sizeof(path));
    if (count < 6 || memcmp(path, "/data/", 6) != 0)
        return 0;

    struct stat status;
    if (fstat(fd, &status) != 0)
        return -1;
    if (!S_ISREG(status.st_mode))
        return 0;

    char size[32];
    int length = snprintf(size, sizeof(size), "%lld", (long long)status.st_size);
    return fsetxattr(fd, "user.infracraftbench.durable-length", size, (size_t)length, 0);
}

int fsync(int fd) {
    return flush(fd, SYS_fsync);
}

int fdatasync(int fd) {
    return flush(fd, SYS_fdatasync);
}
