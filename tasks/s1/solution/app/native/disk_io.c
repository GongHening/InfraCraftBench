// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#define _GNU_SOURCE
#include <errno.h>
#include <dlfcn.h>
#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

/* The dynamically linked RocksDB POSIX environment issues these calls even on
 * background flush and compaction threads. Observe duration around the actual
 * syscall. Select only open files beneath this node's private data directory. */
static char directory[PATH_MAX];
static size_t directory_len;
static atomic_int attached;
static pthread_mutex_t mu = PTHREAD_MUTEX_INITIALIZER;
enum { OPS = 3, LIMITS = 8, DETAIL = 32 };
struct sample { uint64_t count, ns, buckets[LIMITS], detail[DETAIL]; };
static struct sample samples[OPS];
static const uint64_t edge[LIMITS] = {
    1000000, 5000000, 10000000, 50000000, 100000000, 500000000, 1000000000, 5000000000ULL
};

int s1_monitor_attach(const char *path) {
    if (!realpath(path, directory)) return -1;
    directory_len = strlen(directory);
    atomic_store(&attached, 1);
    return 0;
}

static int selected(int fd) {
    if (!atomic_load(&attached)) return 0;
    int saved = errno;
    char fdpath[64], path[PATH_MAX];
    snprintf(fdpath, sizeof(fdpath), "/proc/self/fd/%d", fd);
    ssize_t n = readlink(fdpath, path, sizeof(path));
    errno = saved;
    return n > (ssize_t)directory_len && !memcmp(path, directory, directory_len)
        && path[directory_len] == '/';
}

static uint64_t now_ns(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (uint64_t)t.tv_sec * 1000000000ULL + t.tv_nsec;
}

static void observe(int op, uint64_t start) {
    if (!start) return;
    int saved = errno;
    uint64_t duration = now_ns() - start;
    unsigned bin = 0;
    while (bin < DETAIL - 1 && duration > (1000ULL << bin)) bin++;
    pthread_mutex_lock(&mu);
    struct sample *s = &samples[op];
    s->count++;
    s->ns += duration;
    s->detail[bin]++;
    for (int i = 0; i < LIMITS; i++) s->buckets[i] += duration <= edge[i];
    pthread_mutex_unlock(&mu);
    errno = saved;
}

/* The next POSIX implementation can be an evaluator-provided virtual disk. */
#define CALL(name, type, ...) (((type)dlsym(RTLD_NEXT, #name))(__VA_ARGS__))
#define START() uint64_t start = selected(fd) ? now_ns() : 0
ssize_t pread(int fd, void *b, size_t n, off_t off) {
    START(); ssize_t rv = CALL(pread, ssize_t (*)(int, void *, size_t, off_t), fd,b,n,off); observe(0,start); return rv;
}
ssize_t pread64(int fd, void *b, size_t n, off64_t off) { return pread(fd,b,n,off); }
ssize_t read(int fd, void *b, size_t n) {
    START(); ssize_t rv = CALL(read, ssize_t (*)(int, void *, size_t), fd,b,n); observe(0,start); return rv;
}
ssize_t pwrite(int fd, const void *b, size_t n, off_t off) {
    START(); ssize_t rv = CALL(pwrite, ssize_t (*)(int, const void *, size_t, off_t), fd,b,n,off); observe(1,start); return rv;
}
ssize_t pwrite64(int fd, const void *b, size_t n, off64_t off) { return pwrite(fd,b,n,off); }
ssize_t write(int fd, const void *b, size_t n) {
    START(); ssize_t rv = CALL(write, ssize_t (*)(int, const void *, size_t), fd,b,n); observe(1,start); return rv;
}
int fsync(int fd) { START(); int rv = CALL(fsync, int (*)(int), fd); observe(2,start); return rv; }
int fdatasync(int fd) { START(); int rv = CALL(fdatasync, int (*)(int), fd); observe(2,start); return rv; }

void s1_monitor_snapshot(void *dest) {
    pthread_mutex_lock(&mu);
    memcpy(dest, samples, sizeof(samples));
    pthread_mutex_unlock(&mu);
}

int s1_probe_io(int fd) {
    void *block;
    if (posix_memalign(&block,4096,4096)) return -1;
    memset(block, (int)now_ns(), 4096);
    int ok = pwrite(fd,block,4096,0) == 4096 && fdatasync(fd) == 0 && pread(fd,block,4096,0) == 4096;
    free(block);
    return ok ? 0 : -1;
}
