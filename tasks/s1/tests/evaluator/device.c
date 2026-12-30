/* Evaluator-owned POSIX virtual disk. Control and receiver are outside the
 * participant namespace. Successful calls still execute real POSIX I/O. */
#define _GNU_SOURCE
#include <errno.h>
#include <dlfcn.h>
#include <fcntl.h>
#include <limits.h>
#include <stdint.h>
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/un.h>
#include <time.h>
#include <unistd.h>

struct event {
    uint64_t start, finish;
    int64_t result;
    uint32_t op, delay_ms, flags, tid;
    uint64_t wal, extent, key;
};
static uint64_t now(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000 + ts.tv_nsec;
}

static struct sockaddr_un output = {.sun_family=AF_UNIX, .sun_path="/virtual-disk/events.sock"};
static int sink = -1;
static int control = -1;
static _Thread_local uint64_t lookup_key;

/* Label actual POSIX reads made inside a RocksDB lookup. The trusted scorer
 * selects keys associated with foreground reads after observing the run. */
char *rocksdb_get(void *db, const void *options, const char *key, size_t key_len,
                  size_t *value_len, char **error) {
    typedef char *(*get_fn)(void *, const void *, const char *, size_t, size_t *, char **);
    get_fn lookup = (get_fn)dlsym(RTLD_NEXT, "rocksdb_get");
    uint64_t previous = lookup_key;
    if (key_len == 67 && !memcmp(key, "kv/", 3)) {
        uint64_t hash = UINT64_C(14695981039346656037);
        for (size_t i = 0; i < key_len; ++i)
            hash = (hash ^ (uint8_t)key[i]) * UINT64_C(1099511628211);
        lookup_key = hash;
    } else {
        lookup_key = 0;
    }
    char *result = lookup(db, options, key, key_len, value_len, error);
    lookup_key = previous;
    return result;
}

__attribute__((constructor))
static void initialize(void) {
    control = open("/virtual-disk/delays", O_RDONLY | O_CLOEXEC);
    if (control >= 0)
        sink = socket(AF_UNIX, SOCK_DGRAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0);
}

static struct event begin(int fd, uint32_t op) {
    struct event e = {0};
    if (sink < 0) return e;
    int saved = errno;
    char link[64], path[PATH_MAX];
    snprintf(link, sizeof(link), "/proc/self/fd/%d", fd);
    ssize_t n = readlink(link, path, sizeof(path)-1);
    if (n > 6 && !memcmp(path, "/data/", 6)) {
        path[n] = 0;
        e.op = op;
        e.tid = syscall(SYS_gettid);
        e.key = lookup_key;
        e.flags = !strcmp(path, "/data/.device-health") ? 1 : 0;
        /* Payload-file I/O in the memory-backed device has no raw block layer. */
        if (n > 10 && !strcmp(path + n - 4, ".sst")) e.flags |= 2;
        if (op == 2) {
            char *suffix;
            const char *name = path + 6;
            uint64_t number = strtoull(name, &suffix, 10);
            if (suffix != name && !strcmp(suffix, ".log")) e.wal = number;
        }
        /* One octal digit: reads are slow with bit 0, writes with bit 1, flushes with bit 2. */
        uint8_t mode = 0;
        if (syscall(SYS_pread64, control, &mode, 1, 0) == 1 && mode >= '0' && mode <= '7'
                && (((mode - '0') >> op) & 1))
            e.delay_ms = op == 2 ? 250 : 80;
        e.start = now();
        if (e.delay_ms) {
            struct timespec wait = {0, 1000000 * e.delay_ms};
            while (nanosleep(&wait, &wait) != 0 && errno == EINTR) {}
        }
    }
    errno = saved;
    return e;
}

static void end(struct event *e, int64_t result, int fd) {
    if (!e->start) return;
    int saved = errno;
    e->finish = now();
    e->result = result;
    if (e->wal && result == 0) {
        struct stat st;
        /* RocksDB serializes WAL append and sync. The logical file size
         * includes valid appends made using either write or pwrite. */
        if (fstat(fd, &st) < 0 || st.st_size < 0) e->wal = 0;
        else e->extent = (uint64_t)st.st_size;
    }
    /* A lost record of a WAL sync would make the crash projection drop durable
     * bytes. Wait for a stalled receiver, for 2 s at most. */
    const unsigned attempts = e->wal ? 2000 : e->op == 2 ? 5 : 1;
    for (unsigned attempt = 0; attempt < attempts; attempt++) {
        if (sendto(sink, e, sizeof(*e), MSG_DONTWAIT | MSG_NOSIGNAL,
                   (struct sockaddr *)&output, sizeof(output)) >= 0) break;
        if (errno != EAGAIN && errno != ENOBUFS) break;
        if (attempts > 1) {
            struct timespec retry = {0, 1000000};
            nanosleep(&retry, NULL);
        }
    }
    errno = saved;
}

#define RUN(type, op, ...) \
    struct event e = begin(fd, op); \
    type result = syscall(__VA_ARGS__); \
    end(&e, result, fd); \
    return result

ssize_t pread(int fd, void *b, size_t n, off_t o) { RUN(ssize_t, 0, SYS_pread64, fd,b,n,o); }
ssize_t pread64(int fd, void *b, size_t n, off64_t o) { return pread(fd,b,n,o); }
ssize_t read(int fd, void *b, size_t n) { RUN(ssize_t, 0, SYS_read, fd,b,n); }
ssize_t pwrite(int fd, const void *b, size_t n, off_t o) { RUN(ssize_t, 1, SYS_pwrite64, fd,b,n,o); }
ssize_t pwrite64(int fd, const void *b, size_t n, off64_t o) { return pwrite(fd,b,n,o); }
ssize_t write(int fd, const void *b, size_t n) { RUN(ssize_t, 1, SYS_write, fd,b,n); }
int fsync(int fd) { RUN(int, 2, SYS_fsync, fd); }
int fdatasync(int fd) { RUN(int, 2, SYS_fdatasync, fd); }
