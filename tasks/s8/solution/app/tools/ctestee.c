/* INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 */
/*
 * lattice-ctestee: LTP/1 driver over the liblattice C ABI (task/interfaces/testee.md).
 * Uses only lattice.h. One connection per process; requests are served in order.
 */
#define _GNU_SOURCE
#include <errno.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "lattice.h"

#define MAX_FIELDS 16

struct entry {
    char *name;
    uint64_t ino;
    uint32_t type;
};

struct listing {
    struct entry *items;
    size_t count;
    size_t cap;
};

static const char *errno_name(int e) {
    switch (e) {
    case EPERM: return "EPERM";
    case ENOENT: return "ENOENT";
    case EIO: return "EIO";
    case EBADF: return "EBADF";
    case EAGAIN: return "EAGAIN";
    case ENOMEM: return "ENOMEM";
    case EBUSY: return "EBUSY";
    case EEXIST: return "EEXIST";
    case ENOTDIR: return "ENOTDIR";
    case EISDIR: return "EISDIR";
    case EINVAL: return "EINVAL";
    case ENOSPC: return "ENOSPC";
    case ENAMETOOLONG: return "ENAMETOOLONG";
    case ENOSYS: return "ENOSYS";
    case ENOTEMPTY: return "ENOTEMPTY";
    case ELOOP: return "ELOOP";
    case ETIMEDOUT: return "ETIMEDOUT";
    case ESTALE: return "ESTALE";
    case ERANGE: return "ERANGE";
    default: return "EUNKNOWN";
    }
}

static int hexval(int c) {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    if (c >= 'A' && c <= 'F') return c - 'A' + 10;
    return -1;
}

/* Percent-decodes in place; returns the decoded length or -1. */
static long decode_field(char *s) {
    char *out = s;
    const char *in = s;
    while (*in) {
        if (*in == '%') {
            int hi = hexval((unsigned char)in[1]);
            int lo = hi < 0 ? -1 : hexval((unsigned char)in[2]);
            /* LTP can encode NUL. C string arguments cannot carry it. */
            if (hi < 0 || lo < 0 || (hi == 0 && lo == 0)) return -1;
            *out++ = (char)(hi * 16 + lo);
            in += 3;
        } else {
            *out++ = *in++;
        }
    }
    *out = '\0';
    return (long)(out - s);
}

static void put_field(const char *s, size_t n) {
    static const char digits[] = "0123456789ABCDEF";
    for (size_t i = 0; i < n; i++) {
        unsigned char c = (unsigned char)s[i];
        int plain = (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' ||
                    c == '_' || c == '~' || c == '/' || c == '-';
        if (plain) {
            putchar(c);
        } else {
            putchar('%');
            putchar(digits[c >> 4]);
            putchar(digits[c & 15]);
        }
    }
}

static void begin_ok(const char *id) {
    put_field(id, strlen(id));
    fputs(" ok", stdout);
}

static void reply_err(const char *id, int64_t rc) {
    int e = (int)(rc < 0 ? -rc : rc);
    put_field(id, strlen(id));
    printf(" err %s %d\n", errno_name(e), e);
}

static int parse_u64(const char *s, uint64_t *out) {
    char *end = NULL;
    if (s == NULL || *s == '\0' || *s == '-') return -1;
    errno = 0;
    unsigned long long v = strtoull(s, &end, 10);
    if (errno != 0 || *end != '\0') return -1;
    *out = (uint64_t)v;
    return 0;
}

static int collect(void *ctx, const char *name, uint64_t ino, uint32_t type) {
    struct listing *l = ctx;
    if (l->count == l->cap) {
        size_t cap = l->cap ? l->cap * 2 : 32;
        struct entry *grown = realloc(l->items, cap * sizeof *grown);
        if (grown == NULL) return 1;
        l->items = grown;
        l->cap = cap;
    }
    l->items[l->count].name = strdup(name);
    l->items[l->count].ino = ino;
    l->items[l->count].type = type;
    l->count++;
    return 0;
}

static int by_name(const void *a, const void *b) {
    return strcmp(((const struct entry *)a)->name, ((const struct entry *)b)->name);
}

static void print_stat(const char *id, const lattice_attr *st) {
    begin_ok(id);
    printf(" %" PRIu64 " %s %" PRIu64 " %" PRIu64 " %" PRId64 "\n", st->ino, st->type == LATTICE_TYPE_DIR ? "d" : "f",
           st->nlink, st->size, st->mtime_ns);
}

static int open_mode(const char *mode, int *flags, int *exclusive) {
    *exclusive = 0;
    if (strcmp(mode, "r") == 0) *flags = LATTICE_O_RDONLY;
    else if (strcmp(mode, "w") == 0) *flags = LATTICE_O_WRONLY | LATTICE_O_CREAT | LATTICE_O_TRUNC;
    else if (strcmp(mode, "rw") == 0) *flags = LATTICE_O_RDWR;
    else if (strcmp(mode, "x") == 0) {
        *flags = LATTICE_O_WRONLY;
        *exclusive = 1;
    } else return -1;
    return 0;
}

static void serve(lattice_fs *fs, char **f, int n) {
    const char *id = f[0];
    const char *op = n > 1 ? f[1] : "";
    int64_t rc = 0;
    uint64_t a = 0, b = 0;
    if (strcmp(op, "hello") == 0) {
        begin_ok(id);
        fputs(" c ", stdout);
        const char *v = lattice_version();
        put_field(v, strlen(v));
        putchar('\n');
    } else if ((strcmp(op, "mkdir") == 0 || strcmp(op, "create") == 0) && n == 3) {
        uint64_t ino = 0;
        rc = strcmp(op, "mkdir") == 0 ? lattice_mkdir(fs, f[2], 0755, &ino) : lattice_create(fs, f[2], 0644, &ino);
        if (rc < 0) reply_err(id, rc);
        else {
            begin_ok(id);
            printf(" %" PRIu64 "\n", ino);
        }
    } else if ((strcmp(op, "unlink") == 0 || strcmp(op, "rmdir") == 0) && n == 3) {
        rc = strcmp(op, "unlink") == 0 ? lattice_unlink(fs, f[2]) : lattice_rmdir(fs, f[2]);
        if (rc < 0) reply_err(id, rc);
        else {
            begin_ok(id);
            putchar('\n');
        }
    } else if ((strcmp(op, "rename") == 0 || strcmp(op, "link") == 0) && n == 4) {
        rc = strcmp(op, "rename") == 0 ? lattice_rename(fs, f[2], f[3]) : lattice_link(fs, f[2], f[3]);
        if (rc < 0) reply_err(id, rc);
        else {
            begin_ok(id);
            putchar('\n');
        }
    } else if (strcmp(op, "stat") == 0 && n == 3) {
        lattice_attr st;
        rc = lattice_stat(fs, f[2], &st);
        if (rc < 0) reply_err(id, rc);
        else print_stat(id, &st);
    } else if (strcmp(op, "fstat") == 0 && n == 3) {
        lattice_attr st;
        if (parse_u64(f[2], &a) != 0) rc = -EINVAL;
        else rc = lattice_fstat(fs, (int)a, &st);
        if (rc < 0) reply_err(id, rc);
        else print_stat(id, &st);
    } else if (strcmp(op, "readdir") == 0 && n == 3) {
        struct listing l = {NULL, 0, 0};
        rc = lattice_readdir(fs, f[2], collect, &l);
        if (rc < 0) reply_err(id, rc);
        else {
            qsort(l.items, l.count, sizeof *l.items, by_name);
            begin_ok(id);
            printf(" %zu", l.count);
            for (size_t i = 0; i < l.count; i++) {
                putchar(' ');
                put_field(l.items[i].name, strlen(l.items[i].name));
                printf(" %" PRIu64 " %s", l.items[i].ino, l.items[i].type == LATTICE_TYPE_DIR ? "d" : "f");
            }
            putchar('\n');
        }
        for (size_t i = 0; i < l.count; i++) free(l.items[i].name);
        free(l.items);
    } else if (strcmp(op, "open") == 0 && n == 4) {
        int flags = 0, exclusive = 0, fd = -1;
        if (open_mode(f[3], &flags, &exclusive) != 0) rc = -EINVAL;
        else if (exclusive) rc = lattice_create(fs, f[2], 0644, NULL);
        if (rc == 0) rc = lattice_open(fs, f[2], flags, 0644, &fd);
        if (rc < 0) reply_err(id, rc);
        else {
            begin_ok(id);
            printf(" %d\n", fd);
        }
    } else if ((strcmp(op, "close") == 0 || strcmp(op, "fsync") == 0) && n == 3) {
        if (parse_u64(f[2], &a) != 0) rc = -EINVAL;
        else rc = strcmp(op, "close") == 0 ? lattice_close(fs, (int)a) : lattice_fsync(fs, (int)a);
        if (rc < 0) reply_err(id, rc);
        else {
            begin_ok(id);
            putchar('\n');
        }
    } else if (strcmp(op, "truncate") == 0 && n == 4) {
        if (parse_u64(f[2], &a) != 0 || parse_u64(f[3], &b) != 0) rc = -EINVAL;
        else rc = lattice_ftruncate(fs, (int)a, b);
        if (rc < 0) reply_err(id, rc);
        else {
            begin_ok(id);
            putchar('\n');
        }
    } else if (strcmp(op, "hexwrite") == 0 && n == 5) {
        size_t len = strlen(f[4]);
        unsigned char *data = len % 2 == 0 ? malloc(len / 2 + 1) : NULL;
        if (parse_u64(f[2], &a) != 0 || parse_u64(f[3], &b) != 0 || data == NULL) rc = -EINVAL;
        for (size_t i = 0; rc == 0 && i < len / 2; i++) {
            int hi = hexval((unsigned char)f[4][2 * i]), lo = hexval((unsigned char)f[4][2 * i + 1]);
            if (hi < 0 || lo < 0) rc = -EINVAL;
            else data[i] = (unsigned char)(hi * 16 + lo);
        }
        if (rc == 0) rc = lattice_pwrite(fs, (int)a, data, len / 2, b);
        free(data);
        if (rc < 0) reply_err(id, rc);
        else {
            begin_ok(id);
            printf(" %" PRId64 "\n", rc);
        }
    } else if (strcmp(op, "hexread") == 0 && n == 5) {
        uint64_t count = 0;
        unsigned char *data = NULL;
        if (parse_u64(f[2], &a) != 0 || parse_u64(f[3], &b) != 0 || parse_u64(f[4], &count) != 0 || count > (64u << 20))
            rc = -EINVAL;
        else if ((data = malloc(count + 1)) == NULL) rc = -ENOMEM;
        else rc = lattice_pread(fs, (int)a, data, count, b);
        if (rc < 0) reply_err(id, rc);
        else {
            begin_ok(id);
            putchar(' ');
            if (rc == 0) putchar('-');
            for (int64_t i = 0; i < rc; i++) printf("%02x", data[i]);
            putchar('\n');
        }
        free(data);
    } else if (strcmp(op, "statfs") == 0 && n == 2) {
        lattice_fsinfo info;
        rc = lattice_statfs(fs, &info);
        if (rc < 0) reply_err(id, rc);
        else {
            begin_ok(id);
            printf(" %" PRIu64 " %" PRIu64 " %" PRIu64 " %" PRIu64 " %" PRIu64 "\n",
                   info.capacity_bytes, info.physical_used_bytes, info.logical_bytes, info.reclaimable_bytes, info.files);
        }
    } else if (strcmp(op, "stage") == 0 && n == 4) {
        char path[128];
        rc = lattice_stage(fs, f[2], f[3], path, sizeof path);
        if (rc < 0) reply_err(id, rc);
        else {
            begin_ok(id);
            putchar(' ');
            put_field(path, strlen(path));
            putchar('\n');
        }
    } else if (strcmp(op, "clone") == 0 && n == 4) {
        uint64_t ino = 0;
        rc = lattice_clone(fs, f[2], f[3], &ino);
        if (rc < 0) reply_err(id, rc);
        else {
            begin_ok(id);
            printf(" %" PRIu64 "\n", ino);
        }
    } else if (strcmp(op, "publish") == 0 && n == 5) {
        rc = lattice_publish(fs, f[2], f[3], f[4]);
        if (rc < 0) reply_err(id, rc);
        else {
            begin_ok(id);
            putchar('\n');
        }
    } else if (strcmp(op, "quit") == 0) {
        begin_ok(id);
        putchar('\n');
        fflush(stdout);
        lattice_disconnect(fs);
        exit(0);
    } else {
        /* pwrite/pread with the content generator are not provided. */
        reply_err(id, -ENOSYS);
    }
    fflush(stdout);
}

int main(int argc, char **argv) {
    const char *spec = NULL;
    for (int i = 1; i + 1 < argc; i += 2) {
        if (strcmp(argv[i], "--spec") == 0) spec = argv[i + 1];
    }
    if (spec == NULL) {
        fprintf(stderr, "usage: lattice-ctestee --spec SPEC\n");
        return 2;
    }
    lattice_fs *fs = NULL;
    int rc = lattice_connect(spec, &fs);
    if (rc < 0) {
        fprintf(stderr, "lattice-ctestee: connect failed: %s\n", errno_name(-rc));
        return 1;
    }
    char *line = NULL;
    size_t cap = 0;
    ssize_t len;
    while ((len = getline(&line, &cap, stdin)) >= 0) {
        while (len > 0 && (line[len - 1] == '\n' || line[len - 1] == '\r')) line[--len] = '\0';
        char *fields[MAX_FIELDS];
        int n = 0;
        if (len == 0) continue;
        /* Empty LTP fields are arguments, including a trailing empty path. */
        char *next = line;
        while (next != NULL && n < MAX_FIELDS) fields[n++] = strsep(&next, " ");
        int bad = 0;
        for (int i = 0; i < n; i++) {
            if (decode_field(fields[i]) < 0) bad = 1;
        }
        if (bad || n < 2) {
            reply_err(fields[0], -EINVAL);
            fflush(stdout);
            continue;
        }
        serve(fs, fields, n);
    }
    free(line);
    lattice_disconnect(fs);
    return 0;
}
