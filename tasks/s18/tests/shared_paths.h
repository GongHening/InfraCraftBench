/* INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 */
#pragma once
#include <errno.h>
#include <fcntl.h>
#include <linux/openat2.h>
#include <stdlib.h>
#include <string.h>
#include <sys/syscall.h>
#include <unistd.h>

static int imported(const char *path) {
    static const char root[] = "/osprey/import";
    return !strncmp(path, root, sizeof(root)-1) &&
           (path[sizeof(root)-1] == '\0' || path[sizeof(root)-1] == '/');
}

/* /shared is writable scratch space too. Keep the evaluator's import tree,
 * its ancestors and the checkpoint mount layout fixed, including on rename.
 * Only accept canonical FUSE paths so no alias can bypass the import guard. */
static int writable(const char *path) {
    if (!path || path[0] != '/' || imported(path) ||
        !strcmp(path, "/osprey") || !strcmp(path, "/osprey/ckpt")) return 0;
    for (const char *part = path + 1; ; ++part) {
        size_t n = strcspn(part, "/");
        if (!n || (n == 1 && part[0] == '.') ||
            (n == 2 && part[0] == '.' && part[1] == '.')) return 0;
        part += n;
        if (!*part) return 1;
    }
}

/* libfuse supplies absolute paths within this mount. Keep metadata operations
 * relative to a pinned directory as well, including both sides of rename. */
static int beneath(int root, const char *path, int flags, mode_t mode) {
    struct open_how how = {
        .flags = flags | O_CLOEXEC, .mode = mode,
        .resolve = RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS
    };
    return syscall(SYS_openat2, root, path[1] ? path + 1 : ".", &how, sizeof(how));
}

static int parent_fd(int root, const char *path, const char **name) {
    if (!writable(path)) return -EROFS;
    *name = strrchr(path, '/') + 1;
    if (!**name || !strcmp(*name, ".") || !strcmp(*name, "..")) return -EINVAL;
    /* A direct child of /shared has "/" as its parent, not an empty string. */
    char *dir = strndup(path, *name == path + 1 ? 1 : *name - path - 1);
    if (!dir) return -ENOMEM;
    int fd = beneath(root, dir, O_PATH | O_DIRECTORY, 0);
    int status = fd < 0 ? -errno : fd;
    free(dir);
    return status;
}
