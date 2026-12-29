/* Trusted application-layer pacing on the same CLOCK_MONOTONIC as the capture. */
#define _GNU_SOURCE
#include <errno.h>
#include <poll.h>
#include <sched.h>
#include <stdint.h>
#include <sys/socket.h>
#include <time.h>

struct send_timing {
    int64_t armed_ns;
    int64_t woke_ns;
    int64_t sent_ns;
    int cpu;
};

static int64_t monotonic_ns(void)
{
    struct timespec now;
    if (clock_gettime(CLOCK_MONOTONIC, &now) < 0)
        return -1;
    return (int64_t) now.tv_sec * 1000000000 + now.tv_nsec;
}

int s11_timed_send(int fd, const unsigned char *data, size_t length, int64_t due,
                   int64_t timeout_ns, struct send_timing *timing)
{
    const struct timespec when = { .tv_sec = due / 1000000000, .tv_nsec = due % 1000000000 };
    timing->armed_ns = monotonic_ns();
    if (timing->armed_ns < 0)
        return errno;
    int rc;
    do {
        rc = clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &when, NULL);
    } while (rc == EINTR);
    if (rc != 0)
        return rc;
    timing->woke_ns = monotonic_ns();
    if (timing->woke_ns < 0)
        return errno;
    const int64_t limit = timing->woke_ns + timeout_ns;
    while (length > 0) {
        ssize_t written = send(fd, data, length, MSG_NOSIGNAL);
        if (written > 0) {
            data += written;
            length -= (size_t) written;
            continue;
        }
        if (written == 0)
            return EPIPE;
        if (errno == EINTR)
            continue;
        if (errno != EAGAIN && errno != EWOULDBLOCK)
            return errno;
        const int64_t now = monotonic_ns();
        if (now < 0)
            return errno;
        if (now >= limit)
            return ETIMEDOUT;
        struct pollfd socket = { .fd = fd, .events = POLLOUT };
        rc = poll(&socket, 1, (int) ((limit - now + 999999) / 1000000));
        if (rc == 0)
            return ETIMEDOUT;
        if (rc < 0 && errno != EINTR)
            return errno;
    }
    timing->sent_ns = monotonic_ns();
    if (timing->sent_ns < 0)
        return errno;
    timing->cpu = sched_getcpu();
    return timing->cpu < 0 ? errno : 0;
}
