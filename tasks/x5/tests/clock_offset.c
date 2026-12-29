/* Each service gets its own adjustable CLOCK_REALTIME; lease monotonic clocks remain native. */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdlib.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

static int (*system_clock_gettime)(clockid_t, struct timespec *);
static int (*system_gettimeofday)(struct timeval *, void *);
static pthread_once_t resolve_symbols = PTHREAD_ONCE_INIT;

static void resolve(void)
{
    system_clock_gettime = dlsym(RTLD_NEXT, "clock_gettime");
    system_gettimeofday = dlsym(RTLD_NEXT, "gettimeofday");
}

static long offset_ms(void)
{
    const char *path = getenv("CB_X5_REALTIME_OFFSET");
    if (path == NULL)
        return 0;
    int fd = open(path, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return 0;
    char data[20] = {0};
    ssize_t bytes = read(fd, data, sizeof(data) - 1);
    close(fd);
    if (bytes <= 0)
        return 0;
    long offset = strtol(data, NULL, 10);
    return offset >= -10000 && offset <= 10000 ? offset : 0;
}

static void shift(time_t *seconds, long *fraction, long units_per_second)
{
    long offset = offset_ms() * (units_per_second / 1000);
    *seconds += offset / units_per_second;
    *fraction += offset % units_per_second;
    if (*fraction >= units_per_second) {
        ++*seconds;
        *fraction -= units_per_second;
    }
    if (*fraction < 0) {
        --*seconds;
        *fraction += units_per_second;
    }
}

int clock_gettime(clockid_t clock, struct timespec *value)
{
    pthread_once(&resolve_symbols, resolve);
    int status = system_clock_gettime(clock, value);
    if (status == 0 && clock == CLOCK_REALTIME)
        shift(&value->tv_sec, &value->tv_nsec, 1000000000);
    return status;
}

int gettimeofday(struct timeval *value, void *zone)
{
    pthread_once(&resolve_symbols, resolve);
    int status = system_gettimeofday(value, zone);
    if (status == 0)
        shift(&value->tv_sec, &value->tv_usec, 1000000);
    return status;
}
