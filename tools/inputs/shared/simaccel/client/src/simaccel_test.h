/* simaccel_test.h - the test interface of libsimaccel-test.so: counters, fault injection and raw calls. Only the test library
 * (the same sources compiled with -DSIMACCEL_TESTING plus sa_test.c) exports these four functions; the release library neither
 * exports nor contains any of it, and its release-surface test checks that.
 *
 * FROZEN INTERFACE (see sa_internal.h). Owner of this header: the skeleton; the transport and the API layer only use and implement
 * it, they do not change it. Definitions: sa_test.c (the per-thread items), the transport (sa_tx_fault, sa_tx_counters).
 */
#ifndef SIMACCEL_TEST_H
#define SIMACCEL_TEST_H

#include <stddef.h>
#include <stdint.h>

#include "simaccel.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct sa_test_counters {            /* per client; the part of the engine comes from sa_h2_counters_of; internal_error counts the whole process */
    uint64_t calls, sendmsg, recv, ppoll, efd_write, wake_leader, connect, cond_wait, cond_signal, leader_takeover,
             partial_write, reconnect, retry_not_sent, refused, conn_fail_shared, passes_exceeded, internal_error,
             frames_in, frames_out, bytes_in, bytes_out, late_frames;
} sa_test_counters;
enum { SA_TEST_WRITE_MAX = 1,          /* every sendmsg writes at most arg bytes (forces partial writes) */
       SA_TEST_READ_MAX = 2,           /* every recv reads at most arg bytes (forces fragmentation) */
       SA_TEST_FAIL_NEXT_SEND = 3,     /* the next sendmsg fails with errno arg (such as EPIPE: tests the resend of NOT_SENT) */
       SA_TEST_FORCE_GETPID = 4,       /* this client uses the getpid() fork detection instead */
       SA_TEST_FAIL_ALLOC_AT = 5,      /* from now on the arg-th sa_malloc/sa_realloc of this thread returns NULL (arg 0 = off) */
       SA_TEST_FAIL_SYSCALL = 6,       /* arg = (SA_TEST_SYS_* << 32) | n: the n-th call of that system call on this thread fails with its typical
                                          errno (per thread, so the ones inside sa_connect can be injected too) */
       SA_TEST_SET_NEXT_STREAM_ID = 7, /* the next stream id (odd) of the current connection: runs the rotation at 2^30 through the transport */
       SA_TEST_ABANDON_AFTER_NS = 8,   /* every call is abandoned arg ns after its HEADERS were written (makes an abandon storm; 0 = off) */
       SA_TEST_INJECT_INTERNAL = 9 };  /* in the next transition that a follower makes under the lock, an internal error is injected and the
                                          connection is judged DEAD (tests the wake-up of the leader, invariant I11) */
enum { SA_TEST_SYS_SOCKET = 1, SA_TEST_SYS_CONNECT, SA_TEST_SYS_EVENTFD, SA_TEST_SYS_MMAP, SA_TEST_SYS_MADVISE,
       SA_TEST_SYS_SENDMSG, SA_TEST_SYS_RECV, SA_TEST_SYS_PPOLL };
SA_API sa_status_t sa_test_call_raw(sa_client *c, int32_t rpc, const uint8_t *req, size_t n, uint32_t deadline_ms,
                                    uint8_t *resp, size_t cap, size_t *resp_len, sa_error *err);
       /* arbitrary request bytes to an arbitrary RPC (rpc is an sa_rpc), the raw response message back: for the calls of the vectors that
          the C ABI cannot express (a Step with columns of unequal length, other client_versions) */
SA_API void sa_test_counters_get(const sa_client *c, sa_test_counters *out);
SA_API void sa_test_thread_allocs(uint64_t out[3]);   /* this thread's counts of malloc, realloc and free (a global count would be polluted by concurrency) */
SA_API void sa_test_fault(sa_client *c, int32_t what, int64_t arg);   /* c may be NULL: then only the per-thread items (FAIL_ALLOC_AT, FAIL_SYSCALL) */

#ifdef __cplusplus
} /* extern "C" */
#endif

#endif /* SIMACCEL_TEST_H */
