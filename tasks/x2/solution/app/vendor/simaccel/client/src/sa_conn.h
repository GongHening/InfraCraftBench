/* sa_conn.h - the transport of libsimaccel.so: sockets, connect and handshake, lazy reconnect, the leader-driven I/O, deadlines, the
 * pool of call slots and the fork guard. sa_conn.c is the only module that makes system calls. The whole interface below is also
 * what an alternative transport driver (one I/O thread per client) would implement, with the engine, the codecs and sa_map.c unchanged.
 *
 * FROZEN INTERFACE (see sa_internal.h). Definitions: sa_conn.c (sa_tx_*), sa_map.c (sa_map_done).
 */
#ifndef SA_CONN_H
#define SA_CONN_H

#include <stddef.h>
#include <stdint.h>

#include "sa_h2.h"
#include "sa_internal.h"

typedef struct sa_tx sa_tx;
typedef struct sa_txcall sa_txcall;
typedef struct sa_tx_opts {
    char path[SA_SUN_PATH_MAX];                  /* "unix:" already removed, strlen < 108 */
    uint32_t connect_timeout_ms;                 /* the default is already substituted */
    const uint8_t *hs_req; uint32_t hs_len;      /* the GetDeviceInfoRequest of the handshake */
    sa_status_t (*hs_check)(const uint8_t *msg, size_t n, sa_err *e);   /* SA_OK, or the code that sa_connect returns */
} sa_tx_opts;
sa_status_t sa_tx_open(const sa_tx_opts *o, sa_tx **out, sa_err *e);
void        sa_tx_close(sa_tx *t);               /* NULL is allowed; a foreign client (in a child of a fork) closes only the sockets whose identity
                                                    checks out, unmaps the guard page and frees (invariant I14) */
int         sa_tx_foreign(const sa_tx *t);       /* 1 = we are in a child of a fork */
sa_txcall  *sa_tx_begin(sa_tx *t);               /* takes a slot from the pool; NULL = out of memory */
uint8_t    *sa_tx_reserve(sa_txcall *k, uint32_t msg_len);   /* where the encoder writes the message (SA_H2_HEADROOM bytes have been left before it); NULL = out of memory */
sa_status_t sa_tx_call(sa_tx *t, sa_txcall *k, sa_rpc rpc, uint32_t msg_len, uint64_t deadline_ns,
                       const uint8_t **msg, uint32_t *msg_n, sa_err *e);
            /* SA_OK: grpc-status 0 and exactly one uncompressed message; *msg points into the slot and is valid until sa_tx_end.
               Otherwise UNAVAILABLE / DEADLINE_EXCEEDED / CANCELLED / PROTOCOL / VERSION_MISMATCH (the handshake of a reconnect) /
               CLIENT (memory, before sending only: the call slot, the request buffer, the connection allocated by a reconnect;
               running out of memory while receiving is PROTOCOL), and e is filled */
void        sa_tx_end(sa_tx *t, sa_txcall *k);   /* gives the slot back to the pool (big buffers shrink) */

/* sa_map.c: the mapping of the raw result of a stream to SA_ERR_* (a pure function: no system call, no clock - now is given by the
   caller); shared by every transport driver and checked row by row by tests/test_map.c. */
sa_status_t sa_map_done(const sa_h2_stream *s, uint64_t now_ns, sa_err *e);

/* The system calls of sa_conn.c all go through static inline sa_sys_* wrappers inside that file, between the lines
   "BEGIN sa_sys wrappers" and "END sa_sys wrappers": socket, connect, setsockopt, fcntl, eventfd, mmap, munmap, madvise, getpid,
   sendmsg, recv, read and write (the eventfd), ppoll, fstat, close. The release library calls the system directly; the test library
   first asks sa_test_syscall_hook(SA_TEST_SYS_*) for an injected failure (for the syscalls that have a SA_TEST_SYS_* number).
   The wrappers are not in a header. A direct system call anywhere else in the library is a defect: tools/check_modules.py (make unit)
   looks for them. */

#ifdef SIMACCEL_TESTING
#include "simaccel_test.h"
void sa_tx_fault(sa_tx *t, int32_t what, int64_t arg);          /* the exported sa_test_fault forwards the per-client items to here; the per-thread items
                                                                   (FAIL_ALLOC_AT, FAIL_SYSCALL) it sets itself: two names, one implementation */
void sa_tx_counters(const sa_tx *t, struct sa_test_counters *out);
#endif

#endif /* SA_CONN_H */
