/* sa_internal.h - types and helpers shared by every file of libsimaccel.so. Not installed, not part of the API.
 *
 * FROZEN INTERFACE. This is one of the six internal headers (sa_internal.h, sa_pb.h, sa_hpack.h, sa_h2.h, sa_conn.h,
 * simaccel_test.h) that the skeleton fixes before any module is written. The rules in their comments are the contract between
 * the modules. A change needs the integrator's agreement; tests/test_skeleton.py
 * compares the six files with the hashes recorded in tests/data/frozen-headers.sha256.
 *
 * Definitions: sa_internal.c (everything declared here except sa_rpc_method, which sa_hpack.c defines, and the sa_test_* hooks, which sa_test.c defines).
 */
#ifndef SA_INTERNAL_H
#define SA_INTERNAL_H

#include <pthread.h>
#include <stddef.h>
#include <stdint.h>

#include "simaccel.h"

#define SA_MAX_MESSAGE   4194304u   /* the daemon's receive limit: bytes of a request or response message, without the 5-byte prefix */
#define SA_SUN_PATH_MAX  108
#define SA_MSG_MAX       160

typedef enum sa_rpc {   /* in the order of the service in simaccel.proto */
    SA_RPC_GET_DEVICE_INFO, SA_RPC_LOAD_MODEL, SA_RPC_UNLOAD_MODEL, SA_RPC_LOAD_LORA, SA_RPC_UNLOAD_LORA,
    SA_RPC_ALLOC_BLOCKS, SA_RPC_FREE_BLOCKS, SA_RPC_OPEN_SEQ, SA_RPC_CLOSE_SEQ, SA_RPC_STEP,
    SA_RPC_GET_STATS, SA_RPC_RESET, SA_RPC_EXPORT_KV, SA_RPC_IMPORT_KV, SA_RPC_RELEASE_EXPORT, SA_RPC_COUNT
} sa_rpc;
extern const char *const sa_rpc_method[SA_RPC_COUNT];   /* "GetDeviceInfo"...; :path = "/simaccel.v0.SimAccel/" + the name.
                                                           Defined in sa_hpack.c, its only user (not in the generated sa_names.c) */

typedef struct sa_err { sa_status_t code; int32_t reason, index, grpc_code; char message[SA_MSG_MAX]; } sa_err;
void        sa_err_init(sa_err *e);                       /* code 0, reason 0, index -1, grpc_code 0, empty message */
sa_status_t sa_err_set(sa_err *e, sa_status_t code, int32_t grpc_code, int32_t index, const char *fmt, ...)
                __attribute__((format(printf, 5, 6)));
                                                         /* returns code; reason is set to 0 (the caller sets it afterwards where a
                                                            reason is due); only %s %d %u %llu (and %%) are used in fmt; the message
                                                            is cleaned like sa_msg_copy does and cut at a UTF-8 boundary */
void        sa_err_out(const sa_err *e, sa_error *user);  /* user may be NULL; the struct_size rules of the header; untouched when
                                                            e->code == SA_OK. Only the fields that the caller's struct_size covers
                                                            completely are written (message needs struct_size >= 180) */
const char *sa_errno_name(int err, char buf[16]);        /* a known errno returns a static name, "ENOENT"...; an unknown one gets "errno N"
                                                            written into buf and buf is returned */

void        sa_msg_copy(char *dst, size_t cap, const uint8_t *src, size_t n);
                                                         /* the cleaning of an error message and its cut: if src[0..n) is valid UTF-8 only the
                                                            control characters (< 0x20 and 0x7F) become '?'; if it is not, every byte >= 0x80
                                                            and every control character becomes '?'; then at most cap - 1 bytes are copied,
                                                            cut at a UTF-8 boundary, and a NUL follows. cap == 0 writes nothing */

/* A broken internal invariant: sets e to SA_ERR_PROTOCOL (grpc_code 13, index -1, "internal error at <where>"); the test library
   also counts it (SIMACCEL_TESTING: sa_test_counters.internal_error, which tests assert to be 0) and a DEBUG=1 build abort()s.
   `where` must be a string literal. If a connection is declared DEAD because of it, the transport wakes the leader (invariant I11). */
sa_status_t sa_internal_error(sa_err *e, const char *what);   /* use through SA_INTERNAL_ERROR */
#define SA_INTERNAL_ERROR(e, where) sa_internal_error((e), "internal error at " where)

/* Every exported function except the four pure ones (the two name functions, sa_status_is_definite, sa_abi_version), sa_close
   included (close(2) is a cancellation point): SA_ENTER() on entry, one exit `return SA_LEAVE(code)`; early exits are `goto out`.
   The cancellation state is per thread and restored at the single exit; a host's pthread_cancel must not unwind us while we hold
   the lock or half a state. `code` is a variable or a constant (it is evaluated after the state has been restored); sa_close, which
   has no value, ends with `(void)SA_LEAVE(0);`. */
#define SA_ENTER()      int sa_cs_; pthread_setcancelstate(PTHREAD_CANCEL_DISABLE, &sa_cs_)
#define SA_LEAVE(code)  (pthread_setcancelstate(sa_cs_, NULL), (code))

uint64_t sa_now_ns(void);                                /* CLOCK_MONOTONIC */
int      sa_utf8_valid(const char *s, size_t n);         /* 1 = valid (the rules of Go's utf8.Valid: no overlong forms, no surrogates,
                                                            nothing above U+10FFFF; U+0000 is valid) */
void    *sa_malloc(size_t n);  void *sa_realloc(void *p, size_t n);  void sa_free(void *p);
                                                         /* the only allocation functions of the library. sa_malloc(0) and sa_realloc(p, 0)
                                                            behave as for 1 byte (a size 0 never frees and never gives NULL for success);
                                                            sa_free(NULL) is allowed. In the test library they count per thread and can
                                                            be made to fail (SA_TEST_FAIL_ALLOC_AT) */

#ifdef SIMACCEL_TESTING
/* Hooks of the test library (sa_test.c) that the shared code consults. All of them are per thread: a failure injected on one
   thread never hits another. None of this exists in the release library. */
int  sa_test_alloc_hook(int is_realloc);   /* called first by sa_malloc (0) and sa_realloc (1): counts the call; 1 = this allocation must
                                              fail (SA_TEST_FAIL_ALLOC_AT reached its count; one shot) */
void sa_test_free_hook(void);              /* called by sa_free(p) for p != NULL: counts the call */
int  sa_test_syscall_hook(int which);      /* called by every sa_sys_* wrapper of sa_conn.c for the syscalls of SA_TEST_SYS_* (which) before the
                                              real call: 0 = make the call; else the typical errno that the call must fail with instead
                                              (SA_TEST_FAIL_SYSCALL reached its count; one shot) */
void sa_test_internal_error_hook(void);    /* called by sa_internal_error: counts one broken invariant (for the whole process: the library
                                              cannot tell which client a check of the API layer belongs to; tests compare before and after) */
uint64_t sa_test_internal_errors(void);    /* that count; sa_test_counters_get reports it as internal_error */
#endif

#endif /* SA_INTERNAL_H */
