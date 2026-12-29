/* sa_h2.h - the HTTP/2 client engine of libsimaccel.so (sans-I/O): frames, per-stream state, two-level flow control, SETTINGS, PING,
 * GOAWAY, RST_STREAM and the gRPC message framing. It knows no socket, no thread, no clock and no lock: it is called inside the
 * client lock, is not reentrant, and the tests and fuzz drivers feed it bytes directly.
 *
 * FROZEN INTERFACE (see sa_internal.h). Definitions: sa_h2.c.
 */
#ifndef SA_H2_H
#define SA_H2_H

#include <stddef.h>
#include <stdint.h>
#include <sys/uio.h>

#include "sa_internal.h"

#define SA_H2_HEADROOM 160      /* room in the request buffer before the message: HEADERS (9 + <= 128) + DATA frame header (9) + prefix (5), rounded up */
enum { SA_H2_OPEN, SA_H2_DRAINING, SA_H2_DEAD };
enum { SA_H2_RUNNING = 0, SA_H2_DONE_RESPONSE, SA_H2_DONE_RESET, SA_H2_DONE_REFUSED,
       SA_H2_DONE_NOT_SENT, SA_H2_DONE_LOST, SA_H2_DONE_PROTO, SA_H2_DONE_DEADLINE /* set by the transport only */ };

typedef struct sa_h2_stream {
    /* in: filled by the transport before submit, unchanged while the engine holds the stream */
    sa_rpc rpc;
    int32_t prio;                 /* 1 = GetDeviceInfo, GetStats, Reset: may use the reserved stream slots and queue first (invariant I13) */
    uint64_t deadline_ns;
    uint8_t *req;                 /* SA_H2_HEADROOM bytes of room, then msg_len bytes of message */
    uint32_t msg_len;
    uint8_t **resp; uint32_t *resp_cap;   /* the response buffer: the engine appends "prefix + message"; it may grow it with sa_realloc */
    /* out: valid once done != 0; raw fields only, the mapping to SA_ERR_* is in sa_map.c */
    int32_t done, http_status, grpc_status;   /* the last two are -1 when absent */
    int32_t ctype_ok, committed;              /* committed: at least one byte of this stream has been written */
    uint32_t h2_code, resp_len;               /* h2_code: the error code of the RST or GOAWAY */
    char message[160];                        /* grpc-message (percent-decoded, not cleaned) or the reason of a DONE_PROTO */
    /* private to the engine (the layout is public so that the stream can be embedded in a call slot) */
    struct { uint32_t id; int32_t st; int64_t swin; uint32_t sent; uint32_t nhdr; void *next, *prev; } p;
} sa_h2_stream;

typedef struct sa_h2 sa_h2;
typedef void (*sa_h2_done_fn)(void *ctx, sa_h2_stream *s);     /* called once for every stream that completes inside feed or fail_all */
sa_h2   *sa_h2_new(sa_h2_done_fn done, void *ctx);              /* the preface, SETTINGS and WINDOW_UPDATE are queued; NULL = out of memory */
void     sa_h2_free(sa_h2 *h);
int      sa_h2_submit(sa_h2 *h, sa_h2_stream *s);               /* 0; -1 = the state is not OPEN (s was not taken over) */
void     sa_h2_cancel(sa_h2 *h, sa_h2_stream *s);               /* abandon: after the return the engine no longer references any memory of s; done is not called */
size_t   sa_h2_feed(sa_h2 *h, const uint8_t *p, size_t n);      /* consumes whole frames only and returns the bytes consumed; on a connection error the state
                                                                   becomes DEAD, every stream completes (NOT_SENT or PROTO), a GOAWAY is queued and everything is consumed */
/* After a nonempty out plan, call out_done (also for zero bytes written) before feeding input. */
int      sa_h2_out(sa_h2 *h, struct iovec *iov, int max_iov, size_t *nbytes, uint64_t now_ns);   /* fills iov by plan; changes no committed state */
void     sa_h2_out_done(sa_h2 *h, size_t written);              /* commits the first `written` bytes of the plan of the last out */
int      sa_h2_want_out(const sa_h2 *h);
int      sa_h2_state(const sa_h2 *h);
uint32_t sa_h2_active(const sa_h2 *h);                          /* streams that were submitted and have not completed */
void     sa_h2_fail_all(sa_h2 *h, const char *why);             /* the socket is gone: streams become NOT_SENT or LOST; the state becomes DEAD */
uint32_t sa_h2_max_committed(const sa_h2 *h);                   /* the largest committed stream id (the stream-state test for frames that arrive) */

/* Counters and self-check: the counters are kept by the release library too (a few additions per frame); the test library collects them
   through sa_tx_counters; the self-check runs only in test builds, after every engine call. */
typedef struct sa_h2_counters { uint64_t frames_in, frames_out, bytes_in, bytes_out, late_frames, refused; } sa_h2_counters;
const sa_h2_counters *sa_h2_counters_of(const sa_h2 *h);
int      sa_h2_selfcheck(const sa_h2 *h, char why[64]);        /* invariants I4-I7, I12, I13 and the bounds of the two window levels; 0 or -1 (why gets the reason) */
#ifdef SIMACCEL_TESTING
void     sa_h2_test_set_next_id(sa_h2 *h, uint32_t id);        /* the next stream id (odd): tests the rotation at 2^30 */
#endif

#endif /* SA_H2_H */
